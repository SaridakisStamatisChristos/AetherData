"""Bounded admitted Arrow/Parquet/JSONL import; reject unsupported conversions."""
from decimal import Decimal
from hashlib import sha256
import json
import math
import struct
import pyarrow as pa
import pyarrow.parquet as pq
from .contracts import Dataset, DataError, canonical, validate_value, MAX_ROWS, MAX_BYTES, MAX_CELL, row_identity
from .ingest import ImportResult, parse_cell

def _source(raw,spec):
    rh=sha256(raw).hexdigest()
    source=sha256(b"aetherdata-import-v1\0"+bytes.fromhex(rh)+canonical(spec.to_dict())).hexdigest()
    return rh,source

def _schema(expected,actual):
    # Reject metadata and extensions rather than interpreting untrusted annotations.
    if actual.metadata or any(f.metadata or isinstance(f.type,pa.ExtensionType) for f in actual):
        raise DataError("Untrusted Arrow schema metadata or extension")
    if not actual.equals(expected.arrow_schema(),check_metadata=True):
        raise DataError("Arrow schema differs from explicit schema; unsupported conversion")

def _flat_field(buf,table,index):
    # FlatBuffer table offset and vtable offsets; bounds checked by struct.
    if table<0 or table+4>len(buf): raise DataError("Malformed IPC metadata")
    vt=table-struct.unpack_from("<i",buf,table)[0]
    if vt<0 or vt+4>len(buf): raise DataError("Malformed IPC vtable")
    length=struct.unpack_from("<H",buf,vt)[0]
    entry=vt+4+2*index
    if entry+2>vt+length: return None
    if entry+2>len(buf): raise DataError("Malformed IPC vtable")
    off=struct.unpack_from("<H",buf,entry)[0]
    if off==0: return None
    pos=table+off
    if pos>=len(buf): raise DataError("Malformed IPC table field")
    return pos

def _batch_metadata(message):
    if message.type=="dictionary": raise DataError("Dictionary IPC unsupported; export flat UTF-8 labels")
    if message.type!="record batch":
        if message.type!="schema": raise DataError("Unsupported IPC message")
        return 0
    buf=message.metadata.to_pybytes()
    try:
        table=struct.unpack_from("<I",buf,0)[0]
        header=_flat_field(buf,table,2)
        if header is None: raise DataError("Missing IPC batch header")
        batch=header+struct.unpack_from("<I",buf,header)[0]
        if _flat_field(buf,batch,3) is not None:
            raise DataError("Compressed IPC input not admitted before bounded decoder qualification")
        rowpos=_flat_field(buf,batch,0)
        rows=0 if rowpos is None else struct.unpack_from("<q",buf,rowpos)[0]
        if rows<0 or rows>MAX_ROWS: raise DataError("IPC row budget")
        return rows
    except (struct.error,OverflowError) as exc:
        raise DataError("Malformed IPC metadata") from exc

def _ipc_preflight(raw):
    file=raw.startswith(b"ARROW1")
    if file:
        if len(raw)<18 or raw[-6:]!=b"ARROW1": raise DataError("Malformed IPC file footer")
        footer=struct.unpack_from("<i",raw,len(raw)-10)[0]
        end=len(raw)-10-footer
        if footer<0 or end<8: raise DataError("Malformed IPC footer size")
        stream=pa.BufferReader(memoryview(raw)[8:end])
    else:
        stream=pa.BufferReader(raw)
    rows=0
    while True:
        try: message=pa.ipc.read_message(stream)
        except EOFError: break
        rows+=_batch_metadata(message)
        if rows>MAX_ROWS: raise DataError("IPC row budget exceeded")
    return file,rows

def _arrow(raw,spec,source):
    try:
        file,rows=_ipc_preflight(raw)
        reader=pa.ipc.open_file(pa.BufferReader(raw)) if file else pa.ipc.open_stream(pa.BufferReader(raw))
        _schema(spec.schema,reader.schema)
        batches=[];size=0;actual=0
        iterator=(reader.get_batch(i) for i in range(reader.num_record_batches)) if file else iter(reader)
        for batch in iterator:
            actual+=batch.num_rows;size+=batch.nbytes
            if actual>MAX_ROWS or size>MAX_BYTES:raise DataError("IPC decoded batch budget")
            batch.validate(full=True);batches.append(batch)
        table=pa.Table.from_batches(batches,schema=reader.schema)
        if table.num_rows!=rows: raise DataError("IPC footer/message row count mismatch")
        return Dataset.from_arrow(spec.schema,table,source=source)
    except (pa.ArrowException,ValueError,TypeError) as exc:
        raise DataError("IPC import rejected: "+str(exc)) from exc

def _parquet(raw,spec,source):
    try:
        reader=pq.ParquetFile(pa.BufferReader(raw),thrift_string_size_limit=16*1024**2,thrift_container_size_limit=1_000_000)
        _schema(spec.schema,reader.schema_arrow)
        meta=reader.metadata
        if meta.num_rows>MAX_ROWS or meta.num_columns!=len(spec.schema.fields):
            raise DataError("Parquet shape budget")
        size=0;declared_rows=0
        for i in range(meta.num_row_groups):
            rg=meta.row_group(i)
            declared_rows+=rg.num_rows
            if rg.num_rows<0 or rg.total_byte_size<0:raise DataError("Invalid Parquet row group metadata")
            size+=rg.total_byte_size
            if size>MAX_BYTES: raise DataError("Parquet uncompressed metadata budget")
            for j in range(rg.num_columns):
                col=rg.column(j)
                if col.file_path:raise DataError("External Parquet column file rejected")
                if col.total_uncompressed_size<0 or col.total_compressed_size<0 or col.total_compressed_size>len(raw):raise DataError("Invalid Parquet column metadata")
            if sum(rg.column(j).total_uncompressed_size for j in range(rg.num_columns))>MAX_BYTES:raise DataError("Parquet column size budget")
        if declared_rows!=meta.num_rows:raise DataError("Parquet row count mismatch")
        batches=[];actual=0;size=0
        for batch in reader.iter_batches(batch_size=4096):
            actual+=batch.num_rows;size+=batch.nbytes
            if actual>MAX_ROWS or size>MAX_BYTES:raise DataError("Parquet decoded batch budget")
            batch.validate(full=True);batches.append(batch)
        if actual!=declared_rows:raise DataError("Parquet decoded row count mismatch")
        return Dataset.from_arrow(spec.schema,pa.Table.from_batches(batches,schema=reader.schema_arrow),source=source)
    except (pa.ArrowException,ValueError,TypeError) as exc:
        raise DataError("Parquet import rejected: "+str(exc)) from exc

def _pairs(xs):
    result={}
    for k,v in xs:
        if k in result: raise DataError("Duplicate JSON field")
        result[k]=v
    return result

def _constant(x):
    raise DataError("Nonfinite JSON number")

def _json_value(v,f,spec):
    if v is None:
        validate_value(v,f); return v
    if f.dtype=="decimal128":
        if type(v) not in {int,Decimal}: raise DataError("Expected JSON numeric decimal")
        v=Decimal(v)
    elif f.dtype=="float64":
        if type(v) not in {int,Decimal}: raise DataError("Expected JSON number")
        original=v
        v=float(v)
        if not math.isfinite(v) or (v==0 and original!=0) or (type(original) is int and int(v)!=original):
            raise DataError("Unrepresentable float")
    elif f.dtype in {"date32","timestamp_us"}:
        if type(v) is not str: raise DataError("Expected date/time string")
        if v in spec.null_tokens: raise DataError("JSON date/time null must be explicit null")
        v=parse_cell(v,f,spec)
    validate_value(v,f)
    return v

def _jsonl(raw,spec,source):
    try: content=raw.decode(spec.encoding,errors="strict")
    except UnicodeError as exc: raise DataError("Invalid JSONL encoding") from exc
    rows,ids,rejected,locations=[],[],[],[]
    for i,line in enumerate(content.removesuffix("\n").split("\n") if content else []):
        if i>=MAX_ROWS: raise DataError("JSONL row limit")
        try:
            if len(line.encode())>MAX_CELL*len(spec.schema.fields)+4096: raise DataError("JSONL record size")
            row=json.loads(line,parse_float=Decimal,parse_constant=_constant,object_pairs_hook=_pairs)
            if type(row) is not dict or set(row)!=set(spec.schema.names): raise DataError("JSONL fields do not match schema")
            row={f.name:_json_value(row[f.name],f,spec) for f in spec.schema.fields}
        except (ValueError,TypeError,ArithmeticError,RecursionError) as exc:
            if spec.error_mode=="reject_all": raise DataError(f"JSONL record {i+1}: {exc}") from exc
            if len(rejected)>=10_000: raise DataError("Quarantine limit")
            rejected.append({"record":i+1,"reason":str(exc),"raw_text":line})
            continue
        rows.append(row); ids.append(row_identity(source,i)); locations.append((i+1,i+1))
    return Dataset(spec.schema,rows,source=source,row_ids=ids),tuple(rejected),tuple(locations)

def import_interchange(raw,spec):
    rh,source=_source(raw,spec)
    if spec.format=="arrow":
        d=_arrow(raw,spec,source); rejected=(); locations=()
    elif spec.format=="parquet":
        d=_parquet(raw,spec,source); rejected=(); locations=()
    else:
        d,rejected,locations=_jsonl(raw,spec,source)
    return ImportResult(d,rh,raw,spec,d.row_count+len(rejected),rejected,locations)
