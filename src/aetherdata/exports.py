"""Portable exchange with explicit reversible scalar encoding and checked sidecar."""
import csv, io, json
from datetime import datetime,date
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from zoneinfo import ZoneInfo
import pyarrow as pa
import pyarrow.parquet as pq
from .contracts import Dataset, DatasetSchema, DataError, canonical, MAX_BYTES, MAX_ROWS, ROW_ID
from .storage import _atomic,_read,_safe,_json,META_LIMIT
from .interchange import _arrow,_parquet
from types import SimpleNamespace

EXCHANGE_LIMIT=MAX_BYTES+160*1024**2
def _paths(path):
    p=Path(path)
    if ".." in p.parts: raise DataError("Traversal refused")
    p=_safe(p.absolute())
    return p,_safe(p.with_name(p.name+".aether.json"))

def _text(v,f):
    if v is None: return None
    if f.dtype=="bool": return "true" if v else "false"
    if f.dtype=="timestamp_us": return v.isoformat(timespec="microseconds")
    if f.dtype=="date32": return v.isoformat()
    if f.dtype=="float64": return repr(v)
    return str(v)

def _decode(v,f):
    if v is None: return None
    if type(v) is not str: raise DataError("Encoded scalar must be text or null")
    if f.dtype=="utf8": return v
    if f.dtype=="bool":
        if v not in {"true","false"}: raise DataError("Invalid Boolean encoding")
        return v=="true"
    if f.dtype in {"int64","uint64"}: return int(v)
    if f.dtype=="float64": return float(v)
    if f.dtype=="decimal128": return Decimal(v)
    if f.dtype=="date32": return date.fromisoformat(v)
    if f.dtype=="timestamp_us":
        t=datetime.fromisoformat(v)
        if f.timezone:
            if t.tzinfo is None: raise DataError("Missing timezone offset")
            t=t.astimezone(ZoneInfo(f.timezone))
        return t
    raise DataError("Unsupported text scalar")

def export_bytes(d,format,*,spreadsheet=False):
    if not isinstance(d,Dataset) or format not in {"arrow","parquet","csv","tsv","jsonl"}: raise DataError("Unsupported export")
    if spreadsheet and format not in {"csv","tsv"}: raise DataError("Spreadsheet safety profile requires delimited format")
    loss=[]
    if format in {"arrow","parquet"}:
        out=pa.BufferOutputStream()
        if format=="arrow":
            with pa.ipc.new_file(out,d.table.schema) as writer: writer.write_table(d.table)
        else: pq.write_table(d.table,out,compression="NONE",version="2.6")
        data=out.getvalue().to_pybytes()
    else:
        if any(f.dtype=="binary" for f in d.schema.fields): raise DataError("Binary text export rejected; use Arrow or Parquet")
        out=io.StringIO(newline="")
        if format!="jsonl":
            w=csv.writer(out,delimiter="," if format=="csv" else "\t",lineterminator="\r\n")
            if spreadsheet and any(n.lstrip().startswith(("=","+","-","@")) or n.startswith(("\t","\r","\n")) for n in d.schema.names):
                raise DataError("Unsafe spreadsheet header; explicitly rename")
            w.writerow(d.schema.names)
        for i,r in enumerate(d.rows()):
            values=[]
            for f in d.schema.fields:
                v=_text(r[f.name],f)
                if spreadsheet and f.dtype=="utf8" and v is not None and (v.lstrip().startswith(("=","+","-","@")) or v.startswith(("\t","\r","\n"))):
                    v="'"+v
                    loss.append({"row_id":d.row_ids[i],"field":f.name,"change":"spreadsheet apostrophe prefix"})
                    if len(loss)>100000: raise DataError("Loss report budget exceeded")
                if format!="jsonl":
                    if v is None: v="\\N"
                    elif v.startswith("\\"): v="\\"+v
                values.append(v)
            if format=="jsonl": out.write(json.dumps(dict(zip(d.schema.names,values)),ensure_ascii=False,allow_nan=False)+"\n")
            else: w.writerow(values)
            if out.tell()>EXCHANGE_LIMIT: raise DataError("Text export budget")
        data=out.getvalue().encode("utf-8")
    if len(data)>EXCHANGE_LIMIT: raise DataError("Export size limit")
    meta={"version":1,"format":format,"schema":d.schema.to_dict(),"row_ids":list(d.row_ids),"source":d.source,"rows":d.row_count,"data_sha256":sha256(data).hexdigest(),"digest":d.digest,"values_digest":d.values_digest,"encoding":"typed-text-v1" if format in {"csv","tsv","jsonl"} else "arrow-native-v1","loss":loss,"profile":"spreadsheet" if spreadsheet else "lossless","warning":"Formula-like text is not safe to open directly in spreadsheet applications" if format in {"csv","tsv"} and not spreadsheet else None}
    return data,meta

def read_bytes(data,m):
    if type(m) is not dict or set(m)!={"version","format","schema","row_ids","source","rows","data_sha256","digest","values_digest","encoding","loss","profile","warning"} or m["version"]!=1: raise DataError("Unsupported exchange sidecar")
    if m["loss"] or m["profile"]!="lossless": raise DataError("Lossy spreadsheet profile has no semantic parity claim")
    if len(data)>EXCHANGE_LIMIT or sha256(data).hexdigest()!=m["data_sha256"] or type(m["rows"]) is not int or not 0<=m["rows"]<=MAX_ROWS: raise DataError("Exchange integrity or size mismatch")
    s=DatasetSchema(**m["schema"]); fmt=m["format"]
    if fmt in {"arrow","parquet"}:
        if m["encoding"]!="arrow-native-v1": raise DataError("Encoding mismatch")
        native=(_arrow if fmt=="arrow" else _parquet)(data,SimpleNamespace(schema=s),m["source"])
        result=Dataset.from_arrow(s,native.table,source=m["source"],row_ids=m["row_ids"])
    elif fmt in {"csv","tsv","jsonl"}:
        if m["encoding"]!="typed-text-v1" or any(f.dtype=="binary" for f in s.fields): raise DataError("Encoding mismatch")
        text=data.decode("utf-8",errors="strict")
        if fmt=="jsonl":
            lines=text.removesuffix("\n").split("\n") if text else []
            def records():
                for line in lines:
                    row=_json(line)
                    if type(row) is not dict or set(row)!=set(s.names): raise DataError("JSONL field mismatch")
                    yield {f.name:_decode(row[f.name],f) for f in s.fields}
        else:
            reader=csv.reader(io.StringIO(text,newline=""),delimiter="," if fmt=="csv" else "\t",strict=True)
            if next(reader,None)!=list(s.names): raise DataError("Delimited header mismatch")
            def records():
                for row in reader:
                    if len(row)!=len(s.fields): raise DataError("Delimited width mismatch")
                    values=[]
                    for v,f in zip(row,s.fields):
                        if v=="\\N": v=None
                        elif v.startswith("\\\\"): v=v[1:]
                        elif v.startswith("\\"): raise DataError("Invalid null escape")
                        values.append(_decode(v,f))
                    yield dict(zip(s.names,values))
        result=Dataset(s,records(),source=m["source"],row_ids=m["row_ids"])
    else: raise DataError("Unsupported exchange format")
    if result.row_count!=m["rows"] or result.digest!=m["digest"] or result.values_digest!=m["values_digest"]: raise DataError("Exchange semantic parity failure")
    return result

def export_dataset(d,path,*,format,spreadsheet=False):
    p,side=_paths(path)
    if p.exists() or side.exists(): raise DataError("Output already exists; choose new destination")
    data,m=export_bytes(d,format,spreadsheet=spreadsheet)
    if not m["loss"] and not spreadsheet: read_bytes(data,m)
    b=canonical(m)
    if len(b)>META_LIMIT: raise DataError("Sidecar exceeds metadata budget")
    _atomic(p,data)
    try: _atomic(side,b)
    except BaseException:
        p.unlink(missing_ok=True)
        raise
    return {"status":"ok","data":str(p),"sidecar":str(side),"sha256":m["data_sha256"],"semantic_digest":None if spreadsheet else d.digest,"loss":m["loss"],"warning":m["warning"]}

def read_export(path):
    p,side=_paths(path)
    return read_bytes(_read(p,EXCHANGE_LIMIT),_json(_read(side,META_LIMIT)))
