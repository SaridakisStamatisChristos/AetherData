"""Explicit local text import. Schema is mandatory; no inference is applied."""
from dataclasses import dataclass, asdict
from hashlib import sha256
from pathlib import Path
from datetime import datetime, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo
import csv
import io
import math
import re
from .contracts import Dataset, DatasetSchema, DataError, canonical, validate_value, MAX_ROWS, MAX_CELL
from .storage import RAW_LIMIT, _read

@dataclass(frozen=True)
class ImportSpec:
    format: str
    schema: DatasetSchema
    encoding: str = "utf-8"
    delimiter: str | None = None
    quotechar: str = '"'
    escapechar: str | None = None
    null_tokens: tuple[str,...] = ()
    date_format: str | None = None
    timestamp_format: str | None = None
    decimal_mark: str = "."
    grouping_mark: str | None = None
    error_mode: str = "reject_all"
    dst_policy: str = "reject"

    def __post_init__(self):
        if type(self.schema) is dict:
            object.__setattr__(self,"schema",DatasetSchema(**self.schema))
        if not isinstance(self.schema,DatasetSchema):
            raise DataError("Explicit schema required")
        if self.format not in {"csv","tsv","jsonl","arrow","parquet"}:
            raise DataError("Unsupported import format")
        if self.encoding not in {"utf-8","utf-8-sig"}:
            raise DataError("Unsupported encoding")
        if self.delimiter is None:
            object.__setattr__(self,"delimiter","," if self.format=="csv" else "\t")
        chars=(self.delimiter,self.quotechar,self.escapechar)
        if any(c is not None and (type(c) is not str or len(c)!=1 or c in "\r\n\x00") for c in chars):
            raise DataError("Invalid CSV dialect")
        if len(set(c for c in chars if c is not None))!=sum(c is not None for c in chars):
            raise DataError("Conflicting CSV dialect")
        if not isinstance(self.null_tokens,(list,tuple)) or any(type(t) is not str or len(t.encode())>MAX_CELL for t in self.null_tokens):
            raise DataError("Invalid null tokens")
        object.__setattr__(self,"null_tokens",tuple(self.null_tokens))
        if len(set(self.null_tokens))!=len(self.null_tokens):
            raise DataError("Duplicate null token")
        if self.decimal_mark not in {".",","} or self.grouping_mark not in {None,",","."," ","'"} or self.grouping_mark==self.decimal_mark:
            raise DataError("Invalid numeric locale")
        if self.error_mode not in {"reject_all","quarantine_rows"} or self.dst_policy not in {"reject","earlier","later"}:
            raise DataError("Invalid import policy")
        if self.format in {"csv","tsv","jsonl"} and any(f.dtype=="binary" for f in self.schema.fields):
            raise DataError("CSV/TSV binary unsupported")
        if self.format in {"csv","tsv","jsonl"} and any(f.dtype=="date32" for f in self.schema.fields) and not self.date_format:
            raise DataError("Explicit date format required")
        if self.format in {"csv","tsv","jsonl"} and any(f.dtype=="timestamp_us" for f in self.schema.fields) and not self.timestamp_format:
            raise DataError("Explicit timestamp format required")

    def to_dict(self):
        d=asdict(self);d["schema"]=self.schema.to_dict();return d

@dataclass(frozen=True)
class ImportResult:
    dataset: Dataset
    raw_hash: str
    raw_bytes: bytes
    spec: ImportSpec
    records: int
    rejected: tuple
    locations: tuple

def _numeric(text,spec):
    if len(text)>128: raise DataError("Numeric token too long")
    sign=""
    if text[:1] in {"+","-"}:
        sign,text=text[0],text[1:]
    parts=text.split(spec.decimal_mark)
    if len(parts)>2: raise DataError("Invalid decimal token")
    whole=parts[0]
    if spec.grouping_mark and spec.grouping_mark in whole:
        groups=whole.split(spec.grouping_mark)
        if not re.fullmatch(r"[0-9]{1,3}",groups[0]) or any(not re.fullmatch(r"[0-9]{3}",g) for g in groups[1:]):
            raise DataError("Invalid grouping")
        whole="".join(groups)
    frac=parts[1] if len(parts)==2 else None
    if not re.fullmatch(r"[0-9]+",whole) or (frac is not None and not re.fullmatch(r"[0-9]+",frac)):
        raise DataError("Invalid numeric token")
    return sign+whole+("."+frac if frac is not None else "")

def localize(value,zone,policy):
    z=ZoneInfo(zone)
    if value.tzinfo is not None:
        return value.astimezone(z)
    candidates={}
    for fold in (0,1):
        a=value.replace(tzinfo=z,fold=fold)
        utc=a.astimezone(timezone.utc)
        if utc.astimezone(z).replace(tzinfo=None)==value:
            candidates[utc]=a
    if not candidates: raise DataError("Nonexistent local time")
    if len(candidates)>1 and policy=="reject": raise DataError("Ambiguous local time")
    key=max(candidates) if policy=="later" else min(candidates)
    return candidates[key]

def parse_cell(text,f,spec):
    if len(text.encode())>MAX_CELL: raise DataError("Cell size limit")
    if text in spec.null_tokens:
        value=None
    elif f.dtype=="utf8":
        value=text
    elif f.dtype=="bool":
        if text not in {"true","false"}: raise DataError("Boolean must be true or false")
        value=text=="true"
    elif f.dtype in {"int64","uint64","decimal128","float64"}:
        normalized=_numeric(text,spec)
        if f.dtype in {"int64","uint64"}:
            if "." in normalized: raise DataError("Integer token has fractional part")
            value=int(normalized)
        else:
            d=Decimal(normalized)
            value=d if f.dtype=="decimal128" else float(d)
            if f.dtype=="float64" and (not math.isfinite(value) or (value==0.0 and d!=0)):
                raise DataError("Float overflow or underflow")
    elif f.dtype=="date32":
        value=datetime.strptime(text,spec.date_format).date()
    elif f.dtype=="timestamp_us":
        value=datetime.strptime(text,spec.timestamp_format)
        if f.timezone is not None:
            value=localize(value,f.timezone,spec.dst_policy)
    else:
        raise DataError("Unsupported text field")
    validate_value(value,f)
    return value

def import_bytes(raw,spec):
    if not isinstance(spec,ImportSpec) or type(raw) is not bytes or len(raw)>RAW_LIMIT:
        raise DataError("Invalid import or raw size limit")
    if spec.format in {"jsonl","arrow","parquet"}:
        from .interchange import import_interchange
        return import_interchange(raw,spec)
    try:
        text=raw.decode(spec.encoding,errors="strict")
    except UnicodeError as exc:
        raise DataError("Invalid encoding") from exc
    if text.startswith("\ufeff"):
        raise DataError("BOM requires explicit utf-8-sig encoding")
    raw_hash=sha256(raw).hexdigest()
    source=sha256(b"aetherdata-import-v1\0"+bytes.fromhex(raw_hash)+canonical(spec.to_dict())).hexdigest()
    lines=io.StringIO(text,newline="").readlines()
    reader=csv.reader(lines,delimiter=spec.delimiter,quotechar=spec.quotechar,
                      escapechar=spec.escapechar,strict=True)
    rows,ids,rejected,locations=[],[],[],[]
    from .contracts import row_identity
    try:
        header=next(reader,None)
        if header is None or tuple(header)!=spec.schema.names:
            raise DataError("Header does not exactly match confirmed schema")
        previous=reader.line_num
        for ordinal,record in enumerate(reader):
            if ordinal>=MAX_ROWS: raise DataError("Logical record limit")
            start,end=previous+1,reader.line_num
            previous=end
            try:
                if len(record)!=len(spec.schema.fields):
                    raise DataError("Record width mismatch")
                row={f.name:parse_cell(v,f,spec) for f,v in zip(spec.schema.fields,record)}
            except (ValueError,ArithmeticError) as exc:
                if spec.error_mode=="reject_all":
                    raise DataError(f"Record {ordinal+1}: {exc}") from exc
                if len(rejected)>=10_000:
                    raise DataError("Quarantine record budget exceeded")
                rejected.append({"record":ordinal+1,"start_line":start,"end_line":end,
                                 "reason":str(exc),"raw_text":"".join(lines[start-1:end])})
                continue
            rows.append(row)
            ids.append(row_identity(source,ordinal))
            locations.append((start,end))
    except csv.Error as exc:
        raise DataError("Malformed CSV; record boundaries cannot be trusted") from exc
    dataset=Dataset(spec.schema,rows,source=source,row_ids=ids)
    return ImportResult(dataset,raw_hash,raw,spec,len(rows)+len(rejected),tuple(rejected),tuple(locations))

def import_dataset(path,spec):
    return import_bytes(_read(Path(path).absolute(),RAW_LIMIT),spec)

def preview(path,spec,limit=200):
    if type(limit) is not int or not 1<=limit<=200:
        raise DataError("Preview limit 1..200")
    result=import_dataset(path,spec)
    from itertools import islice
    return {"rows":list(islice(result.dataset.rows(),limit)),"count":result.dataset.row_count,
            "records":result.records,"rejected":result.rejected,"raw_hash":result.raw_hash,
            "schema":result.dataset.schema.to_dict(),"digest":result.dataset.digest,"row_ids":result.dataset.row_ids[:limit],"locations":result.locations[:limit]}
