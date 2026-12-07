"""Independent reader: Python stdlib + PyArrow only, no Aether import."""
import json,sys,hashlib,struct
from datetime import date,datetime,timezone
from decimal import Decimal,localcontext
from pathlib import Path
import pyarrow as pa

def logical_digest(table, sidecar):
    """Independent implementation of documented semantic-v1 encoding."""
    schema=sidecar["schema"]
    prefix=json.dumps(schema,sort_keys=True,ensure_ascii=False,allow_nan=False,separators=(",",":")).encode()
    h=hashlib.sha256(b"aetherdata-semantic-v1\0"+struct.pack("<Q",len(prefix))+prefix)
    for rid,row in zip(sidecar["row_ids"],table.to_pylist()):
        h.update(bytes.fromhex(rid))
        for field in schema["fields"]:
            v=row[field["name"]];kind=field["dtype"]
            if v is None:h.update(b"\x00");continue
            if kind=="bool":raw=bytes([v])
            elif kind=="int64":raw=struct.pack("<q",v)
            elif kind=="uint64":raw=struct.pack("<Q",v)
            elif kind=="float64":raw=struct.pack("<d",0.0 if v==0 else v)
            elif kind=="decimal128":
                with localcontext() as ctx:
                    ctx.prec=80
                    scaled=v.scaleb(field["scale"])
                    if scaled!=scaled.to_integral_value():raise ValueError("Inexact decimal")
                    raw=int(scaled).to_bytes(16,"little",signed=True)
            elif kind in {"utf8","binary"}:
                b=v.encode() if kind=="utf8" else v;raw=struct.pack("<I",len(b))+b
            elif kind=="date32":raw=struct.pack("<i",(v-date(1970,1,1)).days)
            elif kind=="timestamp_us":
                if v.tzinfo is not None:v=v.astimezone(timezone.utc).replace(tzinfo=None)
                delta=v-datetime(1970,1,1);raw=struct.pack("<q",(delta.days*86400+delta.seconds)*1000000+delta.microseconds)
            else:raise ValueError("Unsupported logical field")
            h.update(b"\x01"+raw)
    h.update(struct.pack("<Q",table.num_rows))
    return h.hexdigest()

def read(path):
    p=Path(path); m=json.loads((p/"envelope.json").read_bytes())
    if m["version"]!=1 or m["kind"]!="scientific-dataset": raise ValueError("Unsupported contract")
    if [a["path"] for a in m["artifacts"]]!=["data.arrow","schema.json"]: raise ValueError("Unexpected artifacts")
    for a in m["artifacts"]:
        b=(p/a["path"]).read_bytes()
        if len(b)!=a["bytes"] or hashlib.sha256(b).hexdigest()!=a["sha256"]: raise ValueError("Hash mismatch")
    s=json.loads((p/"schema.json").read_bytes())
    t=pa.ipc.open_file(p/"data.arrow").read_all()
    if s["schema"]!=m["schema"] or t.num_rows!=m["rows"] or len(s["row_ids"])!=t.num_rows or list(t.column_names)!=[f["name"] for f in s["schema"]["fields"]]: raise ValueError("Schema mismatch")
    if logical_digest(t,s)!=m["semantic_digest"]:raise ValueError("Semantic digest mismatch")
    return t,s,m

if __name__=="__main__":
    t,s,m=read(sys.argv[1])
    print(json.dumps({"rows":t.num_rows,"fields":s["schema"]["fields"],"semantic_digest":logical_digest(t,s),"values":t.to_pylist()},default=str))
