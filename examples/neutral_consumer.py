"""Independent reader: Python stdlib + PyArrow only, no Aether import."""
import json,sys,hashlib
from pathlib import Path
import pyarrow as pa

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
    return t,s,m

if __name__=="__main__":
    t,s,m=read(sys.argv[1])
    print(json.dumps({"rows":t.num_rows,"fields":s["schema"]["fields"],"semantic_digest":m["semantic_digest"]}))
