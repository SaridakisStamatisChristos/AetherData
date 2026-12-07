"""Neutral data envelope; no consumer dependency on Aether repositories."""
from pathlib import Path
from hashlib import sha256
import os,tempfile,shutil
from .contracts import DataError,canonical
from .exports import export_bytes,read_bytes,EXCHANGE_LIMIT
from .storage import _safe,_read,_json,_atomic,META_LIMIT,_sync_dir

def write_envelope(dataset,path,*,provenance=None,quality=None,history=None,split_field=None):
    raw=Path(path)
    if ".." in raw.parts: raise DataError("Traversal refused")
    p=_safe(raw.absolute())
    if p.exists(): raise DataError("Envelope destination exists")
    p.parent.mkdir(parents=True,exist_ok=True)
    data,meta=export_bytes(dataset,"arrow")
    side=canonical(meta)
    if split_field is not None and set(dataset.schema[split_field].categories or ())!={"train","test"}: raise DataError("Invalid split field")
    manifest={"version":1,"kind":"scientific-dataset","artifacts":[{"path":"data.arrow","sha256":sha256(data).hexdigest(),"bytes":len(data)},{"path":"schema.json","sha256":sha256(side).hexdigest(),"bytes":len(side)}],"schema":dataset.schema.to_dict(),"semantic_digest":dataset.digest,"rows":dataset.row_count,"license":dataset.schema.license,"provenance":provenance,"quality":quality,"history":history,"split_field":split_field}
    encoded=canonical(manifest)
    if max(len(side),len(encoded))>META_LIMIT: raise DataError("Envelope metadata limit")
    stage=Path(tempfile.mkdtemp(prefix=".envelope-",dir=p.parent))
    try:
        _atomic(stage/"data.arrow",data); _atomic(stage/"schema.json",side); _atomic(stage/"envelope.json",encoded)
        if read_envelope(stage).digest!=dataset.digest: raise DataError("Envelope validation failed")
        os.rename(stage,p); _sync_dir(p.parent)
    finally:
        if stage.exists(): shutil.rmtree(stage)
    return {"status":"ok","path":str(p),"semantic_digest":dataset.digest,"manifest_sha256":sha256(encoded).hexdigest()}

def read_envelope(path):
    raw=Path(path)
    if ".." in raw.parts: raise DataError("Traversal refused")
    p=_safe(raw.absolute()); m=_json(_read(p/"envelope.json",META_LIMIT))
    required={"version","kind","artifacts","schema","semantic_digest","rows","license","provenance","quality","history","split_field"}
    if type(m) is not dict or set(m)!=required or m["version"]!=1 or m["kind"]!="scientific-dataset": raise DataError("Unknown envelope contract")
    if set(x.name for x in p.iterdir())!={"data.arrow","schema.json","envelope.json"}: raise DataError("Unexpected envelope members")
    if type(m["artifacts"]) is not list or [a["path"] for a in m["artifacts"]]!=["data.arrow","schema.json"]: raise DataError("Invalid artifact declarations")
    data=[]
    for a,limit in zip(m["artifacts"],[EXCHANGE_LIMIT,META_LIMIT]):
        if set(a)!={"path","sha256","bytes"}: raise DataError("Invalid artifact")
        b=_read(p/a["path"],limit)
        if len(b)!=a["bytes"] or sha256(b).hexdigest()!=a["sha256"]: raise DataError("Envelope artifact hash mismatch")
        data.append(b)
    meta=_json(data[1])
    d=read_bytes(data[0],meta)
    if d.digest!=m["semantic_digest"] or d.row_count!=m["rows"] or meta["schema"]!=m["schema"] or d.schema.license!=m["license"]: raise DataError("Envelope semantic mismatch")
    if m["split_field"] is not None and set(d.schema[m["split_field"]].categories or ())!={"train","test"}: raise DataError("Invalid split field")
    return d
