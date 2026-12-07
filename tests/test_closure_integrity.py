import json,zipfile,hashlib
import pytest
from aetherdata import Dataset,DatasetSchema,Field,DataError,execute
from aetherdata.bundle import write_bundle,replay_bundle

def test_manifest_cannot_authorize_extra_file(tmp_path):
    d=Dataset(DatasetSchema([Field("x","int64")]),[{"x":1}],source="archive")
    p=tmp_path/"a.zip"
    write_bundle(d,p,plan=[{"op":"select","params":{"fields":["x"]}}])
    with zipfile.ZipFile(p) as z: contents={n:z.read(n) for n in z.namelist()}
    m=json.loads(contents["manifest.json"])
    contents["unexpected.txt"]=b"unexpected"
    m["members"].append({"name":"unexpected.txt","size":10,"sha256":hashlib.sha256(b"unexpected").hexdigest()})
    contents["manifest.json"]=json.dumps(m).encode()
    with zipfile.ZipFile(p,"w",compression=zipfile.ZIP_STORED) as z:
        for n,b in contents.items():z.writestr(n,b)
    with pytest.raises(DataError,match="Unexpected"):replay_bundle(p)

@pytest.mark.parametrize("op,x,y",[("mul",1e-300,1e-300),("div",1e-300,1e300),("exp",-1000.0,1.0)])
def test_underflow_is_not_zero(op,x,y):
    s=DatasetSchema([Field("x","float64",unit="1"),Field("y","float64",unit="1")])
    d=Dataset(s,[{"x":x,"y":y}],source="underflow")
    a={"op":"field","name":"x"};b={"op":"field","name":"y"}
    expr={"op":op,"arg":a} if op=="exp" else {"op":op,"left":a,"right":b}
    r=execute(d,[{"op":"derive","params":{"name":"z","expression":expr}}])
    assert r.status=="invalid_input" and r.dataset is None
    assert "underflow" in str(r.diagnostics).lower()
