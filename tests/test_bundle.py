import zipfile
import pytest
from aetherdata import DatasetSchema,Field,ImportSpec,import_bytes,DataError
from aetherdata.bundle import write_bundle,replay_bundle

def test_raw_replay(tmp_path):
    raw=b"x\n1\n2\n";s=ImportSpec("csv",DatasetSchema([Field("x","int64",unit="1")]))
    d=import_bytes(raw,s).dataset
    plan=[{"op":"select","params":{"fields":["x"]}}]
    p=tmp_path/"research.zip"
    with pytest.raises(DataError):write_bundle(d,p,plan=plan,raw=raw,import_spec=s)
    r=write_bundle(d,p,plan=plan,raw=raw,import_spec=s,confirm_raw=True)
    assert r["source_replay"]=="verified" and replay_bundle(p)["output_digest"]==d.digest
    q=tmp_path/"private.zip"
    assert write_bundle(d,q,plan=plan,import_spec=s)["source_replay"]=="external_raw_required"
    with zipfile.ZipFile(p,"a") as z:z.writestr("../bad",b"x")
    with pytest.raises(DataError):replay_bundle(p)
