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


def test_archive_adversarial_members_and_failed_publication(tmp_path,monkeypatch):
    import stat,json,hashlib
    import aetherdata.bundle as mod
    d=import_bytes(b"x\n1\n",ImportSpec("csv",DatasetSchema([Field("x","int64",unit="1")]))).dataset
    plan=[{"op":"select","params":{"fields":["x"]}}]
    original=tmp_path/"original.zip"
    write_bundle(d,original,plan=plan)
    with zipfile.ZipFile(original) as z: contents={n:z.read(n) for n in z.namelist()}
    for variant in ("duplicate","symlink","hash","version","environment","compressed"):
        p=tmp_path/(variant+".zip");data=dict(contents)
        if variant=="hash":data["input.arrow"]+=b"x"
        if variant=="version":
            m=json.loads(data["manifest.json"]);m["version"]=999;data["manifest.json"]=json.dumps(m).encode()
        if variant=="environment":
            e=json.loads(data["environment.json"]);e["dependencies"]["pyarrow"]="0";data["environment.json"]=json.dumps(e).encode()
            m=json.loads(data["manifest.json"])
            for x in m["members"]:
                if x["name"]=="environment.json":x.update(size=len(data["environment.json"]),sha256=hashlib.sha256(data["environment.json"]).hexdigest())
            data["manifest.json"]=json.dumps(m).encode()
        with zipfile.ZipFile(p,"w",compression=zipfile.ZIP_DEFLATED if variant=="compressed" else zipfile.ZIP_STORED) as z:
            for n,v in data.items():z.writestr(n,v)
            if variant=="duplicate":
                with pytest.warns(UserWarning):z.writestr("input.arrow",b"x")
            if variant=="symlink":
                i=zipfile.ZipInfo("link");i.create_system=3;i.external_attr=(stat.S_IFLNK|0o777)<<16;z.writestr(i,b"../outside")
        with pytest.raises(DataError):replay_bundle(p)
    with monkeypatch.context() as m:
        m.setattr(mod,"BUNDLE_LIMIT",1)
        with pytest.raises(DataError):replay_bundle(original)
    with monkeypatch.context() as m:
        def fail(*args):raise OSError("injected replace failure")
        m.setattr(mod.os,"replace",fail)
        with pytest.raises(OSError):write_bundle(d,tmp_path/"failed.zip",plan=plan)
    assert not (tmp_path/"failed.zip").exists() and not list(tmp_path.glob(".bundle-*"))
    assert replay_bundle(original)["output_digest"]==d.digest
