import os,subprocess,sys,json
import pytest
from aetherdata import Dataset,DatasetSchema,Field,Project,DataError,Conflict
from aetherdata.jobs import JobManager
from aetherdata.storage import _atomic
from aetherdata.contracts import canonical

def test_real_process_interruption(tmp_path):
    p=Project(tmp_path);d=Dataset(DatasetSchema([Field("x","int64")]),[{"x":1}],source="job");rev=p.commit("x",d,expected_revision=None)
    # Force abrupt process exit at a durable running boundary. No sleep races.
    code="""import os,sys
from aetherdata import Project
from aetherdata.jobs import JobManager
from aetherdata.storage import _atomic
from aetherdata.contracts import canonical
p=Project(sys.argv[1]);m=JobManager(p)
recipe={"name":"x","output":"out","head":p.head(),"plan":[{"op":"select","params":{"fields":["x"]}}]}
with m.guard:
    r=m.submit(recipe)
    r["status"]="running";m._save(r)
    os._exit(17)
"""
    r=subprocess.run([sys.executable,"-c",code,str(tmp_path)])
    assert r.returncode==17
    with pytest.raises(Conflict):JobManager(p)
    JobManager.recover(p,confirm_owner_stopped=True)
    m=JobManager(p)
    try:
        record=json.loads(next(m.root.glob("*.json")).read_bytes())
        assert record["status"]=="interrupted" and p.head()==rev
        job=m.submit(record["recipe"]);m.queue.join()
        assert m.status(job["id"])["status"]=="completed"
        done=m.commit(job["id"],m.status(job["id"])["review"],True)
        assert p.load("out").digest==d.digest and done["revision"]==p.head()
    finally:m.close()

def test_path_and_manifest_guards(tmp_path):
    p=Project(tmp_path/"p")
    d=Dataset(DatasetSchema([Field("x","int64")]),[{"x":1}],source="store")
    rev=p.commit("x",d,expected_revision=None)
    with pytest.raises(DataError):Project(tmp_path/"CON")
    with pytest.raises(DataError):Project(tmp_path/"alias.")
    if os.name=="posix":
        alias=tmp_path/"link";alias.symlink_to(p.root,target_is_directory=True)
        with pytest.raises(DataError):Project(alias)
    raw=canonical({"version":2,"parent":rev,"datasets":{}})
    from hashlib import sha256
    k=sha256(raw).hexdigest();(p.root/"revisions"/k).write_bytes(raw)
    with pytest.raises(DataError,match="version"):p.manifest(k)
    assert p.head()==rev and p.load("x").digest==d.digest
