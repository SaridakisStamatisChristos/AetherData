from hashlib import sha256
from concurrent.futures import ThreadPoolExecutor
import pytest
from aetherdata.contracts import Dataset, DatasetSchema, Field, DataError
from aetherdata.storage import Project, Conflict

def sample(n):
    return Dataset(DatasetSchema([Field("x","int64")]),[{"x":n}],source="fixture")

def test_raw_immutable_and_failure(tmp_path):
    p=Project(tmp_path/"p")
    raw=b"\xef\xbb\xbfx\n1\n"
    r=p.commit("x",sample(1),expected_revision=None,raw_bytes=raw)
    assert p.raw(sha256(raw).hexdigest()) == raw
    assert Project(p.root).load("x").digest == sample(1).digest
    def crash(): raise RuntimeError("fault injection")
    with pytest.raises(RuntimeError):
        p.commit("x",sample(2),expected_revision=r,before_publish=crash)
    assert p.head()==r
    assert list(p.load("x").rows())==[{"x":1}]
    r2=p.commit("x",sample(2),expected_revision=r)
    assert p.head()==r2
    assert list(p.load("x",revision=r).rows())==[{"x":1}]
    assert list(p.load("x").rows())==[{"x":2}]

def test_compare_and_swap(tmp_path):
    p=Project(tmp_path/"p")
    old=p.commit("x",sample(1),expected_revision=None)
    def write(n):
        try: return Project(p.root).commit("x",sample(n),expected_revision=old)
        except Conflict: return None
    with ThreadPoolExecutor(max_workers=2) as pool:
        results=list(pool.map(write,[2,3]))
    assert sum(r is not None for r in results)==1
    assert p.head() in results

def test_tamper_and_traversal(tmp_path):
    p=Project(tmp_path/"p")
    r=p.commit("x",sample(1),expected_revision=None)
    artifact=p.manifest(r)["datasets"]["x"]["artifact"]
    (p.root/"objects"/artifact).write_bytes(b"tampered")
    with pytest.raises(DataError): p.load("x")
    with pytest.raises(DataError): p.raw("../x")
    with pytest.raises(DataError): Project(tmp_path/"x"/".."/"p")
