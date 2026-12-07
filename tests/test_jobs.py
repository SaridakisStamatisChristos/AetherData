from threading import Event
import pytest
from aetherdata import Dataset,DatasetSchema,Field,Project,DataError
from aetherdata.jobs import JobManager

def test_job_publish_and_recovery(tmp_path,monkeypatch):
    p=Project(tmp_path);d=Dataset(DatasetSchema([Field("x","int64")]),[{"x":1}],source="job");rev=p.commit("x",d,expected_revision=None)
    m=JobManager(p)
    try:
        job=m.submit({"name":"x","output":"out","head":rev,"plan":[{"op":"select","params":{"fields":["x"]}}]})
        m.queue.join()
        r=m.status(job["id"])
        assert r["status"]=="completed" and p.head()==rev
        with pytest.raises(DataError):m.commit(r["id"],"wrong",True)
        done=m.commit(r["id"],r["review"],True)
        assert done["revision"]==p.head() and p.load("out").digest==d.digest
    finally:m.close()
    n=JobManager(p)
    try:assert n.status(job["id"])["revision"]==p.head()
    finally:n.close()

def test_queue_and_cancel(tmp_path,monkeypatch):
    import aetherdata.jobs as jobs
    p=Project(tmp_path);d=Dataset(DatasetSchema([Field("x","int64")]),[{"x":1}],source="job");rev=p.commit("x",d,expected_revision=None)
    entered,release=Event(),Event();real=jobs.execute
    def gate(*a,**kw):
        entered.set()
        assert release.wait(10)
        return real(*a,**kw)
    monkeypatch.setattr(jobs,"execute",gate)
    m=JobManager(p,max_queue=1);recipe={"name":"x","output":"out","head":rev,"plan":[{"op":"select","params":{"fields":["x"]}}]}
    try:
        a=m.submit(recipe);assert entered.wait(10)
        b=m.submit(recipe)
        with pytest.raises(DataError):m.submit(recipe)
        assert m.cancel(b["id"])["status"]=="cancelled"
        m.cancel(a["id"]);release.set();m.queue.join()
        assert m.status(a["id"])["status"]=="cancelled" and p.head()==rev
    finally:release.set();m.close()
