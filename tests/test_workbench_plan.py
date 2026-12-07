import json,threading,urllib.request,urllib.error
import pytest
from aetherdata import Dataset,DatasetSchema,Field,Project,execute
from aetherdata.workbench import Workbench

def test_full_review_required(tmp_path):
    p=Project(tmp_path)
    d=Dataset(DatasetSchema([Field("x","int64",unit="1")]),[{"x":1},{"x":2}],source="plan")
    rev=p.commit("x",d,expected_revision=None)
    with Workbench(p) as server:
        t=threading.Thread(target=server.serve_forever,daemon=True);t.start()
        def req(route,data):
            req=urllib.request.Request(server.origin+"/api/"+route,data=json.dumps(data).encode(),headers={"Content-Type":"application/json","Origin":server.origin,"X-Aether-Token":server.token})
            return json.loads(urllib.request.urlopen(req).read())
        try:
            plan=[{"op":"select","params":{"fields":["x"]}}]
            q={"name":"x","output":"out","head":rev,"plan":plan}
            with pytest.raises(urllib.error.HTTPError): req("plan-commit",q)
            assert p.head()==rev
            assert req("plan-preview",q)["nonfinal"]
            r=req("plan-review",q)
            assert r["after"]["digest"]==execute(d,plan).dataset.digest
            result=req("plan-commit",{**q,"review":r["review"],"confirmed":True})
            assert result["revision"]==p.head()
            assert p.load("out").digest==r["after"]["digest"]
        finally:server.shutdown();t.join()
