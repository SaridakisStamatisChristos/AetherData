from aetherdata import DatasetSchema,Field,Dataset,Project
from aetherdata.planner import execute,ExecutionCache,execute_and_commit
import pytest

def make(n,source):
    s=DatasetSchema([Field("k","int64"),Field("v","int64")])
    return Dataset(s,[{"k":1,"v":n}],source=source)

def plan():
    return [{"id":"a","input":"input","op":"select","params":{"fields":["k","v"]}},
            {"id":"b","input":"right","op":"select","params":{"fields":["k","v"]}},
            {"id":"j","inputs":["a","b"],"op":"join","params":{"left_keys":["k"],"right_keys":["k"],"how":"inner","cardinality":"1:1","right_names":{"k":"rk","v":"rv"}}}]

def test_dag_cache():
    a,b=make(2,"a"),make(3,"b")
    cache=ExecutionCache()
    r=execute(a,plan(),inputs={"right":b},cache=cache)
    assert r.status=="ok"
    again=execute(a,plan(),inputs={"right":b},cache=cache)
    assert again.dataset.digest==r.dataset.digest and all(x["cache_hit"] for x in again.diagnostics)
    changed=execute(a,plan(),inputs={"right":make(4,"b")},cache=cache)
    assert [x["cache_hit"] for x in changed.diagnostics]==[True,False,False]
    k=next(iter(cache._entries))
    _,d,details=cache._entries[k];cache._entries[k]=("0"*64,d,details)
    assert execute(a,plan(),inputs={"right":b},cache=cache).dataset is None

def test_quality_no_publish(tmp_path):
    p=Project(tmp_path/"p")
    r=p.commit("a",make(2,"a"),expected_revision=None)
    r=p.commit("b",make(3,"b"),expected_revision=r)
    result,rev=execute_and_commit(p,"a","out",plan(),expected_revision=r,inputs={"right":"b"},
        quality_rules=[{"op":"range","field":"v","min":100}])
    assert result.status=="constraint_failed" and rev is None and p.head()==r
    result,rev=execute_and_commit(p,"a","out",plan(),expected_revision=r,inputs={"right":"b"})
    assert result.status=="ok" and p.load("out").digest==result.dataset.digest


def test_cache_diagnostic_integrity_and_preflight():
    from aetherdata.planner import preflight_plan
    a,b=make(2,"a"),make(3,"b")
    estimates=preflight_plan(a,plan(),inputs={"right":b})
    assert estimates["nodes"][-1]["output_rows_upper"]==3
    cache=ExecutionCache()
    r=execute(a,plan(),inputs={"right":b},cache=cache)
    assert r.status=="ok"
    k=r.diagnostics[0]["cache_key"]
    digest,d,details=cache._entries[k]
    cache._entries[k]=(digest,d,details[:-1]+b"x")
    assert execute(a,plan(),inputs={"right":b},cache=cache).status=="invalid_input"
