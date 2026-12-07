import itertools
from decimal import Decimal
import pytest
from aetherdata.contracts import Dataset, DatasetSchema, Field, DataError
from aetherdata.expressions import compile_expr
from aetherdata.planner import execute, validate_plan

def ref(n): return {"op":"field","name":n}
def pair(op): return {"op":op,"left":ref("x"),"right":ref("y")}
def test_truth_table():
    s=DatasetSchema([Field("x","bool"),Field("y","bool")])
    values=(True,False,None)
    expected_and=((True,False,None),(False,False,False),(None,False,None))
    expected_or=((True,True,True),(True,False,None),(True,None,None))
    for op,table in (("and",expected_and),("or",expected_or)):
        _,f=compile_expr(s,pair(op))
        for i,j in itertools.product(range(3),repeat=2):
            assert f({"x":values[i],"y":values[j]}) is table[i][j]

def test_overflow_decimal_and_plan_failure():
    s=DatasetSchema([Field("x","int64",unit="1"),Field("y","int64",unit="1")])
    d=Dataset(s,[{"x":2**63-1,"y":1}],source="fixture")
    p=[{"op":"derive","params":{"name":"z","expression":pair("add")}}]
    assert execute(d,p).dataset is None
    assert d.row_count==1
    s2=DatasetSchema([Field("x","decimal128",precision=4,scale=2,unit="1"),Field("y","decimal128",precision=4,scale=2,unit="1")])
    d2=Dataset(s2,[{"x":Decimal("0.10"),"y":Decimal("0.20")}],source="fixture")
    r=execute(d2,p)
    assert r.status=="ok"
    assert list(r.dataset.rows())[0]["z"]==Decimal("0.30")
    assert execute(d2,p).dataset.digest==r.dataset.digest
    assert execute(d2,p,cancel=lambda:True).status=="cancelled"

def test_cycle_injection_and_depth():
    s=DatasetSchema([Field("x","bool")])
    with pytest.raises(DataError): validate_plan(s,[{"id":"a","input":"a","op":"select","params":{"fields":["x"]}}])
    with pytest.raises(DataError): compile_expr(s,{"op":"eval","code":"import os"})
    e=ref("x")
    for _ in range(25): e={"op":"not","arg":e}
    with pytest.raises(DataError): compile_expr(s,e)

def test_filter_identity_and_empty_schema():
    s=DatasetSchema([Field("x","bool")])
    d=Dataset(s,[{"x":False},{"x":None},{"x":True}],source="fixture")
    r=execute(d,[{"op":"filter","params":{"predicate":ref("x")}}])
    assert r.dataset.row_ids==(d.row_ids[2],)
    assert r.diagnostics[-1]["unknown"]==1
    e=Dataset(s,[],source="fixture")
    assert execute(e,[{"op":"filter","params":{"predicate":ref("x")}}]).dataset.schema==s
