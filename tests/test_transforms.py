from decimal import Decimal
from aetherdata import DatasetSchema,Field,Dataset,execute

def run(d,op,p):
    return execute(d,[{"op":op,"params":p}])

def test_stable_sort_rename_cast():
    s=DatasetSchema([Field("id","utf8"),Field("x","int64")])
    d=Dataset(s,[{"id":"001","x":2},{"id":"002","x":None},{"id":"003","x":2},{"id":"004","x":1}],source="fixture")
    r=run(d,"sort",{"fields":[{"field":"x","nulls":"first","descending":True}]})
    assert r.status=="ok" and r.dataset.row_ids==tuple(d.row_ids[i] for i in (1,0,2,3))
    rr=run(d,"rename",{"mapping":{"id":"label"}}).dataset
    assert rr.schema["label"].id==s["id"].id
    assert list(rr.rows())[0]["label"]=="001"
    assert list(run(d,"cast",{"field":"id","dtype":"int64"}).dataset.rows())[0]["id"]==1

def test_units_and_rounding():
    s=DatasetSchema([Field("x","float64",unit="m")])
    d=Dataset(s,[{"x":1.25}],source="fixture")
    r=run(d,"convert_unit",{"field":"x","to":"cm"})
    assert r.status=="ok" and list(r.dataset.rows())==[{"x":125.0}]
    assert run(d,"convert_unit",{"field":"x","to":"s"}).dataset is None
    t=Dataset(DatasetSchema([Field("t","decimal128",precision=8,scale=2,unit="degC")]),[{"t":Decimal("0.00")}],source="fixture")
    assert list(run(t,"convert_unit",{"field":"t","to":"K"}).dataset.rows())==[{"t":Decimal("273.15")}]
    a=Dataset(DatasetSchema([Field("x","decimal128",precision=6,scale=3)]),[{"x":Decimal("1.125")}],source="fixture")
    assert run(a,"cast",{"field":"x","dtype":"decimal128","precision":6,"scale":2}).dataset is None
    assert list(run(a,"cast",{"field":"x","dtype":"decimal128","precision":6,"scale":2,"rounding":"half_even"}).dataset.rows())==[{"x":Decimal("1.12")}]
