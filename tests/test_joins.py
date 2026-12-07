import pytest
from aetherdata import DatasetSchema,Field,Dataset,DataError
from aetherdata.joins import join,append

def test_r4_join_counts_and_order():
    s=DatasetSchema([Field("k","int64"),Field("v","utf8")])
    a=Dataset(s,[{"k":k,"v":str(i)} for i,k in enumerate([1,1,2,None])],source="left")
    b=Dataset(s,[{"k":k,"v":str(i)} for i,k in enumerate([1,1,3,None])],source="right")
    for how,n in [("inner",4),("left",6),("right",6),("full",8),("semi",2),("anti",2)]:
        p={"left_keys":["k"],"right_keys":["k"],"how":how,"cardinality":"m:m","allow_many_to_many":True}
        if how not in {"semi","anti"}: p["right_names"]={"k":"rk","v":"rv"}
        d,meta=join(a,b,p)
        assert d.row_count==n and meta["estimated_rows"]==n
        assert len(set(d.row_ids))==n
        if how=="inner":
            assert [(r["v"],r["rv"]) for r in d.rows()]==[(str(i),str(j)) for i in range(2) for j in range(2)]
        assert d.digest==join(a,b,p)[0].digest
    with pytest.raises(DataError): join(a,b,{"left_keys":["k"],"right_keys":["k"],"how":"inner","cardinality":"m:1","right_names":{"k":"rk","v":"rv"}})

def test_null_match_and_budget():
    s=DatasetSchema([Field("k","int64")])
    a=Dataset(s,[{"k":None}],source="a")
    p={"left_keys":["k"],"right_keys":["k"],"how":"inner","cardinality":"1:1","right_names":{"k":"rk"}}
    assert join(a,a,p)[0].row_count==0
    assert join(a,a,{**p,"null_policy":"equal"})[0].row_count==1
    big=Dataset(s,[{"k":1}]*1500,source="big")
    with pytest.raises(DataError,match="estimate"):
        join(big,big,{**p,"cardinality":"m:m","allow_many_to_many":True})
    assert append(a,a,{})[0].row_count==2
