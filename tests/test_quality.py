import pytest
from aetherdata import DatasetSchema,Field,Dataset,DataError
from aetherdata.quality import validate_quality

def test_quality_no_mutation_and_composite():
    s=DatasetSchema([Field("a","int64"),Field("b","utf8"),Field("v","float64")])
    d=Dataset(s,[{"a":1,"b":"x","v":1.0},{"a":1,"b":"x","v":2.0},{"a":None,"b":"x","v":3.0},{"a":None,"b":"x","v":100.0}],source="fixture")
    before=d.digest
    rules=[{"id":"u","op":"unique","fields":["a","b"],"null_policy":"distinct"},
           {"id":"n","op":"nonnull","fields":["a"]},
           {"id":"r","op":"range","field":"v","min":1.0,"max":3.0},
           {"id":"p","op":"pattern","field":"b","pattern":"ascii_identifier"},
           {"id":"o","op":"outlier","field":"v","severity":"advisory","method":"mad","factor":"2"}]
    result=validate_quality(d,rules)
    assert [r["failed"] for r in result["rules"]]==[2,2,1,0,1]
    assert not result["accepted"] and d.digest==before and d.row_count==4
    with pytest.raises(DataError): validate_quality(d,[{"op":"pattern","field":"b","pattern":"(a+)+"}])

def test_referential():
    s=DatasetSchema([Field("k","int64",unit="1")])
    d=Dataset(s,[{"k":1},{"k":2},{"k":None}],source="left")
    ref=Dataset(s,[{"k":1}],source="right")
    r=validate_quality(d,[{"op":"referential","fields":["k"],"reference":"r","reference_fields":["k"]}],references={"r":ref})
    assert r["rules"][0]["failed"]==1 and r["rules"][0]["unknown"]==1
