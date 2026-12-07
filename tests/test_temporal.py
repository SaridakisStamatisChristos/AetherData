from datetime import datetime, timezone
from aetherdata.contracts import Dataset, DatasetSchema, Field
from aetherdata.temporal import temporal_shape, temporal_apply

def test_R6_resampling():
    s=DatasetSchema([Field("t","timestamp_us",timezone="UTC"),Field("v","int64",unit="1",role="extensive")],time_axis="t")
    d=Dataset(s,[{"t":datetime(2025,1,1,h,m,tzinfo=timezone.utc),"v":v} for h,m,v in [(0,0,1),(0,29,2),(0,30,3),(1,31,4)]],source="R6")
    p={"time":"t","groups":[],"interval":"fixed_us","step":1800000000,"anchor":"2025-01-01T00:00:00+00:00","aggregates":[{"op":"sum","field":"v","name":"sum","semantics":"extensive"},{"op":"count_rows","name":"n"}],"closed":"left","label":"left","missing":"retain"}
    result,_=temporal_apply(d,temporal_shape(s,"resample",p),"resample",p)
    assert [r["sum"] for r in result.rows()]==[3,3,None,4]
    assert [r["n"] for r in result.rows()]==[2,1,0,1]
