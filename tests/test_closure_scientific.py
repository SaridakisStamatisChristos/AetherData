from datetime import date
from decimal import Decimal
import pytest
from aetherdata import Dataset,DatasetSchema,Field,DataError,execute
from aetherdata.preprocess import fit_standardization
from aetherdata.cleaning import fit_imputation
from aetherdata.units import conversion
from fractions import Fraction

def run(d,op,p):return execute(d,[{"op":op,"params":p}])

def test_calendar_leap_and_gap():
    s=DatasetSchema([Field("t","date32"),Field("v","int64",unit="1",role="extensive")],time_axis="t")
    d=Dataset(s,[{"t":date(2024,2,28),"v":1},{"t":date(2024,2,29),"v":2},{"t":date(2024,3,2),"v":3}],source="calendar")
    p={"time":"t","groups":[],"interval":"day","step":1,"anchor":"2024-02-28","aggregates":[{"op":"sum","field":"v","name":"total","semantics":"total"},{"op":"count_rows","name":"n"}],"closed":"left","label":"left","missing":"retain"}
    r=run(d,"resample",p)
    assert r.status=="ok"
    assert list(r.dataset.rows())==[{"t":date(2024,2,28),"total":1,"n":1},{"t":date(2024,2,29),"total":2,"n":1},{"t":date(2024,3,1),"total":None,"n":0},{"t":date(2024,3,2),"total":3,"n":1}]
    g=r.diagnostics[-1]["gap_diagnostics"];assert g["max_elapsed"]==2 and g["empty_bins"]==1 and g["gap_count"]==1
    assert run(d,"resample",{**p,"interval":"month","anchor":"2024-02-01"}).dataset.row_count==2
    bad=Dataset(s,[{"t":date(2024,2,28),"v":1}]*2,source="dup")
    assert run(bad,"resample",p).dataset is None

def test_leakage_and_rolling_oracle():
    s=DatasetSchema([Field("t","int64"),Field("entity","utf8"),Field("x","int64",unit="1")])
    rows=[{"t":i//2,"entity":str(i%2),"x":None if i==2 else i} for i in range(10)]
    d=Dataset(s,rows,source="window")
    p={"field":"x","axis":"t","groups":["entity"],"name":"mean","window":3,"min_periods":1,"alignment":"trailing","nulls":"skip","dtype":"float64"}
    r=run(d,"rolling",p);assert r.status=="ok"
    expected=[]
    for i,row in enumerate(rows):
        vals=[q["x"] for q in rows[:i+1] if q["entity"]==row["entity"] and q["t"]>=row["t"]-2 and q["x"] is not None]
        expected.append(sum(vals)/len(vals) if vals else None)
    assert [r["mean"] for r in r.dataset.rows()]==expected
    modified=Dataset(s,[{**r,"x":10000} if i>=8 else r for i,r in enumerate(rows)],source="window")
    assert [r["mean"] for r in run(modified,"rolling",p).dataset.rows()][:8]==expected[:8]
    l={"field":"x","axis":"t","groups":["entity"],"name":"lag","periods":1}
    assert [r["lag"] for r in run(d,"lag",l).dataset.rows()]==[None,None,0,1,None,3,4,5,6,7]
    assert run(d,"rolling",{**p,"alignment":"centered"}).diagnostics[-1]["causal"] is False
    split={"name":"part","method":"hash","seed":"42","test_fraction":"0.4"}
    a=run(d,"split",split).dataset;b=run(d,"split",split).dataset
    assert a.digest==b.digest and a.row_ids==d.row_ids
    assert set(r["part"] for r in a.rows())=={"train","test"}
    assert run(Dataset(s,[rows[0]],source="one"),"split",split).dataset is None

def test_units_roundtrip_and_boundaries():
    s=DatasetSchema([Field("x","decimal128",precision=12,scale=3,unit="m")])
    d=Dataset(s,[{"x":Decimal("1.250")}],source="units")
    x=run(d,"convert_unit",{"field":"x","to":"cm"}).dataset
    assert list(x.rows())==[{"x":Decimal("125.000")}]
    assert run(x,"convert_unit",{"field":"x","to":"m"}).dataset.digest==d.digest
    assert conversion("%","1")== (Fraction(1,100),Fraction(0))
    with pytest.raises(DataError):conversion("USD","EUR")
    a=Dataset(DatasetSchema([Field("a","float64",unit="1"),Field("b","float64",unit="1")]),[{"a":1.0,"b":0.0}],source="zero")
    p={"name":"z","expression":{"op":"div","left":{"op":"field","name":"a"},"right":{"op":"field","name":"b"}}}
    assert run(a,"derive",p).dataset is None

def test_noop_clean_and_all_null_fit():
    s=DatasetSchema([Field("x","int64")])
    d=Dataset(s,[{"x":1},{"x":2}],source="clean")
    r=run(d,"drop_null",{"fields":["x"]})
    assert r.dataset.digest==d.digest and r.diagnostics[-1]["dropped"]==0
    with pytest.raises(DataError):fit_imputation(Dataset(s,[{"x":None}],source="empty"),"x","mean")
