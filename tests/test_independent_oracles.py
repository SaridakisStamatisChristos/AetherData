"""Seeded independent reference tests; no production oracle reuse."""
import random,math
from decimal import Decimal
from fractions import Fraction
from datetime import datetime,timezone
from zoneinfo import ZoneInfo
import numpy as np
import pytest
from aetherdata import Dataset,DatasetSchema,Field,DataError,execute,profile
from aetherdata.joins import join
from aetherdata.quality import validate_quality

def rat(x):return Fraction(int(x["numerator"]),int(x["denominator"]))
def test_random_profiles():
    rng=random.Random(42)
    for n in range(1,30):
        vals=[rng.choice([None,-9,-3,0,1,7,10]) for _ in range(n)]
        d=Dataset(DatasetSchema([Field("x","int64")]),[{"x":x} for x in vals],source="oracle")
        p=profile(d)["columns"][0];obs=[x for x in vals if x is not None]
        assert p["observed"]==len(obs) and p["missing"]==n-len(obs)
        if obs:
            m=Fraction(sum(obs),len(obs))
            assert rat(p["sum"])==sum(obs) and rat(p["mean"])==m
            if len(obs)>1:assert rat(p["sample_variance"])==sum((x-m)**2 for x in obs)/(len(obs)-1)
            assert math.isclose(float(rat(p["quantiles"]["1/2"])),float(np.median(obs)),rel_tol=1e-10,abs_tol=1e-12)
def test_random_join_nested_loop():
    rng=random.Random(42)
    s=DatasetSchema([Field("k","int64"),Field("i","int64")])
    for _ in range(20):
        l=[rng.choice([0,1,2,None]) for i in range(7)];r=[rng.choice([0,1,3,None]) for j in range(6)]
        a=Dataset(s,[{"k":x,"i":i} for i,x in enumerate(l)],source="left")
        b=Dataset(s,[{"k":x,"i":i} for i,x in enumerate(r)],source="right")
        for how in ["inner","left","right","full","semi","anti"]:
            expected=[];used=set()
            for i,k in enumerate(l):
                matches=[j for j,v in enumerate(r) if k is not None and k==v]
                used.update(matches)
                if how=="semi":
                    if matches:expected.append((i,None))
                elif how=="anti":
                    if not matches:expected.append((i,None))
                elif matches:expected.extend((i,j) for j in matches)
                elif how in {"left","full"}:expected.append((i,None))
            if how in {"right","full"}:expected.extend((None,j) for j in range(len(r)) if j not in used)
            p={"left_keys":["k"],"right_keys":["k"],"how":how,"cardinality":"m:m","allow_many_to_many":True}
            if how not in {"semi","anti"}:p["right_names"]={"k":"rk","i":"ri"}
            out,_=join(a,b,p)
            assert [(x["i"],x.get("ri")) for x in out.rows()]==expected
            assert len(set(out.row_ids))==len(expected)
def test_dst_range_and_immutable():
    z=ZoneInfo("Europe/Athens")
    a=datetime(2025,10,26,3,30,tzinfo=z,fold=0);b=a.replace(fold=1)
    d=Dataset(DatasetSchema([Field("t","timestamp_us",timezone="Europe/Athens")]),[{"t":a},{"t":b}],source="fold")
    q=validate_quality(d,[{"op":"range","field":"t","min":b.isoformat()}])
    assert q["rules"][0]["failed"]==1
    for buffer in d.table.column(0).chunk(0).buffers():
        if buffer is not None:assert memoryview(buffer).readonly
def test_overflow_and_decimal_scale():
    d=Dataset(DatasetSchema([Field("x","uint64",unit="1")]),[{"x":2**64-1}],source="overflow")
    op={"op":"derive","params":{"name":"bad","expression":{"op":"add","left":{"op":"field","name":"x"},"right":{"op":"literal","dtype":"uint64","unit":"1","value":1}}}}
    assert execute(d,[op]).dataset is None
    d=Dataset(DatasetSchema([Field("x","decimal128",precision=8,scale=3)]),[{"x":Decimal("1.234")}],source="decimal")
    assert execute(d,[{"op":"cast","params":{"field":"x","dtype":"decimal128","precision":8,"scale":2}}]).dataset is None
