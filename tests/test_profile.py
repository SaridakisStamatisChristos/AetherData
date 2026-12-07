from fractions import Fraction
from decimal import Decimal
import numpy as np
from aetherdata import DatasetSchema,Field,Dataset
from aetherdata.profile import profile

def rat(x): return Fraction(int(x["numerator"]),int(x["denominator"]))
def make(values,kind="float64"):
    return Dataset(DatasetSchema([Field("x",kind)]),[{"x":v} for v in values],source="fixture")

def test_r1_reference():
    p=profile(make([1.0,2.0,None,3.0,4.0]),bins=3)["columns"][0]
    assert p["observed"]==4 and p["missing"]==1 and p["missing_fraction"]==0.2
    assert rat(p["sum"])==10 and rat(p["mean"])==Fraction(5,2)
    assert rat(p["sample_variance"])==Fraction(5,3)
    assert rat(p["population_variance"])==Fraction(5,4)
    assert [rat(p["quantiles"][q]) for q in ["1/4","1/2","3/4"]]==[Fraction(7,4),Fraction(5,2),Fraction(13,4)]
    assert p["histogram"]["counts"]==[1,1,2]
    assert np.isclose(p["sample_sd"]["value"],np.std([1,2,3,4],ddof=1))

def test_r2_cancellation():
    p=profile(make([1e16,1.0,-1e16]))["columns"][0]
    assert rat(p["sum"])==1
    p=profile(make([1e12+1,1e12+2,1e12+3]))["columns"][0]
    assert rat(p["sample_variance"])==1
    for vals in ([None,None],[]):
        p=profile(make(vals))["columns"][0]
        assert p["sum"] is None and p["mean"] is None
    assert profile(make([2.0]))["columns"][0]["sample_variance"] is None

def test_pairwise_and_integer_precision():
    s=DatasetSchema([Field("x","uint64"),Field("y","int64"),Field("z","int64")])
    d=Dataset(s,[{"x":2**64-3,"y":3,"z":1},{"x":2**64-2,"y":2,"z":1},{"x":2**64-1,"y":None,"z":1}],source="fixture")
    p=profile(d)
    m={(x["x"],x["y"]):x for x in p["correlations"]}
    assert m["x","y"]["n"]==2 and m["x","y"]["value"]==-1
    assert m["x","z"]["value"] is None
    assert rat(p["columns"][0]["mean"])==2**64-2
