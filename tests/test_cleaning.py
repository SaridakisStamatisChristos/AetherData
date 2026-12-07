from aetherdata import DatasetSchema,Field,Dataset,execute
from aetherdata.cleaning import fit_imputation
import pytest

def run(d,op,p): return execute(d,[{"op":op,"params":p}])
def test_fill_and_masks():
    s=DatasetSchema([Field("x","int64"),Field("t","int64")])
    d=Dataset(s,[{"x":2,"t":0},{"x":None,"t":1},{"x":None,"t":2},{"x":4,"t":3}],source="fixture")
    r=run(d,"forward_fill",{"field":"x","groups":[],"order":"t","limit":1})
    assert r.status=="ok" and [x["x"] for x in r.dataset.rows()]==[2,2,None,4]
    assert r.diagnostics[-1]["imputed_mask"]["bits"]=="02"
    assert list(d.rows())[1]["x"] is None
    assert run(d,"drop_null",{"fields":["x"]}).dataset.row_count==2

def test_fitted_holdout_and_duplicates():
    s=DatasetSchema([Field("x","int64")])
    train=Dataset(s,[{"x":2},{"x":4},{"x":6}],source="train")
    fit=fit_imputation(train,"x","mean")
    for hold in (100,-100):
        d=Dataset(s,[{"x":hold},{"x":None}],source="test")
        r=run(d,"fill_fitted",{"field":"x","fit":fit})
        assert list(r.dataset.rows())==[{"x":hold},{"x":4}]
    d=Dataset(s,[{"x":1},{"x":None},{"x":1},{"x":None}],source="fixture")
    r=run(d,"deduplicate",{"fields":["x"],"keep":"last","null_policy":"equal"})
    assert r.dataset.row_ids==d.row_ids[2:]
