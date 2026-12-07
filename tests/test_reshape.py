from aetherdata import DatasetSchema,Field,Dataset,execute
from fractions import Fraction

def run(d,op,p): return execute(d,[{"op":op,"params":p}])
def test_r5_group():
    s=DatasetSchema([Field("g","utf8"),Field("x","int64",unit="1",role="extensive")])
    d=Dataset(s,[{"g":g,"x":x} for g,x in zip(["a","a","b","b",None],[2,None,4,6,8])],source="fixture")
    p={"keys":["g"],"null_group":"separate","aggregates":[{"op":"count_rows","name":"n"},{"op":"count_nonnull","name":"observed","field":"x"},{"op":"sum","name":"total","field":"x","semantics":"extensive quantity"},{"op":"mean","name":"mean","field":"x","dtype":"float64"},{"op":"sample_variance","name":"variance","field":"x","dtype":"float64"}]}
    r=run(d,"group_by",p)
    assert r.status=="ok"
    rows=list(r.dataset.rows())
    assert rows[0]=={"g":"a","n":2,"observed":1,"total":2,"mean":2.0,"variance":None}
    assert rows[1]=={"g":"b","n":2,"observed":2,"total":10,"mean":5.0,"variance":2.0}
    assert sum(x["total"] for x in rows)==20
    assert sum(x["total"] for x in run(d,"group_by",{**p,"null_group":"drop"}).dataset.rows())==12

def test_melt_pivot():
    s=DatasetSchema([Field("id","int64"),Field("a","int64"),Field("b","int64")])
    d=Dataset(s,[{"id":1,"a":2,"b":None},{"id":2,"a":4,"b":5}],source="fixture")
    m=run(d,"melt",{"id_fields":["id"],"value_fields":["a","b"],"variable":"variable","value":"value"}).dataset
    p={"index_fields":["id"],"column":"variable","value":"value","labels":["a","b"],"field_ids":{k:s[k].id for k in ["a","b"]}}
    assert list(run(m,"pivot",p).dataset.rows())==list(d.rows())
    extra=Dataset(m.schema,list(m.rows())+[list(m.rows())[0]],source="duplicate")
    assert run(extra,"pivot",p).dataset is None
