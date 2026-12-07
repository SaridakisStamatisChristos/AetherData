import pytest
from aetherdata import Dataset,DatasetSchema,Field,DataError,execute

def test_candidate_keys_metadata_roundtrip():
    s=DatasetSchema([Field("id","int64"),Field("code","utf8"),Field("v","int64")],keys=["id"],candidate_keys=[["code"]],annotations={"source":"synthetic"},dataset_id="example",dataset_version=1)
    assert DatasetSchema(**s.to_dict())==s
    rows=[{"id":1,"code":"A","v":3},{"id":2,"code":"B","v":4}]
    d=Dataset(s,rows,source="schema")
    with pytest.raises(DataError,match="Duplicate"):Dataset(s,[rows[0],{**rows[1],"code":"A"}],source="schema")
    with pytest.raises(DataError,match="Null"):Dataset(s,[{**rows[0],"code":None}],source="schema")
    r=execute(d,[{"op":"rename","params":{"mapping":{"code":"label"}}},{"op":"select","params":{"fields":["id","label"]}}])
    assert r.status=="ok" and r.dataset.schema.candidate_keys==(("label",),)
    assert r.dataset.schema.annotations==(("source","synthetic"),)
    assert r.dataset.schema.dataset_id=="example"
    x=execute(d,[{"op":"select","params":{"fields":["id","v"]}}]).dataset
    assert x.schema.candidate_keys==()
    assert Dataset(DatasetSchema(**{**s.to_dict(),"annotations":{"source":"changed"}}),rows,source="schema").digest!=d.digest
