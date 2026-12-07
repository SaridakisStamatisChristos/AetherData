from dataclasses import replace
import pytest
from aetherdata import DatasetSchema,Field,Dataset,DataError,Project
from aetherdata.catalog import compare,catalog

def test_explicit_comparison(tmp_path):
    s=DatasetSchema([Field("id","int64"),Field("x","utf8")])
    a=Dataset(s,[{"id":1,"x":"a"},{"id":2,"x":"b"}],source="a")
    b=Dataset(s,[{"id":2,"x":"b"},{"id":1,"x":"a"}],source="b")
    assert compare(a,b,alignment="key",keys=["id"])["changed_matched_rows"]==0
    assert compare(a,b,alignment="ordinal")["changed_matched_rows"]==2
    assert compare(a,a,alignment="ordinal")["changed_matched_rows"]==0
    bad=Dataset(s,[{"id":1,"x":"a"},{"id":1,"x":"b"}],source="bad")
    with pytest.raises(DataError): compare(a,bad,alignment="key",keys=["id"])
    p=Project(tmp_path/"p")
    r=p.commit("x",a,expected_revision=None)
    p.commit("x",b,expected_revision=r)
    assert catalog(Project(p.root))["datasets"][0]["digest"]==b.digest
    assert catalog(p,revision=r)["datasets"][0]["digest"]==a.digest
