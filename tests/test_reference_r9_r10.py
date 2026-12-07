from hashlib import sha256
from datetime import datetime,timezone,timedelta
from decimal import Decimal
import random
import pytest
from aetherdata import Dataset,DatasetSchema,Field,Project,ImportSpec,import_bytes,execute_and_commit,execute,ExecutionCache
from aetherdata.bundle import write_bundle,replay_bundle

def test_R9(tmp_path):
    raw=b"\xef\xbb\xbfk,x\n1,2\n1,3\n2,4\n"
    s=DatasetSchema([Field("k","int64"),Field("x","int64",unit="1")])
    spec=ImportSpec("csv",s,encoding="utf-8-sig")
    r=import_bytes(raw,spec);p=Project(tmp_path/"p")
    rev=p.commit("raw",r.dataset,expected_revision=None,raw_bytes=raw,lineage={"import":spec.to_dict()})
    assert p.raw(sha256(raw).hexdigest())==raw
    plan=[{"op":"deduplicate","params":{"fields":["k"],"keep":"first","null_policy":"equal"}},{"op":"select","params":{"fields":["x"]}}]
    expected=execute(r.dataset,plan).dataset
    def crash():raise RuntimeError("before HEAD")
    with pytest.raises(RuntimeError):p.commit("clean",expected,expected_revision=rev,before_publish=crash)
    assert p.head()==rev and p.load("raw").digest==r.dataset.digest
    result,after=execute_and_commit(p,"raw","clean",plan,expected_revision=rev)
    graph=p.lineage_graph("clean",revision=after)
    assert graph["complete"] and graph["raw_hashes"]==[sha256(raw).hexdigest()]
    assert graph["nodes"][1]["digest"]==r.dataset.digest
    assert result.dataset.digest==expected.digest
    assert p.replay_lineage("clean")["source_replay_complete"]
    assert p.recovery_report()["unpublished_revisions"] and p.head()==after
    out=tmp_path/"replay.zip"
    write_bundle(r.dataset,out,plan=plan,raw=raw,import_spec=spec,confirm_raw=True)
    assert replay_bundle(out)["output_digest"]==expected.digest

def test_R10(tmp_path):
    rng=random.Random(42);epoch=datetime(2025,1,1,tzinfo=timezone.utc)
    s=DatasetSchema([Field("k","int64"),Field("t","timestamp_us",timezone="UTC"),Field("v","decimal128",precision=12,scale=2,unit="1",role="extensive"),Field("keep","bool")],time_axis="t")
    rows=[{"k":i%3,"t":epoch+timedelta(minutes=i),"v":None if i%7==0 else Decimal(rng.randrange(100))/100,"keep":i%5!=0} for i in range(60)]
    left=Dataset(s,rows,source="R10")
    right=Dataset(DatasetSchema([Field("key","int64"),Field("zone","utf8")]),[{"key":i,"zone":str(i)} for i in range(3)],source="R10-dim")
    plan=[{"id":"s","op":"select","params":{"fields":["k","t","v","keep"]}},
          {"id":"f","op":"filter","params":{"predicate":{"op":"field","name":"keep"}}},
          {"id":"j","op":"join","inputs":["f","dim"],"params":{"left_keys":["k"],"right_keys":["key"],"how":"left","cardinality":"m:1"}},
          {"id":"g","op":"group_by","params":{"keys":["zone","t"],"null_group":"separate","aggregates":[{"op":"sum","field":"v","name":"value","semantics":"total"}]}}]
    plan.append({"id":"r","op":"resample","params":{"time":"t","groups":["zone"],"interval":"fixed_us","step":600000000,"anchor":epoch.isoformat(),"aggregates":[{"op":"sum","field":"value","name":"total","semantics":"total"},{"op":"count_rows","name":"n"}],"closed":"left","label":"left","missing":"retain"}})
    cache=ExecutionCache()
    result=execute(left,plan,inputs={"dim":right},cache=cache)
    assert result.status=="ok",result.diagnostics
    groups={}
    for i,r in enumerate(rows):
        if r["keep"]:groups.setdefault(str(r["k"]),{}).setdefault(i//10,[]).append(r["v"])
    expected=[]
    for zone,bins in groups.items():
        for k in range(min(bins),max(bins)+1):
            values=bins.get(k,[]);obs=[v for v in values if v is not None]
            expected.append({"zone":zone,"t":epoch+timedelta(minutes=10*k),"total":sum(obs) if obs else None,"n":len(values)})
    assert list(result.dataset.rows())==expected
    assert len(set(result.dataset.row_ids))==len(expected)
    again=execute(left,plan,inputs={"dim":right},cache=cache)
    assert again.dataset.digest==result.dataset.digest and all(x["cache_hit"] for x in again.diagnostics)
    altered=Dataset(s,[{**r,"v":Decimal("8.25")} if i==1 else r for i,r in enumerate(rows)],source="R10")
    new=execute(altered,plan,inputs={"dim":right},cache=cache)
    assert new.dataset.digest!=result.dataset.digest and not new.diagnostics[0]["cache_hit"]
    path=tmp_path/"r10.zip"
    write_bundle(left,path,plan=plan,inputs={"dim":right})
    assert replay_bundle(path)["output_digest"]==result.dataset.digest
