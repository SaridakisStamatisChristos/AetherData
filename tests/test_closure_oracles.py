from datetime import datetime
from zoneinfo import ZoneInfo
from fractions import Fraction
import random
import pytest
import pyarrow as pa
import pyarrow.parquet as pq
from aetherdata import Dataset,DatasetSchema,Field,ImportSpec,import_bytes,profile,validate_quality,execute,DataError
from aetherdata.ingest import preview

def test_preview_and_parse(tmp_path):
    raw=b'\xef\xbb\xbfid;v\r\n001;1,20\r\n002;bad\r\n003;NA\r\n'
    s=DatasetSchema([Field("id","utf8"),Field("v","decimal128",precision=8,scale=2)])
    spec=ImportSpec("csv",s,encoding="utf-8-sig",delimiter=";",decimal_mark=",",null_tokens=["NA"],error_mode="quarantine_rows")
    path=tmp_path/"a.csv";path.write_bytes(raw)
    d=import_bytes(raw,spec);p=preview(path,spec)
    assert p["digest"]==d.dataset.digest and p["raw_hash"]==d.raw_hash
    assert p["rows"]==list(d.dataset.rows()) and p["row_ids"]==d.dataset.row_ids and p["locations"]==d.locations
    assert d.records==d.dataset.row_count+len(d.rejected)
    assert d.rejected[0]["raw_text"]=="002;bad\r\n"

def test_profile_ties_correlation_and_dst():
    z=ZoneInfo("Europe/Athens");a=datetime(2025,10,26,3,30,tzinfo=z,fold=0);b=a.replace(fold=1)
    s=DatasetSchema([Field("x","int64"),Field("y","int64"),Field("g","utf8"),Field("t","timestamp_us",timezone=z.key)])
    d=Dataset(s,[{"x":1,"y":2,"g":"b","t":b},{"x":2,"y":4,"g":"a","t":a}],source="ties")
    p=profile(d)
    assert p["columns"][2]["frequencies"]==[{"value":"a","count":1},{"value":"b","count":1}]
    assert next(x for x in p["correlations"] if x["x"]=="x" and x["y"]=="y")["value"]==1
    t=p["columns"][3];assert t["distinct"]==2
    assert t["min"]["iso"]==a.isoformat() and t["max"]["iso"]==b.isoformat()

def test_quality_scalar_boundary():
    rng=random.Random(42);vals=[rng.choice([None,-1,0,1,2]) for _ in range(60)]
    d=Dataset(DatasetSchema([Field("v","int64")]),[{"v":x} for x in vals],source="quality")
    for low,high in [(False,False),(False,True),(True,False),(True,True)]:
        for policy in ("report","fail","pass"):
            expected=sum((v is None and policy=="fail") or (v is not None and not ((v>=0 if low else v>0) and (v<=1 if high else v<1))) for v in vals)
            q=validate_quality(d,[{"op":"range","field":"v","min":0,"max":1,"include_min":low,"include_max":high,"unknown":policy}])
            assert q["rules"][0]["failed"]==expected
            assert q["rules"][0]["unknown"]==vals.count(None)
    assert list(d.rows())==[{"v":v} for v in vals]

def test_parquet_preflight_before_decode(monkeypatch):
    s=DatasetSchema([Field("x","utf8")]);out=pa.BufferOutputStream()
    pq.write_table(pa.Table.from_arrays([pa.array(["a"*100]*100)],schema=s.arrow_schema()),out,compression="zstd",use_dictionary=False)
    from aetherdata import interchange
    monkeypatch.setattr(interchange,"MAX_BYTES",200)
    with pytest.raises(DataError,match="budget"):import_bytes(out.getvalue().to_pybytes(),ImportSpec("parquet",s))

def test_empty_join_and_unit_conflict():
    from aetherdata.joins import join
    s=DatasetSchema([Field("x","int64",unit="m")])
    a=Dataset(s,[],source="empty");b=Dataset(s,[{"x":1}],source="one")
    p={"left_keys":["x"],"right_keys":["x"],"how":"inner","cardinality":"1:1","right_names":{"x":"rx"}}
    r,_=join(a,b,p);assert r.row_count==0 and r.schema.names==("x","rx")
    c=Dataset(DatasetSchema([Field("x","int64",unit="cm")]),[{"x":1}],source="wrong")
    with pytest.raises(DataError):join(a,c,p)

def test_random_plan_against_scalar():
    rng=random.Random(42)
    for _ in range(8):
        vals=[rng.choice([None,-2,-1,0,1,2]) for i in range(20)]
        s=DatasetSchema([Field("x","int64",unit="1")]);d=Dataset(s,[{"x":v} for v in vals],source="plan")
        expr={"op":"gt","left":{"op":"field","name":"x"},"right":{"op":"literal","dtype":"int64","value":0,"unit":"1"}}
        plan=[{"op":"filter","params":{"predicate":expr}},{"op":"derive","params":{"name":"v","expression":{"op":"add","left":{"op":"field","name":"x"},"right":{"op":"literal","dtype":"int64","value":1,"unit":"1"}}}},{"op":"sort","params":{"fields":[{"field":"v","descending":True}]}}]
        pairs=sorted([(i,v) for i,v in enumerate(vals) if v is not None and v>0],key=lambda q:q[1],reverse=True)
        r=execute(d,plan);assert r.status=="ok"
        assert list(r.dataset.rows())==[{"x":v,"v":v+1} for i,v in pairs]
        assert r.dataset.row_ids==tuple(d.row_ids[i] for i,v in pairs)
