import json,subprocess,sys
from pathlib import Path
import pytest
from aetherdata import Dataset,DatasetSchema,Field,DataError,write_envelope,read_envelope

def test_independent_consumer(tmp_path):
    d=Dataset(DatasetSchema([Field("v","int64",unit="m"),Field("part","utf8",categories=("train","test"))]),[{"v":4,"part":"train"},{"v":5,"part":"test"}],source="neutral")
    p=tmp_path/"neutral"
    write_envelope(d,p,split_field="part")
    assert read_envelope(p).digest==d.digest
    script=Path(__file__).resolve().parents[1]/"examples"/"neutral_consumer.py"
    x=json.loads(subprocess.check_output([sys.executable,str(script),str(p)]))
    assert x["rows"]==2 and x["fields"][0]["unit"]=="m"
    assert x["semantic_digest"]==d.digest and x["values"]==[{"v":4,"part":"train"},{"v":5,"part":"test"}]
    (p/"schema.json").write_text("{}")
    with pytest.raises(DataError): read_envelope(p)


def test_neutral_exact_types_and_version(tmp_path):
    from decimal import Decimal
    from datetime import datetime,timezone
    s=DatasetSchema([Field("u","uint64"),Field("d","decimal128",precision=38,scale=4),Field("t","timestamp_us",timezone="UTC"),Field("part","utf8",categories=("train","test"))])
    d=Dataset(s,[{"u":2**64-1,"d":Decimal("123.0001"),"t":datetime(1960,1,1,tzinfo=timezone.utc),"part":"test"}],source="neutral-types")
    p=tmp_path/"neutral";write_envelope(d,p,split_field="part")
    script=Path(__file__).resolve().parents[1]/"examples"/"neutral_consumer.py"
    x=json.loads(subprocess.check_output([sys.executable,str(script),str(p)]))
    assert x["semantic_digest"]==d.digest and x["values"][0]["u"]==2**64-1
    assert x["values"][0]["d"]=="123.0001" and x["values"][0]["t"].startswith("1960-01-01")
    m=json.loads((p/"envelope.json").read_bytes());m["version"]=999;(p/"envelope.json").write_text(json.dumps(m))
    with pytest.raises(DataError):read_envelope(p)
