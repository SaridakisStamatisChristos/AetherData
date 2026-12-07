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
    (p/"schema.json").write_text("{}")
    with pytest.raises(DataError): read_envelope(p)
