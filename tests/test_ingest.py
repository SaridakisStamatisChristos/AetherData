from decimal import Decimal
from datetime import datetime
import pytest
from aetherdata import DatasetSchema, Field, ImportSpec, import_bytes, DataError
from aetherdata.ingest import localize

def test_bom_quotes_and_nulls():
    s=DatasetSchema([Field("id","utf8"),Field("text","utf8"),Field("value","decimal128",precision=12,scale=2)])
    spec=ImportSpec("csv",s,encoding="utf-8-sig",null_tokens=("NULL",),delimiter=";",decimal_mark=",")
    raw='\ufeffid;text;value\r\n001;"";1,20\r\n002;"a\r\nb;""q""";NULL\r\n003;NULL;0,00\r\n'.encode("utf-8")
    r=import_bytes(raw,spec)
    assert r.raw_bytes==raw and r.records==3
    assert list(r.dataset.rows())==[{"id":"001","text":"","value":Decimal("1.20")},{"id":"002","text":'a\r\nb;"q"',"value":None},{"id":"003","text":None,"value":Decimal("0.00")}]
    assert r.locations==((2,2),(3,4),(5,5))

def test_quarantine_and_ids():
    s=DatasetSchema([Field("x","int64")])
    raw=b"x\n1\n9223372036854775808\n2\n"
    with pytest.raises(DataError): import_bytes(raw,ImportSpec("csv",s))
    r=import_bytes(raw,ImportSpec("csv",s,error_mode="quarantine_rows"))
    assert r.records==3 and r.dataset.row_count==2 and len(r.rejected)==1
    assert r.rejected[0]["record"]==2
    assert list(r.dataset.rows())==[{"x":1},{"x":2}]

@pytest.mark.parametrize("raw",[b"x,x\n1,2\n",b'x\n"unclosed',b"x\n\xff"])
def test_malformed(raw):
    with pytest.raises(DataError): import_bytes(raw,ImportSpec("csv",DatasetSchema([Field("x","utf8")])))

def test_dst():
    with pytest.raises(DataError): localize(datetime(2025,10,26,3,30),"Europe/Athens","reject")
    with pytest.raises(DataError): localize(datetime(2025,3,30,3,30),"Europe/Athens","reject")
    a=localize(datetime(2025,10,26,3,30),"Europe/Athens","earlier")
    b=localize(datetime(2025,10,26,3,30),"Europe/Athens","later")
    assert b.timestamp()-a.timestamp()==3600
