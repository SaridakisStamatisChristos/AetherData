from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo
import pyarrow as pa
import pytest
from aetherdata.contracts import Dataset, DatasetSchema, Field, DataError

def test_exact_and_chunk_invariant():
    s = DatasetSchema([Field("i","int64"), Field("u","uint64"), Field("d","decimal128",precision=38,scale=2),
                       Field("s","utf8"),Field("b","bool"),Field("t","timestamp_us",timezone="Europe/Athens")])
    rows = [{"i":-2**63,"u":2**64-1,"d":Decimal("0.10"),"s":"","b":False,"t":datetime(1960,1,1,tzinfo=ZoneInfo("Europe/Athens"))},
            {"i":2**63-1,"u":0,"d":Decimal("999999999999999999999999999999999999.99"),"s":None,"b":None,"t":None}]
    d = Dataset(s, rows, source="fixture")
    chunked = pa.concat_tables([d.table.slice(0,1),d.table.slice(1,1)])
    e = Dataset.from_arrow(s, chunked, source="fixture")
    assert d.digest == e.digest
    assert list(d.rows()) == rows
    assert d.digest != Dataset(s, reversed(rows), source="fixture").digest
    assert d.digest != Dataset(s, rows, source="different").digest
    assert d.values_digest == Dataset(s, rows, source="different").values_digest

@pytest.mark.parametrize("dtype,value", [("int64",True),("int64",2**63),("uint64",-1),("float64",float("nan")),("float64",1),("bool",0)])
def test_no_coercion(dtype,value):
    with pytest.raises(DataError):
        Dataset(DatasetSchema([Field("x",dtype)]), [{"x":value}], source="x")

def test_decimal_key_category_metadata():
    f=Field("x","decimal128",precision=4,scale=2)
    with pytest.raises(DataError): Dataset(DatasetSchema([f]), [{"x":Decimal("0.001")}],source="x")
    with pytest.raises(DataError): Dataset(DatasetSchema([f]), [{"x":Decimal("100.00")}],source="x")
    s=DatasetSchema([Field("key","utf8",False)],keys=("key",))
    with pytest.raises(DataError): Dataset(s,[{"key":"a"},{"key":"a"}],source="x")
    with pytest.raises(DataError): DatasetSchema([Field("x","utf8"),Field("x","int64")])
    with pytest.raises(DataError): DatasetSchema([Field("x","utf8")],schema_version=2)
    a=Dataset(DatasetSchema([Field("x","utf8",categories=["a","b"])]),[{"x":"a"}],source="x")
    b=Dataset(DatasetSchema([Field("x","utf8",categories=["b","a"])]),[{"x":"a"}],source="x")
    assert a.digest != b.digest

def test_unicode_and_unit_and_empty():
    a=Dataset(DatasetSchema([Field("x","utf8")]),[{"x":"é"}],source="x")
    b=Dataset(a.schema,[{"x":"e\u0301"}],source="x")
    assert a.digest != b.digest
    assert Dataset(a.schema,[],source="x").row_count == 0
    s=DatasetSchema([Field("x","int64",unit="m")])
    assert Dataset(s,[{"x":1}],source="x").digest != Dataset(DatasetSchema([Field("x","int64",unit="cm")]),[{"x":1}],source="x").digest
