from datetime import datetime,timezone
from decimal import Decimal
import pytest
from aetherdata.contracts import Dataset,DatasetSchema,Field,DataError
from aetherdata.exports import export_dataset,read_export,export_bytes

def test_R8(tmp_path):
    s=DatasetSchema([Field("text","utf8"),Field("u","uint64"),Field("d","decimal128",precision=20,scale=4),Field("t","timestamp_us",timezone="UTC")])
    d=Dataset(s,[{"text":x,"u":2**64-1,"d":Decimal("123.0001"),"t":datetime(1960,1,1,tzinfo=timezone.utc)} for x in [None,"","\\N","\\x","=1+1","α,\n\"z"]],source="R8")
    for fmt in ["arrow","parquet","csv","tsv","jsonl"]:
        p=tmp_path/fmt
        result=export_dataset(d,p,format=fmt)
        assert read_export(p).digest==d.digest
        assert read_export(p).row_ids==d.row_ids
    data,m=export_bytes(d,"csv",spreadsheet=True)
    assert len(m["loss"])==1
    (tmp_path/"csv").write_bytes(b"tamper")
    with pytest.raises(DataError): read_export(tmp_path/"csv")

def test_binary():
    d=Dataset(DatasetSchema([Field("b","binary")]),[{"b":b"\x00"}],source="binary")
    with pytest.raises(DataError): export_bytes(d,"csv")


def test_external_arrow_parquet_and_missing_sidecar(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    d=Dataset(DatasetSchema([Field("u","uint64"),Field("b","binary"),Field("d","decimal128",precision=38,scale=4),Field("t","timestamp_us",timezone="UTC")]),[{"u":2**64-1,"b":b"abc","d":Decimal("123.0001"),"t":datetime(1960,1,1,tzinfo=timezone.utc)}],source="external")
    for fmt in ("arrow","parquet"):
        p=tmp_path/fmt;export_dataset(d,p,format=fmt)
        t=pa.ipc.open_file(p).read_all() if fmt=="arrow" else pq.read_table(p)
        assert t.to_pylist()==list(d.rows()) and t.schema.equals(d.table.schema)
        p.with_name(p.name+".aether.json").unlink()
        with pytest.raises((DataError,OSError)):read_export(p)
