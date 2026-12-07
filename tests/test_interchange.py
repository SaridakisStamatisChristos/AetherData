from decimal import Decimal
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from aetherdata import DatasetSchema, Field, ImportSpec, import_bytes, DataError

def test_columnar_and_jsonl():
    s=DatasetSchema([Field("x","uint64"),Field("d","decimal128",precision=12,scale=2),Field("t","utf8")])
    table=pa.Table.from_arrays([pa.array([2**64-1,None],type=pa.uint64()),pa.array([Decimal("0.10"),None],type=pa.decimal128(12,2)),pa.array(["",None],type=pa.string())],schema=s.arrow_schema())
    outputs=[]
    for fmt in ("arrow","parquet"):
        sink=pa.BufferOutputStream()
        if fmt=="arrow":
            with pa.ipc.new_file(sink,table.schema) as writer: writer.write_table(table)
        else: pq.write_table(table,sink)
        outputs.append(import_bytes(sink.getvalue().to_pybytes(),ImportSpec(fmt,s)).dataset)
    j=import_bytes(b'{"x":18446744073709551615,"d":0.10,"t":""}\n{"x":null,"d":null,"t":null}\n',ImportSpec("jsonl",s)).dataset
    assert outputs[0].values_digest==outputs[1].values_digest==j.values_digest
    assert outputs[0].digest!=outputs[1].digest
    assert list(j.rows())==table.to_pylist()

def test_rejections():
    s=DatasetSchema([Field("x","int64")])
    for raw in (b'{"x":1,"x":2}',b'{"x":NaN}',b'{"x":[1]}',b'{"x":9223372036854775808}'):
        with pytest.raises(DataError): import_bytes(raw,ImportSpec("jsonl",s))
    out=pa.BufferOutputStream()
    t=pa.table({"x":pa.array([[1]],type=pa.list_(pa.int64()))})
    pq.write_table(t,out)
    with pytest.raises(DataError): import_bytes(out.getvalue().to_pybytes(),ImportSpec("parquet",s))
