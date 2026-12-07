import json
from aetherdata import Dataset,DatasetSchema,Field
from aetherdata.reports import write_report
from aetherdata.exports import read_export

def test_report(tmp_path):
    d=Dataset(DatasetSchema([Field("x","int64",unit="m"),Field("<script>","utf8")]),[{"x":1,"<script>":"<img onerror=alert(1)>"},{"x":None,"<script>":""}],source="report")
    p=tmp_path/"report"
    write_report(d,p,charts=[{"kind":"histogram","field":"x"}])
    assert read_export(p/"dataset.arrow").digest==d.digest
    h=(p/"report.html").read_text()
    assert "<script>" not in h and "&lt;script&gt;" in h
    assert "data:image/png;base64," in h
    c=json.loads((p/"chart-01.json").read_bytes())
    assert sum(c["histogram"]["counts"])==1
    assert (p/"chart-01.png").read_bytes().startswith(b"\x89PNG")
