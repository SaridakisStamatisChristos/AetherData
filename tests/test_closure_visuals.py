from aetherdata import Dataset,DatasetSchema,Field
from aetherdata.visualization import chart_data,render_chart

def test_missingness_matrix_and_full_summary():
    d=Dataset(DatasetSchema([Field("x","int64"),Field("y","int64")]),[{"x":1,"y":None},{"x":None,"y":2},{"x":None,"y":None}],source="matrix")
    c=chart_data(d,"missingness")
    assert c["matrix"]["missing"]==[[False,True],[True,False],[True,True]]
    assert c["matrix"]["row_ids"]==list(d.row_ids)
    assert [x["missing"] for x in c["columns"]]==[2,2]
    assert b"<svg" in render_chart(c)
    s=chart_data(d,"missingness",limit=1)
    assert s["sampled"] and s["columns"]==c["columns"]
    assert s==chart_data(d,"missingness",limit=1)
