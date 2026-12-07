from aetherdata import Dataset,DatasetSchema,Field
from aetherdata.visualization import chart_data,render_chart

def test_chart_sources():
    d=Dataset(DatasetSchema([Field("x","int64"),Field("y","int64"),Field("group","utf8")]),[{"x":i,"y":None if i==2 else i*2,"group":"a" if i%2 else "b"} for i in range(10)],source="chart")
    h=chart_data(d,"histogram",field="y")
    assert sum(h["histogram"]["counts"])==9
    m=chart_data(d,"missingness")
    assert m["columns"][1]["missing"]==1
    s=chart_data(d,"scatter",field="y",other="x",limit=3)
    assert s["sampled"] and len(s["points"])==3 and s==chart_data(d,"scatter",field="y",other="x",limit=3)
    for k,c in [("histogram",h),("missingness",m),("scatter",s),("box",chart_data(d,"box",field="y")),("category",chart_data(d,"category",field="group")),("correlation",chart_data(d,"correlation"))]:
        assert b"<svg" in render_chart(c)
        assert render_chart(c,"png").startswith(b"\x89PNG")
