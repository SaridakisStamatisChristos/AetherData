from aetherdata.contracts import Dataset,DatasetSchema,Field
from aetherdata.preprocess import prep_shape,prep_apply,fit_standardization

def test_R7():
    s=DatasetSchema([Field("x","int64"),Field("y","int64",unit="1")])
    d=Dataset(s,[{"x":x,"y":y} for x,y in zip([0,1,2,5,6],[0,None,4,None,12])],source="R7")
    p={"field":"y","axis":"x","groups":[],"max_gap":3}
    out,_=prep_apply(d,prep_shape(s,"interpolate",p),"interpolate",p)
    assert [r["y"] for r in out.rows()]==[0,2,4,None,12]
    p={"field":"y","axis":"x","groups":[],"name":"lag","periods":1}
    out,_=prep_apply(d,prep_shape(s,"lag",p),"lag",p)
    assert [r["lag"] for r in out.rows()]==[None,0,None,4,None]
    s=DatasetSchema([Field("v","int64",unit="1"),Field("part","utf8",categories=("train","test"))])
    def fit(last):
        d=Dataset(s,[{"v":x,"part":"train" if i<3 else "test"} for i,x in enumerate([2,4,6,last])],source="fit")
        return fit_standardization(d,"v",membership="part",ddof=1)
    assert fit(8)==fit(999)
    assert fit(8)["mean"]=="4" and fit(8)["variance"]=="4"
