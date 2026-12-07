"""Offline synthetic reference gallery: explicit inputs, expected results and editable plans."""
from datetime import datetime,date,timezone
from decimal import Decimal
from fractions import Fraction
from .contracts import Dataset,DatasetSchema,Field,DataError
from .ingest import ImportSpec,import_bytes
from .planner import execute
from .profile import wire
from .quality import validate_quality
from .cleaning import fit_imputation
from .preprocess import fit_standardization
from .exports import export_bytes,read_bytes

def _d(fields,rows,**kw): return Dataset(DatasetSchema(fields,**kw),rows,source="gallery-v1")
def _op(op,**params):return {"op":op,"params":params}
def _field(n):return {"op":"field","name":n}
def _lit(v):return {"op":"literal","dtype":"int64","value":v,"unit":"1"}

def _examples():
    simple=_d([Field("x","int64",unit="1"),Field("g","utf8",categories=("a","b")),Field("t","int64")],[{"x":x,"g":g,"t":i} for i,(x,g) in enumerate([(2,"a"),(None,"a"),(4,"b"),(4,"b")])])
    training=_d([Field("x","int64",unit="1"),Field("g","utf8",categories=("a","b")),Field("t","int64")],[{"x":2,"g":"a","t":0},{"x":4,"g":"b","t":1}])
    thermal=_d([Field("a","float64",unit="degC"),Field("b","float64",unit="degC")],[{"a":20.0,"b":12.0}])
    wide=_d([Field("id","int64"),Field("a","int64",unit="m"),Field("b","int64",unit="m")],[{"id":1,"a":2,"b":3}])
    temporal=_d([Field("t","timestamp_us",timezone="UTC"),Field("v","int64",unit="1",role="extensive")],[{"t":datetime(2025,1,1,0,m,tzinfo=timezone.utc),"v":v} for m,v in [(0,2),(30,4)]],time_axis="t")
    dates=_d([Field("t","date32"),Field("v","int64",unit="1")],[{"t":date(2025,1,1),"v":1},{"t":date(2025,3,1),"v":3}],time_axis="t")
    part=_d([Field("x","int64",unit="1"),Field("part","utf8",categories=("train","test"))],[{"x":x,"part":"train" if i<3 else "test"} for i,x in enumerate([2,4,6,8])])
    right=_d([Field("g","utf8",categories=("a","b")),Field("label","utf8")],[{"g":"a","label":"A"},{"g":"b","label":"B"}])
    join={"op":"join","inputs":["input","right"],"params":{"left_keys":["g"],"right_keys":["g"],"how":"left","cardinality":"m:1","right_names":{"g":"right_g"}}}
    spec=lambda fields,**p:ImportSpec("csv",DatasetSchema(fields),**p)
    def imported(id,title,raw,s,expected):return (id,title,import_bytes(raw,s).dataset,None,expected,None,None)
    def plan(id,title,d,ops,expected,extra=None):return (id,title,d,ops,expected,extra,None)
    yield imported("sensor","Sensor CSV",b"x\n1\n2\n",spec([Field("x","int64",unit="m")]),{"field":"x","values":[1,2]})
    yield imported("locale","Locale decimal",b"x\n1,25\n",spec([Field("x","decimal128",precision=8,scale=2)],delimiter=";",decimal_mark=","),{"field":"x","values":[Decimal("1.25")]})
    yield imported("null","Explicit missing token",b"x\nNA\n1\n",spec([Field("x","int64")],null_tokens=["NA"]),{"field":"x","values":[None,1]})
    yield plan("select","Column selection",simple,[_op("select",fields=["x"])],{"fields":["x"]})
    yield plan("filter","Three-valued filter",simple,[_op("filter",predicate={"op":"gt","left":_field("x"),"right":_lit(2)})],{"field":"x","values":[4,4]})
    yield plan("rename","Stable field rename",simple,[_op("rename",mapping={"x":"measurement"})],{"fields":["measurement","g","t"]})
    yield plan("sort","Stable sort with nulls",simple,[_op("sort",fields=[{"field":"x","descending":True,"nulls":"last"}])],{"field":"x","values":[4,4,2,None]})
    yield plan("cast","Checked cast",simple,[_op("cast",field="x",dtype="float64")],{"field":"x","values":[2.0,None,4.0,4.0]})
    yield plan("temperature","Thermal difference",thermal,[_op("derive",name="delta",expression={"op":"sub","left":_field("a"),"right":_field("b")})],{"field":"delta","values":[8.0]})
    yield plan("calibration","Physical calibration",wide,[_op("convert_unit",field="a",to="cm")],{"field":"a","values":[200]})
    yield plan("category","Category recoding",simple,[_op("recode",field="g",mapping={"a":"A","b":"B"})],{"field":"g","values":["A","A","B","B"]})
    yield plan("drop","Drop explicit null",simple,[_op("drop_null",fields=["x"])],{"rows":3})
    yield plan("constant","Constant imputation",simple,[_op("fill_constant",field="x",value=0)],{"field":"x","values":[2,0,4,4]})
    yield plan("forward","Entity forward fill",simple,[_op("forward_fill",field="x",groups=["g"],order="t",limit=1)],{"field":"x","values":[2,2,4,4]})
    yield plan("fit","Training mean imputation",simple,[_op("fill_fitted",field="x",fit=fit_imputation(training,"x","mean"))],{"field":"x","values":[2,3,4,4]})
    yield plan("dedupe","Declared duplicate policy",simple,[_op("deduplicate",fields=["x"],keep="first",null_policy="equal")],{"rows":3})
    yield plan("join","Many-to-one left join",simple,[join],{"field":"label","values":["A","A","B","B"]},{"right":right})
    yield plan("full","Full outer join",simple,[{**join,"params":{**join["params"],"how":"full"}}],{"rows":4},{"right":right})
    yield plan("append","Schema-exact append",simple,[{"op":"append","inputs":["input","right"],"params":{}}],{"rows":8},{"right":simple})
    yield plan("group","Exact grouped counts",simple,[_op("group_by",keys=["g"],aggregates=[{"op":"count_rows","name":"n"}],null_group="separate")],{"field":"n","values":[2,2]})
    yield plan("reshape","Melt and pivot",wide,[_op("melt",id_fields=["id"],value_fields=["a","b"],variable="variable",value="value"),_op("pivot",index_fields=["id"],column="variable",value="value",labels=["a","b"])],{"field":"b","values":[3]})
    for id,title,d,kind,step,anchor,expected in [("utc","UTC fixed bins",temporal,"fixed_us",900000000,"2025-01-01T00:00:00+00:00",[2,None,4]),("month","Calendar month bins",dates,"month",1,"2025-01-01",[1,None,3])]:
        yield plan(id,title,d,[_op("resample",time="t",groups=[],interval=kind,step=step,anchor=anchor,aggregates=[{"op":"sum","field":"v","name":"s","semantics":"total"}],closed="left",label="left",missing="retain")],{"field":"s","values":expected})
    yield plan("interpolation","Bounded interpolation",simple,[_op("interpolate",field="x",axis="t",groups=[],max_gap=2)],{"field":"x","values":[2,3,4,4]})
    yield plan("lag","Causal lag",simple,[_op("lag",field="x",axis="t",groups=[],name="lag",periods=1)],{"field":"lag","values":[None,2,None,4]})
    yield plan("difference","Causal difference",simple,[_op("difference",field="x",axis="t",groups=[],name="diff",periods=1)],{"field":"diff","values":[None,None,None,0]})
    yield plan("rolling","Trailing mean",simple,[_op("rolling",field="x",axis="t",groups=[],name="mean",window=2,min_periods=1,alignment="trailing",nulls="skip",dtype="float64")],{"field":"mean","values":[2.0,2.0,4.0,4.0]})
    yield plan("split","Temporal split",temporal,[_op("split",name="part",method="time",axis="t",cutoff="2025-01-01T00:30:00+00:00")],{"field":"part","values":["train","test"]})
    yield plan("standardize","Training-only standardization",part,[_op("standardize",field="x",name="z",fit=fit_standardization(part,"x",membership="part",ddof=1))],{"field":"z","values":[-1.0,0.0,1.0,2.0]})
    exact=_d([Field("u","uint64"),Field("d","decimal128",precision=20,scale=4)],[{"u":2**64-1,"d":Decimal("1.0001")}])
    for fmt in ["arrow","parquet","csv","tsv","jsonl"]:yield (fmt,"Exact "+fmt+" exchange",exact,None,{"digest":exact.digest},None,fmt)
    yield ("quality","Duplicate-key diagnostic",simple,None,{"accepted":False},None,"quality")
    yield plan("invalid","Rejected incompatible cast",simple,[_op("cast",field="g",dtype="int64")],{"status":"invalid_input"})

def gallery():
    return {"version":1,"examples":[{"id":e[0],"title":e[1],"limitations":"Synthetic bounded fixture; not a performance claim"} for e in _examples()]}

def run_example(id,*,output_path=None):
    for name,title,d,plan,expected,inputs,mode in _examples():
        if name!=id:continue
        output=d;status="ok"
        if plan:
            r=execute(d,plan,inputs=inputs);status=r.status;output=r.dataset
        elif mode=="quality":
            q=validate_quality(d,[{"op":"unique","fields":["x"]}])
            if q["accepted"]!=expected["accepted"]:raise AssertionError(name)
            artifact=None
            if output_path is not None:
                from .reports import write_report
                artifact=write_report(d,output_path,rules=[{"op":"unique","fields":["x"]}])["manifest"]
            return {"id":name,"title":title,"status":"ok","quality":q,"input_digest":d.digest,"plan":None,"report":artifact}
        elif mode:
            b,m=export_bytes(d,mode);output=read_bytes(b,m)
        if "status" in expected:
            if status!=expected["status"] or output is not None:raise AssertionError(name)
        else:
            if status!="ok" or output is None:raise AssertionError(name+" "+status)
            if "rows" in expected and output.row_count!=expected["rows"]:raise AssertionError(name)
            if "fields" in expected and list(output.schema.names)!=expected["fields"]:raise AssertionError(name)
            if "digest" in expected and output.digest!=expected["digest"]:raise AssertionError(name)
            if "field" in expected and [r[expected["field"]] for r in output.rows()]!=expected["values"]:raise AssertionError(name)
        artifact=None
        if output_path is not None:
            if output is None:
                from .reports import write_diagnostic_report
                artifact=write_diagnostic_report(output_path,status=status,diagnostics=r.diagnostics,input_digest=d.digest)
            else:
                from .reports import write_report
                artifact=write_report(output,output_path,charts=[{"kind":"missingness"}],lineage={"input_digest":d.digest,"plan":plan})["manifest"]
        return {"id":name,"title":title,"status":status,"reference_passed":True,"report":artifact,"input_digest":d.digest,"output_digest":output.digest if output else None,"plan":plan,"expected":{k:[wire(x) for x in v] if k=="values" else v for k,v in expected.items()},"limitations":"Synthetic fixture; sample plans require matching schema and inputs"}
    raise DataError("Unknown gallery example")
