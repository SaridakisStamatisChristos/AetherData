"""Portable scientific reports with exact source artifacts and inert HTML."""
import base64,csv,io,os,tempfile,shutil
from pathlib import Path
from hashlib import sha256
from html import escape
from .contracts import DataError,canonical
from .storage import _safe,_atomic,_sync_dir
from .profile import profile
from .quality import validate_quality
from .catalog import compare
from .visualization import chart_data,render_chart
from .exports import export_bytes

REPORT_LIMIT=768*1024**2

def chart_csv(c):
    # A portable long table: each record's JSON payload preserves exact
    # rational coordinates, row IDs, masks and declared sampling metadata.
    kind=c["kind"]
    if kind=="histogram":
        h=c["histogram"]; records=[{"left":a,"right":b,"count":n} for a,b,n in zip(h["edges"],h["edges"][1:],h["counts"])]
    elif kind=="box":records=[{"minimum":c["minimum"],"maximum":c["maximum"],"quantiles":c["quantiles"],"whisker_policy":c["whisker_policy"]}]
    elif kind=="missingness":
        matrix=c.get("matrix",{});records=[{"kind":"summary",**x} for x in c["columns"]]+[{"kind":"row_mask","row_id":rid,"missing":dict(zip(matrix["fields"],mask))} for rid,mask in zip(matrix.get("row_ids",[]),matrix.get("missing",[]))]
    else:records=c.get("points",c.get("pairs",c.get("columns",c.get("frequencies",[]))))
    out=io.StringIO(newline="");w=csv.writer(out,lineterminator="\r\n")
    w.writerow(["ordinal","record_json"])
    for i,r in enumerate(records):w.writerow([i,canonical(r).decode("utf-8")])
    return out.getvalue().encode("utf-8")

def report_artifacts(d,*,rules=None,charts=None,previous=None,lineage=None):
    if charts is None:charts=[]
    if type(charts) is not list or len(charts)>12:raise DataError("Maximum 12 chart definitions")
    p=profile(d);q=validate_quality(d,rules or [])
    report={"version":1,"dataset_digest":d.digest,"values_digest":d.values_digest,"rows":d.row_count,"schema":d.schema.to_dict(),"profile":p,"quality":q,"lineage":lineage,"comparison":compare(previous,d,alignment="ordinal") if previous is not None else None,"assumptions":["Profile rational moments exact; standard deviation and Pearson coefficient use binary64 display","Charts are display projections; exact source data is provided separately","No causal inference or forecasting"],"warnings":["CSV is not included by default; lossless CSV may contain spreadsheet formulas","Quality findings are diagnostics and not automatic repairs"],"charts":[]}
    data,side=export_bytes(d,"arrow")
    artifacts={"dataset.arrow":data,"dataset.arrow.aether.json":canonical(side),"profile.json":canonical(p),"quality.json":canonical(q),"dictionary.json":canonical(d.schema.to_dict())}
    figures=[]
    for i,spec in enumerate(charts):
        if type(spec) is not dict or set(spec)-{"kind","field","other","limit"} or "kind" not in spec:raise DataError("Invalid chart definition")
        c=chart_data(d,**spec);prefix=f"chart-{i+1:02d}"
        png=render_chart(c,"png")
        files={prefix+".json":canonical(c),prefix+".csv":chart_csv(c),prefix+".svg":render_chart(c,"svg"),prefix+".png":png}
        artifacts.update(files)
        report["charts"].append({"kind":c["kind"],"source":prefix+".json","sha256":sha256(files[prefix+".json"]).hexdigest(),"sampled":c["sampled"]})
        figures.append("<figure><img alt='"+escape(c["kind"],quote=True)+" chart' src='data:image/png;base64,"+base64.b64encode(png).decode("ascii")+"'><figcaption>"+escape(c["kind"]+" · source "+prefix+".json")+"</figcaption></figure>")
    artifacts["report.json"]=canonical(report)
    def section(title,x):return "<h2>"+escape(title)+"</h2><pre>"+escape(canonical(x).decode("utf-8"))+"</pre>"
    html="<!doctype html><html lang='en'><meta charset='utf-8'><meta http-equiv='Content-Security-Policy' content=\"default-src 'none'; img-src data:; style-src 'unsafe-inline'\"><title>AetherData scientific report</title><style>body{font:15px/1.5 system-ui;max-width:1000px;margin:40px auto;padding:0 20px;color:#183346}h1,h2{color:#245b71}pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#eef3f6;padding:14px}img{max-width:100%}figure{margin:24px 0}</style><h1>AetherData · Scientific report</h1><p>"+str(d.row_count)+" rows · "+escape(d.digest)+"</p>"+section("Schema and units",report["schema"])+section("Quality",q)+section("Assumptions and warnings",report["assumptions"]+report["warnings"])+"".join(figures)+section("Profile",p)+section("Lineage and plan",lineage)+section("Comparison",report["comparison"])+"</html>"
    artifacts["report.html"]=html.encode("utf-8")
    if sum(map(len,artifacts.values()))>REPORT_LIMIT:raise DataError("Report artifact budget")
    return artifacts

def write_report(d,path,**options):
    raw=Path(path)
    if ".." in raw.parts:raise DataError("Traversal refused")
    p=_safe(raw.absolute())
    if p.exists():raise DataError("Report destination exists")
    p.parent.mkdir(parents=True,exist_ok=True)
    artifacts=report_artifacts(d,**options)
    manifest={"version":1,"dataset_digest":d.digest,"artifacts":[{"path":n,"bytes":len(b),"sha256":sha256(b).hexdigest()} for n,b in sorted(artifacts.items())]}
    stage=Path(tempfile.mkdtemp(prefix=".report-",dir=p.parent))
    try:
        for n,b in artifacts.items():_atomic(stage/n,b)
        _atomic(stage/"manifest.json",canonical(manifest))
        os.rename(stage,p);_sync_dir(p.parent)
    finally:
        if stage.exists():shutil.rmtree(stage)
    return {"status":"ok","path":str(p),"manifest":manifest}

def write_diagnostic_report(path,*,status,diagnostics,input_digest):
    """A failed operation never becomes a dataset export."""
    if status=="ok":raise DataError("Use scientific report for accepted results")
    p=Path(path)
    if ".." in p.parts:raise DataError("Traversal refused")
    p=_safe(p.absolute())
    if p.exists():raise DataError("Report destination exists")
    p.parent.mkdir(parents=True,exist_ok=True)
    data=canonical({"version":1,"status":status,"input_digest":input_digest,"diagnostics":diagnostics,"accepted_dataset":False})
    if len(data)>64*1024**2:raise DataError("Diagnostic report limit")
    stage=Path(tempfile.mkdtemp(prefix=".diagnostic-",dir=p.parent))
    try:
        _atomic(stage/"diagnostic.json",data)
        manifest={"version":1,"status":status,"accepted_dataset":False,"artifacts":[{"path":"diagnostic.json","bytes":len(data),"sha256":sha256(data).hexdigest()}]}
        _atomic(stage/"manifest.json",canonical(manifest))
        os.rename(stage,p);_sync_dir(p.parent)
        return manifest
    finally:
        if stage.exists():shutil.rmtree(stage)
