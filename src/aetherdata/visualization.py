"""Scientific figure source data and deterministic local rendering."""
from fractions import Fraction
from hashlib import sha256
from datetime import datetime,date,timezone
from io import BytesIO
from threading import RLock
import math
from .contracts import DataError
from .profile import profile,wire
from .expressions import NUMERIC
from .temporal import instant

_render_lock=RLock()
def chart_data(d,kind,*,field=None,other=None,limit=1000):
    if type(limit) is not int or not 1<=limit<=5000: raise DataError("Plot mark budget")
    if kind not in {"histogram","box","category","scatter","correlation","missingness","time"}: raise DataError("Unsupported chart")
    result={"version":1,"kind":kind,"dataset_digest":d.digest,"rows":d.row_count,"sampled":False,"field":field,"other":other,"unit":None}
    if kind in {"histogram","box","category","scatter","time"}:
        f=d.schema[field];result["unit"]=f.unit
    if kind in {"histogram","box","category","correlation","missingness"}:
        p=profile(d)
        if kind=="missingness":
            result["columns"]=[{"field":x["field"],"missing":x["missing"],"observed":x["observed"]} for x in p["columns"]]
            matrix_limit=min(limit,max(1,100000//len(d.schema.fields)))
            indices=range(d.row_count)
            if d.row_count>matrix_limit:
                import heapq
                indices=sorted(heapq.nsmallest(matrix_limit,indices,key=lambda i:sha256(d.row_ids[i].encode()).digest()))
                result["sampled"]=True;result["sampling"]="lowest SHA-256(row_id), original order"
            indices=list(indices)
            import pyarrow as pa
            table=d.table.take(pa.array(indices,type=pa.int64()))
            masks=[table[f.name].is_null().to_pylist() for f in d.schema.fields]
            result["matrix"]={"fields":list(d.schema.names),"row_ids":[d.row_ids[i] for i in indices],"missing":[[col[i] for col in masks] for i in range(len(indices))],"full_summary":True}
        elif kind=="correlation":
            result["fields"]=p["correlation_fields"];result["pairs"]=p["correlations"]
        else:
            c=next(x for x in p["columns"] if x["field"]==field)
            result.update(observed=c["observed"],missing=c["missing"])
            if kind=="histogram":
                if "histogram" not in c: raise DataError("Numeric histogram required")
                result["histogram"]=c["histogram"]
            elif kind=="box":
                if "quantiles" not in c: raise DataError("Numeric box required")
                result.update(quantiles=c["quantiles"],minimum=c["min"],maximum=c["max"],whisker_policy="min/max (not Tukey outliers)")
            else:
                if "frequencies" not in c: raise DataError("Category field required")
                if len(c["frequencies"])>100: raise DataError("Category plot exceeds 100 marks; select/filter explicitly")
                result["frequencies"]=c["frequencies"]
    else:
        if f.dtype not in NUMERIC: raise DataError("Numeric ordinate required")
        g=d.schema[other]
        if kind=="scatter" and g.dtype not in NUMERIC: raise DataError("Numeric scatter coordinate required")
        if kind=="time" and (g.dtype not in {"date32","timestamp_us"} or g.dtype=="timestamp_us" and not g.timezone): raise DataError("Declared date or aware timestamp required")
        result["other_unit"]=g.unit
        points=[]
        for rid,row in zip(d.row_ids,d.rows()):
            x,y=row[other],row[field]
            if kind=="scatter" and (x is None or y is None): continue
            if kind=="time" and x is None: raise DataError("Null time coordinate")
            points.append({"id":rid,"x":wire(x),"y":wire(y)})
        result["eligible"]=len(points)
        if len(points)>limit:
            if kind=="time": raise DataError("Time plot exceeds mark limit; filter explicitly to preserve null gaps")
            points=sorted(points,key=lambda p:sha256(p["id"].encode()).digest())[:limit]
            result["sampled"]=True;result["sampling"]="lowest SHA-256(row_id)"
        result["points"]=points
    return result

def _numeric(v):
    if v is None:return math.nan
    if isinstance(v,dict):
        if "numerator" in v:return float(Fraction(int(v["numerator"]),int(v["denominator"])))
        if "int" in v:return float(int(v["int"]))
        if "decimal" in v:return float(v["decimal"])
    return float(v)

def render_chart(c,format="svg"):
    if format not in {"svg","png"}:raise DataError("Unsupported plot format")
    import matplotlib
    from matplotlib.figure import Figure
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    with _render_lock,matplotlib.rc_context({"svg.hashsalt":"aetherdata-v1","text.usetex":False,"text.parse_math":False}):
        fig=Figure(figsize=(7.6,4.2),layout="constrained",facecolor="#f5f8fa");FigureCanvasAgg(fig)
        ax=fig.add_subplot(111);kind=c["kind"]; field=c.get("field") or "";unit=c.get("unit")
        label=field+(" ["+unit+"]" if unit else "")
        if kind=="histogram":
            h=c["histogram"];edges=[_numeric(x) for x in h["edges"]]
            if edges:
                if any(not math.isfinite(x) for x in edges): raise DataError("Unrepresentable plot coordinate")
                widths=[b-a for a,b in zip(edges,edges[1:])]
                if any(w<=0 for w in widths):
                    if h.get("constant_bin"):ax.bar([0],h["counts"],color="#347e99");ax.set_xticks([0],[str(edges[0])])
                    else:ax.bar(range(len(h["counts"])),h["counts"],color="#347e99");ax.set_xlabel("Exact bins (index; edges in source)")
                else:ax.bar(edges[:-1],h["counts"],width=widths,align="edge",color="#347e99",edgecolor="#f5f8fa")
            ax.set_xlabel(label);ax.set_ylabel("Observed count")
        elif kind=="box":
            q=c["quantiles"]
            if q:ax.bxp([{"med":_numeric(q["1/2"]),"q1":_numeric(q["1/4"]),"q3":_numeric(q["3/4"]),"whislo":_numeric(c["minimum"]),"whishi":_numeric(c["maximum"]),"fliers":[],"label":label}],showfliers=False)
            ax.set_ylabel(label)
        elif kind=="category":
            f=c["frequencies"]; ax.bar(range(len(f)),[v["count"] for v in f],color="#347e99");ax.set_xticks(range(len(f)),[str(v["value"]) for v in f],rotation=45,ha="right");ax.set_ylabel("Count")
        elif kind=="missingness":
            cols=c["columns"];x=range(len(cols));obs=[v["observed"] for v in cols]
            ax.bar(x,obs,label="Observed",color="#347e99");ax.bar(x,[v["missing"] for v in cols],bottom=obs,label="Missing",color="#e3a34b");ax.set_xticks(x,[v["field"] for v in cols],rotation=45,ha="right");ax.legend()
            matrix=c.get("matrix",{})
            if matrix.get("missing"):
                from matplotlib.colors import ListedColormap
                ax.set_position([.1,.62,.85,.25])
                mx=fig.add_axes([.1,.12,.85,.38])
                mx.imshow(matrix["missing"],aspect="auto",interpolation="nearest",cmap=ListedColormap(["#347e99","#e3a34b"]),vmin=0,vmax=1)
                mx.set_xticks(range(len(cols)),matrix["fields"],rotation=45,ha="right",fontsize=7)
                mx.set_ylabel("Matrix row (sampled)" if c["sampled"] else "Row ordinal")
        elif kind=="correlation":
            import numpy as np
            names=c["fields"]
            if names:
                n=len(names); mat=np.full((n,n),np.nan);counts={}
                for p in c["pairs"]:
                    i,j=names.index(p["x"]),names.index(p["y"])
                    if p["value"] is not None:mat[i,j]=mat[j,i]=p["value"]
                    counts[i,j]=counts[j,i]=p["n"]
                im=ax.imshow(np.ma.masked_invalid(mat),vmin=-1,vmax=1,cmap="coolwarm")
                ax.set_xticks(range(n),names,rotation=45,ha="right");ax.set_yticks(range(n),names)
                for i in range(n):
                    for j in range(n):ax.text(j,i,"—" if np.isnan(mat[i,j]) else f"{mat[i,j]:.2f}\n(n={counts[i,j]})",ha="center",va="center",fontsize=8)
                fig.colorbar(im,ax=ax,label="Pearson r")
        else:
            pts=c["points"];ys=[_numeric(p["y"]) for p in pts]
            if kind=="scatter":ax.scatter([_numeric(p["x"]) for p in pts],ys,s=18,color="#347e99",alpha=.7)
            else:
                xs=[datetime.fromisoformat(p["x"]["iso"]) if "T" in p["x"]["iso"] else date.fromisoformat(p["x"]["iso"]) for p in pts]
                ax.plot(xs,ys,marker="o",markersize=3,color="#347e99");fig.autofmt_xdate()
            ax.set_xlabel(c["other"]+(" ["+c["other_unit"]+"]" if c.get("other_unit") else ""));ax.set_ylabel(label)
        ax.set_title(kind.title()+" · "+str(c["rows"])+" source rows"+(" · sampled" if c.get("sampled") else ""))
        if kind!="correlation":ax.grid(axis="y",alpha=.2)
        out=BytesIO();fig.savefig(out,format=format,metadata={"Date":None} if format=="svg" else {"Software":"AetherData"})
        return out.getvalue()
