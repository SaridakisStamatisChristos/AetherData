"""Leakage-explicit preprocessing. No fitted estimator or implicit imputation."""
from dataclasses import replace
from fractions import Fraction
from decimal import Decimal
from hashlib import sha256
from datetime import datetime,date
import math
from .contracts import Dataset, DatasetSchema, Field, DataError, canonical, encode_value
from .expressions import NUMERIC
from .units import to_storage, additive_unit
from .temporal import instant

PREP={
 "interpolate":{"version":1,"parameters":{"field":"numeric field","axis":"numeric or temporal","groups":"entity fields","max_gap":"positive coordinate span"},"order":"preserved","units":"preserved"},
 "lag":{"version":1,"parameters":{"field":"field","axis":"ordered axis","groups":"entity fields","name":"output","periods":"positive integer"},"order":"preserved","units":"preserved"},
 "difference":{"version":1,"parameters":{"field":"numeric field","axis":"ordered axis","groups":"entity fields","name":"output","periods":"positive integer"},"order":"preserved","units":"difference"},
 "rolling":{"version":1,"parameters":{"field":"numeric field","axis":"ordered axis","groups":"entity fields","name":"output","window":"positive integer","min_periods":"positive integer","alignment":"trailing/centered","nulls":"skip/propagate","dtype":"declared numeric storage"},"order":"preserved","units":"preserved"},
 "split":{"version":1,"parameters":{"name":"membership","method":"hash/time","seed":"string","test_fraction":"decimal string","axis":"time field","cutoff":"ISO boundary"},"order":"preserved","units":"none"},
 "standardize":{"version":1,"parameters":{"field":"numeric field","name":"output","fit":"training standardization artifact"},"order":"preserved","units":"ratio"},
}
def _check(p,req,opt=()):
    if type(p) is not dict or not set(req)<=set(p) or set(p)-set(req)-set(opt): raise DataError("Invalid preprocessing parameters")

def _coord(v):
    if type(v) in {int,float,Decimal}: return Fraction(v)
    return Fraction(instant(v))

def _groups(d,p):
    groups={}
    for i,r in enumerate(d.rows()):
        if any(r[n] is None for n in p["groups"]):raise DataError("Null preprocessing entity key")
        key=tuple(encode_value(r[n],d.schema[n]) for n in p["groups"])
        if r[p["axis"]] is None: raise DataError("Null preprocessing coordinate")
        x=_coord(r[p["axis"]])
        seq=groups.setdefault(key,[])
        if seq and x<=seq[-1][1]: raise DataError("Strictly increasing coordinates required within each entity")
        seq.append((i,x,r))
    return groups

def _positive(v):
    if type(v) is not int or not 1<=v<=1000000: raise DataError("Positive bounded integer required")
    return v

def prep_shape(s,op,p):
    if op=="split":
        method=p.get("method")
        if method=="hash":
            _check(p,{"name","method","seed","test_fraction"})
            if type(p["seed"]) is not str or len(p["seed"])>1024 or type(p["test_fraction"]) is not str or not 0<Fraction(p["test_fraction"])<1: raise DataError("Invalid split policy")
        elif method=="time":
            _check(p,{"name","method","axis","cutoff"})
            f=s[p["axis"]]
            if f.dtype not in {"date32","timestamp_us"}: raise DataError("Temporal cutoff required")
            _cutoff(f,p["cutoff"])
        else: raise DataError("Explicit split method required")
        return replace(s,fields=s.fields+(Field(p["name"],"utf8",False,categories=("train","test"),role="label"),))
    if op=="standardize":
        _check(p,{"field","name","fit"})
        f=s[p["field"]]; _validate_fit(f,p["fit"])
        return replace(s,fields=s.fields+(Field(p["name"],"float64",unit="1",role="derived"),))
    common={"field","axis","groups"}
    extra={"rounding"}
    if op=="interpolate": _check(p,common|{"max_gap"},extra)
    elif op in {"lag","difference"}: _check(p,common|{"name","periods"},extra); _positive(p["periods"])
    else:
        _check(p,common|{"name","window","min_periods","alignment","nulls","dtype"},extra|{"precision","scale"})
        if _positive(p["min_periods"])>_positive(p["window"]) or p["alignment"] not in {"trailing","centered"} or p["nulls"] not in {"skip","propagate"}: raise DataError("Invalid window policy")
    f=s[p["field"]]; axis=s[p["axis"]]
    if axis.dtype not in NUMERIC|{"date32","timestamp_us"} or axis.dtype=="timestamp_us" and not axis.timezone: raise DataError("Unsupported coordinate type")
    if type(p["groups"]) is not list or len(set(p["groups"]))!=len(p["groups"]): raise DataError("Invalid groups")
    for g in p["groups"]: s[g]
    if f.name in p["groups"] or axis.name in p["groups"] or f.name==axis.name:raise DataError("Separate value, axis and entity fields required")
    if p.get("rounding") not in {None,"half_even"}:raise DataError("Unsupported rounding policy")
    if op!="lag" and f.dtype not in NUMERIC: raise DataError("Numeric value required")
    if op=="interpolate":
        if type(p["max_gap"]) not in {str,int} or Fraction(p["max_gap"])<=0: raise DataError("Positive max gap required")
        return s
    if op=="rolling":
        out=Field(p["name"],p["dtype"],precision=p.get("precision"),scale=p.get("scale"),unit=f.unit,role="derived")
        if out.dtype not in NUMERIC: raise DataError("Numeric rolling storage required")
    else:
        out=replace(f,name=p["name"],id=None,nullable=True,role="derived",unit=additive_unit(f.unit,f.unit,"sub") if op=="difference" else f.unit)
    return replace(s,fields=s.fields+(out,))

def _cutoff(f,v):
    if f.dtype=="date32": return date.fromisoformat(v)
    d=datetime.fromisoformat(v)
    if d.tzinfo is None or f.timezone is None: raise DataError("Timezone-aware cutoff required")
    return d

def fit_standardization(d,field,*,membership,ddof):
    f=d.schema[field]
    if f.dtype not in NUMERIC or ddof not in {0,1} or type(ddof) is not int: raise DataError("Invalid training fit")
    if set(d.schema[membership].categories or ())!={"train","test"}: raise DataError("Explicit split membership required")
    train=[r[field] for r in d.rows() if r[membership]=="train" and r[field] is not None]
    if len(train)<=ddof: raise DataError("Insufficient training values")
    xs=[Fraction(v) for v in train]; m=sum(xs)/len(xs)
    v=sum((x-m)**2 for x in xs)/(len(xs)-ddof)
    if not v: raise DataError("Zero training variance")
    fit={"version":1,"field_id":f.id,"dtype":f.dtype,"unit":f.unit,"mean":str(m),"variance":str(v),"ddof":ddof,"training_count":len(xs),"training_digest":sha256(canonical([str(x) for x in xs])).hexdigest()}
    return {**fit,"digest":sha256(canonical(fit)).hexdigest()}

def _validate_fit(f,a):
    if type(a) is not dict or set(a)!={"version","field_id","dtype","unit","mean","variance","ddof","training_count","training_digest","digest"} or a["version"]!=1 or a["field_id"]!=f.id or a["dtype"]!=f.dtype or a["unit"]!=f.unit: raise DataError("Incompatible fit artifact")
    if sha256(canonical({k:v for k,v in a.items() if k!="digest"})).hexdigest()!=a["digest"] or Fraction(a["variance"])<=0: raise DataError("Invalid fit artifact")

def prep_apply(d,s,op,p,*,cancel=None):
    if op=="rolling" and d.row_count*p["window"]>20_000_000: raise DataError("Rolling work budget exceeded")
    rows=list(d.rows()); details={"operation":op}
    def check(i):
        if cancel and i%4096==0 and cancel(): raise InterruptedError("Cancelled")
    if op=="split":
        n=0
        for i,r in enumerate(rows):
            check(i)
            if p["method"]=="hash":
                h=int(sha256(canonical([p["seed"],d.row_ids[i]])).hexdigest(),16)
                test=Fraction(h,2**256)<Fraction(p["test_fraction"])
            else: test=instant(r[p["axis"]])>=instant(_cutoff(d.schema[p["axis"]],p["cutoff"]))
            r[p["name"]]="test" if test else "train"; n+=test
        if n==0 or n==len(rows): raise DataError("Empty train or test partition")
        details.update(train=len(rows)-n,test=n)
    elif op=="standardize":
        a=p["fit"]; mean=Fraction(a["mean"]); variance=Fraction(a["variance"])
        from decimal import localcontext
        with localcontext() as ctx:
            ctx.prec=80
            sd=(Decimal(variance.numerator)/Decimal(variance.denominator)).sqrt()
        if not sd.is_finite() or sd==0: raise DataError("Unrepresentable training standard deviation")
        for i,r in enumerate(rows):
            check(i); v=r[p["field"]]
            if v is None:r[p["name"]]=None
            else:
                delta=Fraction(v)-mean
                with localcontext() as ctx:
                    ctx.prec=80
                    value=float((Decimal(delta.numerator)/Decimal(delta.denominator))/sd)
                if not math.isfinite(value) or value==0 and delta!=0:raise DataError("Standardization overflow or underflow")
                r[p["name"]]=value
        details["fit_digest"]=a["digest"]
    else:
        groups=_groups(d,p); field=p["field"]; count=0
        for seq in groups.values():
            if op=="interpolate":
                known=[j for j,(_,_,r) in enumerate(seq) if r[field] is not None]
                for a,b in zip(known,known[1:]):
                    xa,xb=seq[a][1],seq[b][1]
                    if xb-xa>Fraction(p["max_gap"]): continue
                    ya,yb=Fraction(seq[a][2][field]),Fraction(seq[b][2][field])
                    for j in range(a+1,b):
                        i,x,_=seq[j]; check(i)
                        rows[i][field]=to_storage(ya+(yb-ya)*(x-xa)/(xb-xa),s[field],rounding=p.get("rounding"));count+=1
            else:
                for j,(i,x,r) in enumerate(seq):
                    check(i); v=None
                    if op in {"lag","difference"}:
                        k=j-p["periods"]
                        if k>=0:
                            old=seq[k][2][field]; current=r[field]
                            if op=="lag": v=old
                            elif old is not None and current is not None: v=to_storage(Fraction(current)-Fraction(old),s[p["name"]],rounding=p.get("rounding"))
                    else:
                        w=p["window"]; start=j-w+1 if p["alignment"]=="trailing" else j-(w-1)//2
                        vals=[q[2][field] for q in seq[max(0,start):min(len(seq),start+w)]]
                        observed=[Fraction(x) for x in vals if x is not None]
                        if len(observed)>=p["min_periods"] and (p["nulls"]=="skip" or len(observed)==len(vals)):
                            v=to_storage(sum(observed)/len(observed),s[p["name"]],rounding=p.get("rounding"))
                    rows[i][p["name"]]=v
        details["imputed_count"]=count
        if op=="interpolate":
            from .cleaning import _mask
            indices=[i for i,r in enumerate(d.rows()) if r[field] is None and rows[i][field] is not None]
            details["imputed_mask"]=_mask(indices,d.row_count)
            details["mask_parent_digest"]=d.digest
        if op=="rolling": details["causal"]=p["alignment"]=="trailing"
    return Dataset(s,rows,source=d.source,row_ids=d.row_ids),details
