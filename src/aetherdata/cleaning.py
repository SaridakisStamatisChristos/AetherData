"""Explicit cleaning and independently fitted preprocessing artifacts."""
from collections import defaultdict
from dataclasses import asdict
from datetime import timezone
from fractions import Fraction
from hashlib import sha256
from .contracts import Dataset, DataError, canonical, encode_value
from .expressions import NUMERIC
from .profile import _numbers, _q
from .quality import _typed
from .units import to_storage

CLEANING={
    "drop_null":{"version":1,"parameters":{"fields":"explicit fields"},"order":"stable","units":"preserve"},
    "fill_constant":{"version":1,"parameters":{"field":"name","value":"typed value"},"order":"stable","units":"preserve"},
    "forward_fill":{"version":1,"parameters":{"field":"name","groups":"entity fields","order":"field","limit":"max consecutive fills"},"order":"stable","units":"preserve"},
    "fill_fitted":{"version":1,"parameters":{"field":"name","fit":"mean/median training artifact","rounding":"optional half_even"},"order":"stable","units":"preserve"},
    "deduplicate":{"version":1,"parameters":{"fields":"explicit key or all fields","keep":"first/last","null_policy":"distinct/equal/forbid"},"order":"stable","units":"preserve"},
}

def _params(p,req,opt=()):
    if type(p) is not dict or not set(req)<=set(p) or set(p)-set(req)-set(opt): raise DataError("Invalid cleaning parameters")

def _fields(s,names):
    if type(names) is not list or not names or len(set(names))!=len(names): raise DataError("Explicit unique fields required")
    return [s[n] for n in names]

def _fit_payload(f):
    return {"dtype":f.dtype,"precision":f.precision,"scale":f.scale,"unit":f.unit,"role":f.role}

def fit_imputation(dataset,field,method):
    if not isinstance(dataset,Dataset) or method not in {"mean","median"}: raise DataError("Invalid fit")
    f=dataset.schema[field]
    if f.dtype not in NUMERIC: raise DataError("Numeric fit required")
    values=[v for v in dataset.table[field].to_pylist() if v is not None]
    if not values: raise DataError("Cannot fit all-null/empty training data")
    nums,den=_numbers(values,f)
    x=Fraction(sum(nums),len(nums)*den) if method=="mean" else _q(sorted(nums),Fraction(1,2))/den
    payload={"version":1,"method":method,"training_digest":dataset.digest,"field":field,
             "type":_fit_payload(f),"observed":len(values),"missing":dataset.row_count-len(values),
             "numerator":str(x.numerator),"denominator":str(x.denominator)}
    return {**payload,"digest":sha256(b"aetherdata-fit-v1\0"+canonical(payload)).hexdigest()}

def _read_fit(fit,f):
    if type(fit) is not dict or set(fit)!={"version","method","training_digest","field","type","observed","missing","numerator","denominator","digest"}:
        raise DataError("Invalid fit artifact")
    payload={k:v for k,v in fit.items() if k!="digest"}
    if fit["version"]!=1 or fit["method"] not in {"mean","median"} or fit["type"]!=_fit_payload(f) or fit["field"]!=f.name or sha256(b"aetherdata-fit-v1\0"+canonical(payload)).hexdigest()!=fit["digest"]:
        raise DataError("Fit artifact mismatch")
    if type(fit["observed"]) is not int or fit["observed"]<=0 or type(fit["missing"]) is not int or fit["missing"]<0:
        raise DataError("Invalid fit counts")
    for k in ("numerator","denominator"):
        if type(fit[k]) is not str or len(fit[k])>1400: raise DataError("Invalid fit rational")
    return Fraction(int(fit["numerator"]),int(fit["denominator"]))

def cleaning_shape(s,op,p):
    if op=="drop_null":
        _params(p,{"fields"}); _fields(s,p["fields"])
    elif op=="deduplicate":
        _params(p,{"fields","keep","null_policy"}); _fields(s,p["fields"])
        if p["keep"] not in {"first","last"} or p["null_policy"] not in {"distinct","equal","forbid"}: raise DataError("Invalid duplicate policy")
    elif op=="fill_constant":
        _params(p,{"field","value"})
        f=s[p["field"]]
        if _typed(p["value"],f) is None: raise DataError("Fill constant must be nonnull")
    elif op=="fill_fitted":
        _params(p,{"field","fit"},{"rounding"})
        f=s[p["field"]]; x=_read_fit(p["fit"],f)
        if p.get("rounding") not in {None,"half_even"} or p.get("rounding") is not None and f.dtype!="decimal128": raise DataError("Invalid fill rounding")
        to_storage(x,f,rounding=p.get("rounding"))
    elif op=="forward_fill":
        _params(p,{"field","groups","order","limit"})
        f=s[p["field"]]; order=s[p["order"]]
        if f.name==order.name or order.dtype not in NUMERIC|{"date32","timestamp_us"} or type(p["limit"]) is not int or not 1<=p["limit"]<=1_000_000: raise DataError("Invalid forward fill order/limit")
        if type(p["groups"]) is not list: raise DataError("Explicit group list required")
        if p["groups"]: _fields(s,p["groups"])
        if f.name in p["groups"] or order.name in p["groups"]: raise DataError("Fill and order fields cannot be grouping keys")
    else: raise DataError("Unsupported cleaning operation")
    return s

def _mask(indices,n):
    b=bytearray((n+7)//8)
    for i in indices: b[i//8]|=1<<(i%8)
    return {"encoding":"little-bit-first-hex","length":n,"bits":b.hex()}

def cleaning_apply(dataset,schema,op,p,*,cancel=None):
    rows=list(dataset.rows()); n=len(rows)
    changed=[]; keep=[True]*n
    if op=="deduplicate":
        fs=_fields(schema,p["fields"]); seen={}
        for i,row in enumerate(rows):
            if cancel is not None and i%4096==0 and cancel(): raise InterruptedError("Cancelled")
            missing=any(row[f.name] is None for f in fs)
            if missing and p["null_policy"]=="forbid": raise DataError("Null duplicate key")
            if missing and p["null_policy"]=="distinct": continue
            key=tuple(encode_value(row[f.name],f) for f in fs)
            if key in seen:
                if p["keep"]=="first": keep[i]=False
                else: keep[seen[key]]=False; seen[key]=i
            else: seen[key]=i
    else:
        state={}
        if op in {"fill_constant","fill_fitted"}:
            f=schema[p["field"]]
            value=_typed(p["value"],f) if op=="fill_constant" else to_storage(_read_fit(p["fit"],f),f,rounding=p.get("rounding"))
        for i,row in enumerate(rows):
            if cancel is not None and i%4096==0 and cancel(): raise InterruptedError("Cancelled")
            if op=="drop_null":
                keep[i]=not any(row[k] is None for k in p["fields"])
            elif op in {"fill_constant","fill_fitted"}:
                if row[f.name] is None:
                    row[f.name]=value; changed.append(i)
            elif op=="forward_fill":
                f=schema[p["field"]]; of=schema[p["order"]]
                if row[of.name] is None or any(row[k] is None for k in p["groups"]): raise DataError("Null group or order key")
                key=tuple(encode_value(row[k],schema[k]) for k in p["groups"])
                order=row[of.name]
                if of.dtype=="timestamp_us" and of.timezone: order=order.astimezone(timezone.utc)
                prev,last,gap=state.get(key,(None,None,0))
                if prev is not None and order<=prev: raise DataError("Forward fill requires strictly increasing unique order per group")
                if row[f.name] is not None: last=row[f.name]; gap=0
                else:
                    gap+=1
                    if last is not None and gap<=p["limit"]:
                        row[f.name]=last; changed.append(i)
                state[key]=(order,last,gap)
    dropped=[i for i,k in enumerate(keep) if not k]
    output=Dataset(schema,(r for r,k in zip(rows,keep) if k),source=dataset.source,row_ids=(rid for rid,k in zip(dataset.row_ids,keep) if k))
    details={"changed":len(changed),"dropped":len(dropped),"imputed_mask":_mask(changed,n),"dropped_mask":_mask(dropped,n),"mask_parent_digest":dataset.digest}
    if op=="fill_fitted": details["fit"]=p["fit"]
    return output,details
