"""Schema-first deterministic row transformations."""
from dataclasses import replace
from decimal import Decimal
from fractions import Fraction
from datetime import timezone
import re
from .contracts import Dataset, DatasetSchema, Field, DataError, validate_value
from .expressions import NUMERIC
from .units import conversion, convert, to_storage, fraction_value

from .cleaning import CLEANING, cleaning_shape, cleaning_apply

from .reshape import RESHAPE, reshape_shape, reshape_apply

from .temporal import TEMPORAL, temporal_shape, temporal_apply

from .preprocess import PREP, prep_shape, prep_apply

TRANSFORMS={
    **PREP,
    **TEMPORAL,
    **CLEANING,
    **RESHAPE,
    "rename":{"version":1,"parameters":{"mapping":"old to new names"},"order":"stable","units":"preserve"},
    "cast":{"version":1,"parameters":{"field":"name","dtype":"target logical type","precision":"decimal precision","scale":"decimal scale","rounding":"optional half_even"},"order":"stable","units":"preserve"},
    "sort":{"version":1,"parameters":{"fields":"ordered list of {field,descending,nulls}"},"order":"stable ties","units":"preserve"},
    "convert_unit":{"version":1,"parameters":{"field":"name","to":"registry unit","rounding":"optional half_even"},"order":"stable","units":"explicit conversion"},
    "recode":{"version":1,"parameters":{"field":"name","mapping":"complete category mapping"},"order":"stable","units":"preserve"},
}

def _params(p,required,optional=()):
    if type(p) is not dict or not set(required)<=set(p) or set(p)-set(required)-set(optional): raise DataError("Invalid operation parameters")

def transform_shape(s,op,p):
    if op in PREP: return prep_shape(s,op,p)
    if op in TEMPORAL: return temporal_shape(s,op,p)
    if op in CLEANING: return cleaning_shape(s,op,p)
    if op in RESHAPE: return reshape_shape(s,op,p)
    if op=="rename":
        _params(p,{"mapping"})
        m=p["mapping"]
        if type(m) is not dict or not m or any(k not in s.names or type(v) is not str for k,v in m.items()): raise DataError("Invalid rename map")
        return replace(s,fields=tuple(replace(f,name=m.get(f.name,f.name)) for f in s.fields),keys=tuple(m.get(k,k) for k in s.keys),candidate_keys=tuple(tuple(m.get(k,k) for k in key) for key in s.candidate_keys),time_axis=m.get(s.time_axis,s.time_axis))
    if op=="sort":
        _params(p,{"fields"})
        keys=p["fields"]
        if type(keys) is not list or not keys or len(keys)>len(s.fields): raise DataError("Invalid sort keys")
        seen=set()
        for k in keys:
            _params(k,{"field"},{"descending","nulls"})
            f=s[k["field"]]
            if f.name in seen or type(k.get("descending",False)) is not bool or k.get("nulls","last") not in {"first","last"} or f.categories is not None and not f.ordered:
                raise DataError("Invalid sort key or unordered category")
            seen.add(f.name)
        return s
    if op=="cast":
        _params(p,{"field","dtype"},{"precision","scale","rounding"})
        old=s[p["field"]]
        target=p["dtype"]
        if old.categories is not None: raise DataError("Recode category or remove category metadata explicitly in a new schema")
        if old.dtype not in NUMERIC|{"utf8","bool"} or target not in NUMERIC|{"utf8","bool"}:
            raise DataError("Unsupported cast type pair")
        if p.get("rounding") not in {None,"half_even"} or p.get("rounding") is not None and target!="decimal128": raise DataError("Invalid rounding policy")
        if old.unit is not None and target not in NUMERIC: raise DataError("Cannot erase quantity type by cast")
        new=replace(old,dtype=target,precision=p.get("precision"),scale=p.get("scale"))
    elif op=="convert_unit":
        _params(p,{"field","to"},{"rounding"})
        old=s[p["field"]]
        if old.dtype not in NUMERIC or p.get("rounding") not in {None,"half_even"} or p.get("rounding") is not None and old.dtype!="decimal128": raise DataError("Invalid unit conversion")
        conversion(old.unit,p["to"])
        new=replace(old,unit=p["to"])
    elif op=="recode":
        _params(p,{"field","mapping"})
        old=s[p["field"]]; m=p["mapping"]
        if old.categories is None or type(m) is not dict or set(m)!=set(old.categories) or any(type(v) is not str for v in m.values()): raise DataError("Complete category recode required")
        new=replace(old,categories=tuple(dict.fromkeys(m[v] for v in old.categories)))
    else: raise DataError("Unknown transform")
    return replace(s,fields=tuple(new if f.id==old.id else f for f in s.fields))

def _cast(value,old,new,rounding):
    if value is None: return None
    t=new.dtype
    if old.dtype==t and old.precision==new.precision and old.scale==new.scale: return value
    if t=="utf8":
        v=("true" if value else "false") if type(value) is bool else str(value)
    elif t=="bool":
        if old.dtype!="utf8" or value not in {"true","false"}: raise DataError("Explicit Boolean cast accepts true/false strings only")
        v=value=="true"
    else:
        if old.dtype=="bool": raise DataError("Boolean is not numeric")
        if old.dtype=="utf8":
            if len(value)>128 or not re.fullmatch(r"[+-]?[0-9]+(?:\.[0-9]+)?",value): raise DataError("Invalid numeric text")
            x=Fraction(Decimal(value))
        else: x=fraction_value(value)
        v=to_storage(x,new,rounding=rounding)
        if t=="float64" and Fraction(v)!=x: raise DataError("Inexact numeric-to-float cast")
    validate_value(v,new); return v

def transform_apply(dataset,schema,op,p,*,cancel=None):
    if op in PREP: return prep_apply(dataset,schema,op,p,cancel=cancel)
    if op in TEMPORAL: return temporal_apply(dataset,schema,op,p,cancel=cancel)
    if op in CLEANING: return cleaning_apply(dataset,schema,op,p,cancel=cancel)
    if op in RESHAPE: return reshape_apply(dataset,schema,op,p,cancel=cancel)
    pairs=[]
    for i,(rid,row) in enumerate(zip(dataset.row_ids,dataset.rows())):
        if cancel is not None and i%4096==0 and cancel(): raise InterruptedError("Cancelled")
        pairs.append((rid,row))
    details={}
    if op=="sort":
        for k in reversed(p["fields"]):
            f=dataset.schema[k["field"]]
            nulls=[q for q in pairs if q[1][f.name] is None]
            vals=[q for q in pairs if q[1][f.name] is not None]
            def key(q):
                v=q[1][f.name]
                if f.dtype=="timestamp_us" and f.timezone: return v.astimezone(timezone.utc)
                if f.categories is not None: return f.categories.index(v)
                return v
            vals.sort(key=key,reverse=k.get("descending",False))
            pairs=nulls+vals if k.get("nulls","last")=="first" else vals+nulls
    else:
        for i,(rid,row) in enumerate(pairs):
            if cancel is not None and i%4096==0 and cancel(): raise InterruptedError("Cancelled")
            try:
                if op=="rename":
                    row={p["mapping"].get(k,k):v for k,v in row.items()}
                    pairs[i]=(rid,row)
                else:
                    name=p["field"]; old=dataset.schema[name]; new=schema[name]; v=row[name]
                    if op=="cast": row[name]=_cast(v,old,new,p.get("rounding"))
                    elif op=="convert_unit": row[name]=convert(v,old.unit,new.unit,new,rounding=p.get("rounding"))
                    elif op=="recode" and v is not None: row[name]=p["mapping"][v]
            except (DataError,ArithmeticError) as exc:
                raise DataError("Row "+rid+": "+str(exc)) from exc
    if cancel is not None and cancel(): raise InterruptedError("Cancelled")
    if op=="convert_unit": details["conversion"]={"from":dataset.schema[p["field"]].unit,"to":p["to"],"rounding":p.get("rounding"),"float_storage":"binary64 if declared"}
    return Dataset(schema,(r for _,r in pairs),source=dataset.source,row_ids=(rid for rid,_ in pairs)),details
