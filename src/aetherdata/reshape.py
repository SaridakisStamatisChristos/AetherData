"""Deterministic grouping and homogeneous wide/long reshaping."""
from collections import defaultdict
from dataclasses import replace
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
from datetime import timezone
from .contracts import Dataset, DatasetSchema, Field, DataError, canonical, encode_value, MAX_ROWS
from .expressions import NUMERIC
from .quality import _compatible
from .profile import _numbers, _q
from .units import to_storage, squared_unit

RESHAPE={
 "group_by":{"version":1,"parameters":{"keys":"field list","aggregates":"typed aggregation definitions","null_group":"separate/drop"},"order":"first encounter","units":"preserve or derived variance"},
 "melt":{"version":1,"parameters":{"id_fields":"field list","value_fields":"homogeneous fields","variable":"name","value":"name"},"order":"input ordinal, value field order","units":"homogeneous values"},
 "pivot":{"version":1,"parameters":{"index_fields":"field list","column":"UTF-8 label field","value":"value field","labels":"explicit ordered labels","duplicates":"reject/sum"},"order":"first index encounter, explicit column order","units":"preserve"},
}
AGGS={"count_rows","count_nonnull","sum","min","max","mean","sample_variance","median","quantile"}

def _params(p,req,opt=()):
    if type(p) is not dict or not set(req)<=set(p) or set(p)-set(req)-set(opt): raise DataError("Invalid reshape parameters")

def _fields(s,names,empty=False):
    if type(names) is not list or not names and not empty or len(set(names))!=len(names): raise DataError("Explicit unique field list required")
    return [s[n] for n in names]

def _variance_unit(u):
    return squared_unit(u)

def _agg_field(s,a):
    _params(a,{"op","name"},{"field","dtype","precision","scale","rounding","p","semantics"})
    op=a["op"]
    if op not in AGGS: raise DataError("Unsupported aggregate")
    if a.get("rounding") not in {None,"half_even"}: raise DataError("Invalid rounding")
    if op=="count_rows":
        if set(a)!={"op","name"}: raise DataError("Count rows has no value field")
        return Field(a["name"],"int64",False,unit="count",role="derived")
    old=s[a["field"]]
    if op=="count_nonnull":
        if set(a)!={"op","name","field"}: raise DataError("Count nonnull has no output conversion")
        return Field(a["name"],"int64",False,unit="count",role="derived")
    if old.dtype not in NUMERIC and op not in {"min","max"}: raise DataError("Numeric aggregate required")
    if op in {"min","max"}:
        if old.categories is not None and not old.ordered: raise DataError("Unordered category has no min/max")
        if set(a)!={"op","name","field"}: raise DataError("Min/max preserves input type")
        return replace(old,name=a["name"],id=None,nullable=True,role="derived")
    if op=="sum" and old.unit in {"K","degC"}: raise DataError("Absolute temperature sum forbidden")
    if op=="sum" and (type(a.get("semantics")) is not str or not a["semantics"]):
        raise DataError("Sum requires user-declared quantity semantics")
    if op=="quantile":
        if type(a.get("p")) is not str or len(a["p"])>32 or not 0<=Fraction(Decimal(a["p"]))<=1: raise DataError("Explicit quantile probability string required")
    elif "p" in a: raise DataError("Quantile probability only for quantile")
    if op in {"mean","sample_variance","median","quantile"} and "dtype" not in a:
        raise DataError("Explicit aggregate output type required")
    dtype=a.get("dtype",old.dtype)
    if dtype not in NUMERIC: raise DataError("Invalid numeric aggregate target")
    precision=a.get("precision",old.precision if dtype==old.dtype else None)
    scale=a.get("scale",old.scale if dtype==old.dtype else None)
    if a.get("rounding") is not None and dtype!="decimal128": raise DataError("Rounding only for decimal")
    return Field(a["name"],dtype,nullable=True,precision=precision,scale=scale,
                 unit=_variance_unit(old.unit) if op=="sample_variance" else old.unit,role="derived")

def reshape_shape(s,op,p):
    if op=="group_by":
        _params(p,{"keys","aggregates","null_group"})
        keys=_fields(s,p["keys"],empty=True)
        if p["null_group"] not in {"separate","drop"} or type(p["aggregates"]) is not list or not p["aggregates"] or len(p["aggregates"])>256:
            raise DataError("Invalid grouping policy")
        return DatasetSchema(keys+[_agg_field(s,a) for a in p["aggregates"]],time_axis=s.time_axis if s.time_axis in p["keys"] else None,license=s.license)
    if op=="melt":
        _params(p,{"id_fields","value_fields","variable","value"})
        ids=_fields(s,p["id_fields"],empty=True); vals=_fields(s,p["value_fields"])
        if set(p["id_fields"])&set(p["value_fields"]) or any(not _compatible(vals[0],x) for x in vals[1:]):
            raise DataError("Melt requires disjoint keys and homogeneous value fields")
        f=replace(vals[0],name=p["value"],id=None,nullable=any(v.nullable for v in vals))
        v=Field(p["variable"],"utf8",False,categories=tuple(p["value_fields"]),ordered=True,role="label")
        return DatasetSchema(ids+[v,f],time_axis=s.time_axis if s.time_axis in p["id_fields"] else None,license=s.license)
    if op=="pivot":
        _params(p,{"index_fields","column","value","labels"},{"duplicates","field_ids","semantics"})
        ids=_fields(s,p["index_fields"],empty=True)
        c=s[p["column"]]; v=s[p["value"]]
        labels=p["labels"]
        if c.dtype!="utf8" or c.name==v.name or c.name in p["index_fields"] or v.name in p["index_fields"] or type(labels) is not list or not labels or len(set(labels))!=len(labels) or any(type(x) is not str for x in labels):
            raise DataError("Invalid explicit pivot labels")
        if c.categories is not None and not set(labels)<=set(c.categories): raise DataError("Pivot label outside category domain")
        policy=p.get("duplicates","reject")
        if policy not in {"reject","sum"} or policy=="sum" and (v.dtype not in NUMERIC or v.unit in {"K","degC"} or not p.get("semantics")):
            raise DataError("Duplicate aggregation requires explicit numeric sum semantics")
        ids_map=p.get("field_ids",{})
        if type(ids_map) is not dict or set(ids_map)-set(labels): raise DataError("Invalid pivot field ID mapping")
        return DatasetSchema(ids+[replace(v,name=x,id=ids_map.get(x),nullable=True) for x in labels],time_axis=s.time_axis if s.time_axis in p["index_fields"] else None,license=s.license)
    raise DataError("Unsupported reshape")

def _aggregate(values,old,new,a,group_count):
    op=a["op"]
    if op=="count_rows": return group_count
    observed=[v for v in values if v is not None]
    n=len(observed)
    if op=="count_nonnull": return n
    if not n: return None
    if op in {"min","max"}:
        if old.dtype=="timestamp_us" and old.timezone:
            return (min if op=="min" else max)(observed,key=lambda v:v.astimezone(timezone.utc))
        if old.categories is not None: return (min if op=="min" else max)(observed,key=old.categories.index)
        return (min if op=="min" else max)(observed)
    ints,den=_numbers(observed,old)
    total=sum(ints)
    if op=="sum": value=Fraction(total,den)
    elif op=="mean": value=Fraction(total,n*den)
    elif op=="sample_variance":
        if n<2: return None
        value=Fraction(n*sum(x*x for x in ints)-total*total,n*(n-1)*den*den)
    else:
        p=Fraction(1,2) if op=="median" else Fraction(Decimal(a["p"]))
        value=_q(sorted(ints),p)/den
    return to_storage(value,new,rounding=a.get("rounding"))

def reshape_apply(dataset,schema,op,p,*,cancel=None):
    rows=list(dataset.rows())
    opid=sha256(b"aetherdata-reshape-v1\0"+canonical([dataset.digest,op,p])).hexdigest()
    out=[]; ids=[]; details={"operation_id":opid,"parent_digest":dataset.digest,"warnings":[]}
    def check(i):
        if cancel is not None and i%4096==0 and cancel(): raise InterruptedError("Cancelled")
    if op=="melt":
        if dataset.row_count*len(p["value_fields"])>MAX_ROWS: raise DataError("Melt output row budget")
        from .contracts import MAX_BYTES
        budget=0
        for i,row in enumerate(rows):
            check(i)
            common=sum(len(encode_value(row[k],dataset.schema[k])) for k in p["id_fields"])
            budget+=sum(common+32+5+len(name.encode())+len(encode_value(row[name],dataset.schema[name])) for name in p["value_fields"])
            if budget>MAX_BYTES:raise DataError("Melt logical byte budget before materialization")
        for i,row in enumerate(rows):
            check(i)
            for name in p["value_fields"]:
                out.append({**{k:row[k] for k in p["id_fields"]},p["variable"]:name,p["value"]:row[name]})
                ids.append(sha256(b"aetherdata-melt-row-v1\0"+canonical([opid,dataset.row_ids[i],dataset.schema[name].id])).hexdigest())
        details["value_field_ids"]={n:dataset.schema[n].id for n in p["value_fields"]}
    else:
        names=p["keys"] if op=="group_by" else p["index_fields"]
        keys=[dataset.schema[n] for n in names]; groups={}; omitted=0
        for i,row in enumerate(rows):
            check(i)
            if op=="group_by" and p["null_group"]=="drop" and any(row[k] is None for k in names):
                omitted+=1; continue
            key=tuple(encode_value(row[f.name],f) for f in keys)
            groups.setdefault(key,[]).append(i)
        if op=="group_by" and not names and not groups: groups[()]=[]
        if len(groups)*len(schema.fields)>5_000_000:raise DataError("Reshape output cell budget before materialization")
        for gi,(key,indices) in enumerate(groups.items()):
            check(gi)
            row={k:rows[indices[0]][k] for k in names}
            if op=="group_by":
                for a,new in zip(p["aggregates"],schema.fields[len(names):]):
                    old=dataset.schema[a["field"]] if "field" in a else None
                    values=[rows[i][old.name] for i in indices] if old else []
                    row[new.name]=_aggregate(values,old,new,a,len(indices))
                    if a["op"]=="sum" and (old.unit is None or old.role!="extensive"):
                        warning="Sum of unknown/intensive quantity: "+old.name+"; declared "+a["semantics"]
                        if warning not in details["warnings"]: details["warnings"].append(warning)
            else:
                cells=defaultdict(list)
                for i in indices:
                    c=rows[i][p["column"]]
                    if c is None or c not in p["labels"]: raise DataError("Missing or undeclared pivot label")
                    cells[c].append(rows[i][p["value"]])
                for name in p["labels"]:
                    values=cells.get(name,[])
                    if len(values)>1 and p.get("duplicates","reject")=="reject": raise DataError("Duplicate pivot cell")
                    if len(values)>1:
                        old=dataset.schema[p["value"]]
                        row[name]=_aggregate(values,old,schema[name],{"op":"sum"},len(values))
                    else: row[name]=values[0] if values else None
            out.append(row)
            ids.append(sha256(b"aetherdata-group-row-v1\0"+canonical([opid,[k.hex() for k in key]])).hexdigest())
        details["omitted_rows"]=omitted
        details["group_mapping"]="reconstructable from parent digest, ordered key encoding and exact operation parameters"
    return Dataset(schema,out,source=opid,row_ids=ids),details
