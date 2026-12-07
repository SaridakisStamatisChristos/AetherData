"""Explicit immutable data quality checks, never automatic repairs."""
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal
from fractions import Fraction
import re,json
from .contracts import Dataset, DataError, encode_value, validate_value, canonical
from .expressions import compile_expr, NUMERIC
from .profile import _numbers, _q

MAX_RULES=64
MAX_EXAMPLES=20
MAX_RULE_CELLS=10_000_000
SAFE_PATTERNS={
    "ascii_digits":re.compile(r"[0-9]+\Z"),
    "ascii_identifier":re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z"),
    "ascii_alnum":re.compile(r"[A-Za-z0-9]+\Z"),
    "nonempty":re.compile(r"[\s\S]+\Z"),
}

def _fields(schema,names):
    if type(names) is not list or not names or len(set(names))!=len(names):
        raise DataError("Explicit unique field list required")
    return [schema[n] for n in names]

def _typed(v,f):
    if v is not None:
        if f.dtype=="decimal128":
            if type(v) is not str: raise DataError("Decimal rule bounds must be strings")
            v=Decimal(v)
        elif f.dtype=="date32":
            if type(v) is not str: raise DataError("Date bounds must be ISO strings")
            v=date.fromisoformat(v)
        elif f.dtype=="timestamp_us":
            if type(v) is not str: raise DataError("Timestamp bounds must be ISO strings")
            v=datetime.fromisoformat(v)
            if f.timezone:
                if v.tzinfo is None: raise DataError("Explicit timezone offset required")
                from zoneinfo import ZoneInfo
                v=v.astimezone(ZoneInfo(f.timezone))
    validate_value(v,f)
    return v

def _key(row,fields):
    return tuple(encode_value(row[f.name],f) for f in fields)

def _missing(row,fields):
    return any(row[f.name] is None for f in fields)

def _compatible(a,b):
    return (a.dtype,a.precision,a.scale,a.unit,a.timezone,a.categories,a.ordered)==(b.dtype,b.precision,b.scale,b.unit,b.timezone,b.categories,b.ordered)

def validate_quality(dataset,rules,*,references=None):
    if not isinstance(dataset,Dataset) or type(rules) is not list or len(rules)>MAX_RULES or len(canonical(rules))>4*1024**2:
        raise DataError("Invalid quality request")
    if dataset.row_count*max(1,len(rules))*max(1,len(dataset.schema.fields))>MAX_RULE_CELLS:
        raise DataError("Quality work budget exceeded")
    references={} if references is None else references
    rows=list(dataset.rows())
    schema=dataset.schema
    reports=[]; rule_ids=set()
    for i,rule in enumerate(rules):
        if type(rule) is not dict: raise DataError("Rule must be object")
        rid=rule.get("id",str(i)); op=rule.get("op")
        severity=rule.get("severity","blocking"); unknown=rule.get("unknown","report")
        if type(rid) is not str or not rid or len(rid)>128 or rid in rule_ids or type(rule.get("version",1)) is not int or rule.get("version",1)!=1:
            raise DataError("Invalid rule ID/version")
        rule_ids.add(rid)
        if severity not in {"blocking","advisory"} or unknown not in {"report","fail","pass"}: raise DataError("Invalid rule policy")
        common={"id","op","severity","unknown","version"}
        allowed={
            "nonnull":{"fields"},"unique":{"fields","null_policy"},"key":{"fields"},
            "range":{"field","min","max","include_min","include_max"},
            "category":{"field","values"},"pattern":{"field","pattern"},
            "monotonic":{"field","groups","strict","direction"},
            "regular":{"field","groups","step"},
            "referential":{"fields","reference","reference_fields","null_policy"},
            "expression":{"predicate"},"outlier":{"field","method","factor"}
        }
        if op not in allowed or set(rule)-common-allowed[op]: raise DataError("Unsupported rule or parameter")
        states=[True]*len(rows)
        if op=="nonnull":
            fs=_fields(schema,rule["fields"])
            states=[not _missing(r,fs) for r in rows]
        elif op in {"unique","key"}:
            fs=_fields(schema,rule["fields"])
            policy="forbid" if op=="key" else rule.get("null_policy","distinct")
            if policy not in {"distinct","equal","ignore","forbid"}: raise DataError("Invalid null key policy")
            groups=defaultdict(list)
            for j,row in enumerate(rows):
                if _missing(row,fs):
                    if policy=="forbid": states[j]=False; continue
                    if policy=="ignore": states[j]=None; continue
                    if policy=="distinct": continue
                groups[_key(row,fs)].append(j)
            for indices in groups.values():
                if len(indices)>1:
                    for j in indices: states[j]=False
        elif op=="range":
            f=schema[rule["field"]]
            if f.dtype not in NUMERIC|{"date32","timestamp_us"}: raise DataError("Range requires ordered values")
            lo=_typed(rule.get("min"),f) if rule.get("min") is not None else None
            hi=_typed(rule.get("max"),f) if rule.get("max") is not None else None
            if f.dtype=="timestamp_us" and f.timezone:
                from datetime import timezone
                lo=lo.astimezone(timezone.utc) if lo is not None else None
                hi=hi.astimezone(timezone.utc) if hi is not None else None
            if lo is None and hi is None or lo is not None and hi is not None and lo>hi: raise DataError("Invalid range")
            il=rule.get("include_min",True); ih=rule.get("include_max",True)
            if type(il) is not bool or type(ih) is not bool: raise DataError("Invalid boundary flags")
            def bound(v):
                if v is None:return None
                if f.dtype=="timestamp_us" and f.timezone:v=v.astimezone(timezone.utc)
                return (lo is None or v>lo or il and v==lo) and (hi is None or v<hi or ih and v==hi)
            states=[bound(r[f.name]) for r in rows]
        elif op=="category":
            f=schema[rule["field"]]; values=rule["values"]
            if f.dtype!="utf8" or type(values) is not list or len(values)>100_000 or any(type(v) is not str for v in values): raise DataError("Invalid categories")
            allowed_values=set(values)
            states=[None if (v:=r[f.name]) is None else v in allowed_values for r in rows]
        elif op=="pattern":
            f=schema[rule["field"]]; p=SAFE_PATTERNS.get(rule["pattern"])
            if f.dtype!="utf8" or p is None: raise DataError("Pattern not in bounded safe registry")
            states=[None if (v:=r[f.name]) is None else p.fullmatch(v) is not None for r in rows]
        elif op in {"monotonic","regular"}:
            f=schema[rule["field"]]
            if f.dtype not in NUMERIC|{"date32","timestamp_us"}: raise DataError("Unsupported order field")
            gs=_fields(schema,rule["groups"]) if rule.get("groups") else []
            strict=rule.get("strict",True); direction=rule.get("direction","increasing")
            if type(strict) is not bool or direction not in {"increasing","decreasing"}: raise DataError("Invalid order policy")
            step=rule.get("step")
            if op=="regular" and (type(step) is not int or step<=0 or f.dtype not in {"int64","uint64","date32","timestamp_us"}): raise DataError("Regular step must be positive exact integer (days or microseconds for time)")
            previous={}
            for j,row in enumerate(rows):
                v=row[f.name]
                if v is None or _missing(row,gs): states[j]=None; continue
                k=_key(row,gs)
                if f.dtype=="timestamp_us" and f.timezone:
                    from datetime import timezone
                    v=v.astimezone(timezone.utc)
                if k in previous:
                    p=previous[k]
                    if op=="regular":
                        d=v-p
                        if f.dtype=="date32": d=d.days
                        elif f.dtype=="timestamp_us": d=(d.days*86400+d.seconds)*1_000_000+d.microseconds
                        states[j]=d==step
                    else: states[j]=(v>p if strict else v>=p) if direction=="increasing" else (v<p if strict else v<=p)
                previous[k]=v
        elif op=="referential":
            ref=references.get(rule["reference"])
            if not isinstance(ref,Dataset): raise DataError("Explicit reference dataset required")
            fs=_fields(schema,rule["fields"]); rs=_fields(ref.schema,rule["reference_fields"])
            if len(fs)!=len(rs) or any(not _compatible(a,b) for a,b in zip(fs,rs)): raise DataError("Reference key types/units differ")
            if ref.row_count*len(rs)>MAX_RULE_CELLS: raise DataError("Reference budget")
            keys={_key(r,rs) for r in ref.rows() if not _missing(r,rs)}
            policy=rule.get("null_policy","unknown")
            if policy not in {"unknown","fail"}: raise DataError("Invalid reference null policy")
            states=[(None if policy=="unknown" else False) if _missing(r,fs) else _key(r,fs) in keys for r in rows]
        elif op=="expression":
            f,fn=compile_expr(schema,rule["predicate"])
            if f.dtype!="bool": raise DataError("Quality expression must be Boolean")
            states=[fn(r) for r in rows]
        else:
            f=schema[rule["field"]]
            if severity!="advisory" or f.dtype not in NUMERIC: raise DataError("Outliers are advisory numeric diagnostics")
            method=rule.get("method","iqr"); factor=rule.get("factor","1.5")
            if type(factor) is not str or len(factor)>32: raise DataError("Factor must be explicit decimal string")
            factor=Fraction(Decimal(factor))
            if factor<0 or method not in {"iqr","mad"}: raise DataError("Invalid outlier policy")
            obs=[r[f.name] for r in rows if r[f.name] is not None]
            nums,den=_numbers(obs,f)
            ordered=sorted(nums)
            if not ordered: states=[None]*len(rows)
            else:
                med=_q(ordered,Fraction(1,2))
                if method=="iqr":
                    q1=_q(ordered,Fraction(1,4)); q3=_q(ordered,Fraction(3,4)); spread=q3-q1
                    lo,hi=q1-factor*spread,q3+factor*spread
                else:
                    spread=_q(sorted(abs(x-med) for x in ordered),Fraction(1,2))
                    lo,hi=med-factor*spread,med+factor*spread
                it=iter(nums)
                states=[None if r[f.name] is None or spread==0 else lo<=next(it)<=hi for r in rows]
        failed=[j for j,s in enumerate(states) if s is False or s is None and unknown=="fail"]
        unknown_n=sum(s is None for s in states)
        reports.append({"id":rid,"op":op,"version":1,"severity":severity,"unknown_policy":unknown,
                        "definition":json.loads(canonical(rule)),"rows":len(rows),"failed":len(failed),"unknown":unknown_n,
                        "example_row_ids":[dataset.row_ids[j] for j in failed[:MAX_EXAMPLES]],
                        "passed":len(rows)-len(failed)-(unknown_n if unknown=="report" else 0)})
    return {"version":1,"dataset_digest":dataset.digest,"rules":reports,
            "accepted":not any(r["severity"]=="blocking" and r["failed"] for r in reports)}
