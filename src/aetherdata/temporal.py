"""Explicit time-grid semantics and bounded stable resampling."""
from dataclasses import replace
from datetime import datetime, date, timedelta, timezone
from zoneinfo import ZoneInfo
from hashlib import sha256
from .contracts import Dataset, DatasetSchema, Field, DataError, canonical, encode_value, MAX_ROWS
from .reshape import _agg_field, _aggregate

TEMPORAL={"resample":{"version":1,"parameters":{"time":"declared timestamp/date","groups":"entity fields","interval":"fixed_us/day/month","step":"positive integer","anchor":"ISO time/date","aggregates":"explicit aggregates","closed":"left/right","label":"left/right","missing":"retain/drop"},"order":"first entity then ascending bin","units":"preserve"}}
EPOCH=datetime(1970,1,1,tzinfo=timezone.utc)

def instant(v):
    if type(v) is datetime:
        if v.tzinfo is None: raise DataError("UTC instant requires timezone")
        d=v.astimezone(timezone.utc)-EPOCH
        return (d.days*86400+d.seconds)*1000000+d.microseconds
    if type(v) is date: return v.toordinal()
    raise DataError("Expected date or timestamp")

def _validate(s,p):
    required={"time","groups","interval","step","anchor","aggregates","closed","label","missing"}
    if type(p) is not dict or set(p)!=required: raise DataError("Explicit resampling parameters required")
    t=s[p["time"]]
    groups=p["groups"]
    if s.time_axis!=t.name or type(groups) is not list or len(set(groups))!=len(groups) or t.name in groups:
        raise DataError("Declared time axis and distinct entity groups required")
    for g in groups: s[g]
    if type(p["step"]) is not int or not 1<=p["step"]<=10**15 or p["closed"] not in {"left","right"} or p["label"] not in {"left","right"} or p["missing"] not in {"retain","drop"}:
        raise DataError("Invalid grid policies")
    kind=p["interval"]
    try:
        if kind=="fixed_us" and t.dtype=="timestamp_us" and t.timezone:
            anchor=datetime.fromisoformat(p["anchor"])
            if anchor.utcoffset()!=timedelta(0): raise DataError("Explicit UTC anchor required")
        elif kind in {"day","month"} and t.dtype=="date32":
            anchor=date.fromisoformat(p["anchor"])
            if kind=="month" and anchor.day!=1: raise DataError("Month anchor must start on first day")
        else: raise DataError("Unsupported time-grid basis")
    except (ValueError,TypeError) as e: raise DataError("Invalid anchor") from e
    if type(p["aggregates"]) is not list or not p["aggregates"]: raise DataError("Explicit aggregates required")
    return t,anchor

def _grid(t,anchor,p):
    kind=p["interval"]; step=p["step"]
    if kind=="month":
        def idx(v): return ((v.year-anchor.year)*12+v.month-anchor.month-(1 if p["closed"]=="right" and v.day==1 else 0))//step
        def label(i):
            m=anchor.year*12+anchor.month-1+(i+(p["label"]=="right"))*step
            y,k=divmod(m,12)
            return date(y,k+1,1)
    else:
        a=instant(anchor)
        def idx(v):
            d=instant(v)-a
            return (d-(p["closed"]=="right"))//step
        def label(i):
            n=(i+(p["label"]=="right"))*step+a
            return (EPOCH+timedelta(microseconds=n)).astimezone(ZoneInfo(t.timezone)) if kind=="fixed_us" else date.fromordinal(n)
    return idx,label

def temporal_shape(s,op,p):
    t,_=_validate(s,p)
    fs=[s[g] for g in p["groups"]]+[replace(t,nullable=False)]
    for a in p["aggregates"]:
        if a.get("op")=="last":
            if set(a)!={"op","name","field"}: raise DataError("Invalid last aggregate")
            fs.append(replace(s[a["field"]],name=a["name"],id=None,nullable=True,role="derived"))
        else: fs.append(_agg_field(s,a))
    return DatasetSchema(fs,time_axis=t.name,license=s.license)

def temporal_apply(d,s,op,p,*,cancel=None):
    t,anchor=_validate(d.schema,p); idx,label=_grid(t,anchor,p)
    groups={}
    gap_examples=[]; gap_count=0; max_elapsed=0
    for i,r in enumerate(d.rows()):
        if cancel and i%4096==0 and cancel(): raise InterruptedError("Cancelled")
        if any(r[g] is None for g in p["groups"]):raise DataError("Null temporal entity key")
        key=tuple(encode_value(r[g],d.schema[g]) for g in p["groups"])
        if r[t.name] is None: raise DataError("Null time axis")
        state=groups.setdefault(key,{"last":None,"entity":{g:r[g] for g in p["groups"]},"bins":{}})
        v=instant(r[t.name])
        if state["last"] is not None and v<=state["last"]: raise DataError("Time axis must be strictly increasing within each entity")
        if state["last"] is not None:
            elapsed=v-state["last"];max_elapsed=max(max_elapsed,elapsed)
            previous_bin=state["last_bin"]; current_bin=idx(r[t.name])
            if current_bin>previous_bin+1:
                gap_count+=1
                if len(gap_examples)<20: gap_examples.append({"previous_row_id":state["last_id"],"row_id":d.row_ids[i],"elapsed":elapsed,"empty_bins":current_bin-previous_bin-1})
        state["last"]=v; state["last_bin"]=idx(r[t.name]);state["last_id"]=d.row_ids[i]
        state["bins"].setdefault(idx(r[t.name]),[]).append(r)
    count=sum((max(g["bins"])-min(g["bins"])+1 if p["missing"]=="retain" else len(g["bins"])) for g in groups.values())
    if count>MAX_ROWS: raise DataError("Grid expansion exceeds row budget")
    out=[]; ids=[]; opid=sha256(canonical([d.digest,op,p])).hexdigest()
    for key,g in groups.items():
        bins=g["bins"]
        for k in (range(min(bins),max(bins)+1) if p["missing"]=="retain" else sorted(bins)):
            if cancel and len(out)%4096==0 and cancel(): raise InterruptedError("Cancelled")
            try: row={**g["entity"],t.name:label(k)}
            except (OverflowError,ValueError) as e: raise DataError("Grid label outside supported date range") from e
            rs=bins.get(k,[])
            for a,f in zip(p["aggregates"],s.fields[len(p["groups"])+1:]):
                old=d.schema[a["field"]] if "field" in a else None
                values=[r[old.name] for r in rs] if old else []
                row[f.name]=(values[-1] if values else None) if a["op"]=="last" else _aggregate(values,old,f,a,len(rs))
            out.append(row)
            ids.append(sha256(canonical([opid,[x.hex() for x in key],k])).hexdigest())
    return Dataset(s,out,source=d.source,row_ids=ids),{"grid":p,"input_digest":d.digest,"generated_rows":count,"gap_diagnostics":{"elapsed_unit":"microseconds" if t.dtype=="timestamp_us" else "days","max_elapsed":max_elapsed,"gap_count":gap_count,"examples":gap_examples,"empty_bins":sum(max(g["bins"])-min(g["bins"])+1-len(g["bins"]) for g in groups.values())}}
