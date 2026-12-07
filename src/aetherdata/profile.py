"""Descriptive statistics with explicit counts and exact rational statistics."""
from bisect import bisect_right
from collections import Counter
from decimal import Decimal
from fractions import Fraction
import math
import numpy as np
from .contracts import Dataset, DataError, scaled_decimal
from .expressions import NUMERIC

MAX_PROFILE_CELLS = 5_000_000
MAX_CORRELATION_FIELDS = 12

def wire(value):
    """JSON-safe lossless scalar representation for reports."""
    if value is None or type(value) in {str,bool,float}: return value
    if type(value) is int: return {"int":str(value)}
    if type(value) is Decimal: return {"decimal":str(value)}
    if isinstance(value,bytes): return {"hex":value.hex()}
    return {"iso":value.isoformat()}

def _rat(x):
    return {"numerator":str(x.numerator),"denominator":str(x.denominator),"exact":True}

def _approx(x):
    if not math.isfinite(x): return {"value":None,"reason":"nonfinite_result","exact":False}
    return {"value":x,"exact":False,"method":"binary64"}

def _q(values,p):
    h=(len(values)-1)*p
    i=h.numerator//h.denominator
    return values[i]+(values[min(i+1,len(values)-1)]-values[i])*(h-i)

def _numbers(values,f):
    if f.dtype=="decimal128":
        denominator=10**f.scale
        return [scaled_decimal(v,f) for v in values],denominator
    if f.dtype in {"int64","uint64"}: return values,1
    # Finite binary64 values as exact rational numbers. Avoid floating cancellation
    # in exact sums by aligning all binary exponents once.
    pairs=[v.as_integer_ratio() for v in values]
    denominator=max((d for _,d in pairs),default=1)
    return [n*(denominator//d) for n,d in pairs],denominator

def _numeric_profile(values,f,bins):
    n=len(values)
    if n==0:
        return {"sum":None,"mean":None,"sample_variance":None,"population_variance":None,"sample_sd":None,
                "population_sd":None,"quantiles":None,"histogram":{"edges":[],"counts":[]}}
    integers,den=_numbers(values,f)
    total=sum(integers)
    square=sum(v*v for v in integers)
    variance_n=n*square-total*total
    pop=Fraction(variance_n,n*n*den*den)
    sample=Fraction(variance_n,n*(n-1)*den*den) if n>1 else None
    ordered=sorted(integers)
    quant={str(p):_rat(_q(ordered,p)/den) for p in (Fraction(1,4),Fraction(1,2),Fraction(3,4))}
    lo,hi=ordered[0],ordered[-1]
    if lo==hi:
        edges=[Fraction(lo,den),Fraction(hi,den)]
        counts=[n]
    else:
        edges=[Fraction(lo*bins+(hi-lo)*i,bins*den) for i in range(bins+1)]
        counts=[0]*bins
        # Compare integer numerators on common scale; no float binning.
        for v in integers:
            idx=min(bins-1,((v-lo)*bins)//(hi-lo))
            counts[idx]+=1
    def sd(x):
        if x is None: return None
        try:
            # Convert after square root scaling, avoid overflowing variance first.
            if x==0: return _approx(0.0)
            from decimal import localcontext
            with localcontext() as ctx:
                ctx.prec=50
                y=(Decimal(x.numerator)/Decimal(x.denominator)).sqrt()
            result=float(y)
            if result==0 and y!=0:return {"value":None,"reason":"underflow","exact":False}
            return _approx(result)
        except (OverflowError,ArithmeticError): return {"value":None,"reason":"numerical_failure","exact":False}
    return {"sum":_rat(Fraction(total,den)),"mean":_rat(Fraction(total,n*den)),
            "sample_variance":None if sample is None else _rat(sample),"population_variance":_rat(pop),
            "sample_sd":sd(sample),"population_sd":sd(pop),"quantiles":quant,
            "histogram":{"edges":[_rat(x) for x in edges],"counts":counts,
                         "closure":"left closed, right open except final closed","constant_bin":lo==hi}}

def _correlation(a,b,fa,fb):
    pairs=[(x,y) for x,y in zip(a,b) if x is not None and y is not None]
    n=len(pairs)
    if n<2: return {"n":n,"value":None,"reason":"insufficient_pairs"}
    x,_=_numbers([p[0] for p in pairs],fa)
    y,_=_numbers([p[1] for p in pairs],fb)
    sx,sy=sum(x),sum(y)
    vx=n*sum(a*a for a in x)-sx*sx
    vy=n*sum(b*b for b in y)-sy*sy
    if vx==0 or vy==0: return {"n":n,"value":None,"reason":"zero_variance"}
    cov=n*sum(a*b for a,b in zip(x,y))-sx*sy
    # Integer exact centered moments; decimal square root then binary64 display.
    from decimal import localcontext
    with localcontext() as ctx:
        ctx.prec=50
        r=float(Decimal(cov)/(Decimal(vx)*Decimal(vy)).sqrt())
    return {"n":n,"value":r,"exact":False,"method":"exact centered moments; 50-digit decimal sqrt; binary64"}

def profile(dataset,*,bins=10,correlations=None):
    if not isinstance(dataset,Dataset) or type(bins) is not int or not 1<=bins<=100:
        raise DataError("Invalid profile request")
    if dataset.row_count*len(dataset.schema.fields)>MAX_PROFILE_CELLS:
        raise DataError("Profile cell budget exceeded")
    fields=[f for f in dataset.schema.fields if f.dtype in NUMERIC]
    if correlations is None: correlations=[f.name for f in fields[:MAX_CORRELATION_FIELDS]]
    if type(correlations) is not list or len(correlations)>MAX_CORRELATION_FIELDS or len(set(correlations))!=len(correlations) or any(n not in [f.name for f in fields] for n in correlations):
        raise DataError("Invalid numeric correlation selection")
    columns={name:[] for name in correlations}
    result=[]
    # Arrow column null_count provides the primary mask count; independent
    # observed enumeration drives statistics and verifies mask consistency.
    for f in dataset.schema.fields:
        col=dataset.table[f.name]
        values=col.to_pylist()
        observed=[v for v in values if v is not None]
        n=len(observed); missing=len(values)-n
        if missing!=col.null_count: raise DataError("Null count mismatch")
        if f.name in columns: columns[f.name]=values
        if f.dtype=="timestamp_us" and f.timezone:
            from datetime import timezone
            observed=[v.astimezone(timezone.utc) for v in observed]
        distinct=len(set(observed))
        def order(v):return f.categories.index(v) if f.ordered else v
        def extreme(fn):
            v=fn(observed,key=order)
            if f.dtype=="timestamp_us" and f.timezone:
                from zoneinfo import ZoneInfo
                v=v.astimezone(ZoneInfo(f.timezone))
            return wire(v)
        record={"field":f.name,"dtype":f.dtype,"unit":f.unit,"rows":len(values),"observed":n,"missing":missing,
                "missing_fraction":None if not values else missing/len(values),"distinct":distinct,
                "min":None if not observed else extreme(min),"max":None if not observed else extreme(max)}
        if f.dtype in NUMERIC: record.update(_numeric_profile(observed,f,bins))
        if f.dtype in {"utf8","bool"}:
            freq=Counter(observed)
            if len(freq)>100_000: raise DataError("Category frequency budget")
            record["frequencies"]=[{"value":wire(v),"count":count} for v,count in sorted(freq.items(),key=lambda x:(-x[1],x[0]))]
        result.append(record)
    matrix=[]
    for i,x in enumerate(correlations):
        for y in correlations[i:]:
            matrix.append({"x":x,"y":y,**_correlation(columns[x],columns[y],dataset.schema[x],dataset.schema[y])})
    return {"version":1,"dataset_digest":dataset.digest,"rows":dataset.row_count,"columns":result,
            "correlations":matrix,"quantile_method":"exact linear interpolation at (n-1)*p",
            "correlation_fields":correlations,"correlation_selection_limited":len(fields)>len(correlations)}
