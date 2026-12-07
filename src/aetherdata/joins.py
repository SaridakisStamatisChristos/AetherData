"""Explicit relational cardinality contracts and deterministic ancestry."""
from collections import Counter, defaultdict
from dataclasses import replace
from hashlib import sha256
import struct
import polars as pl
from .contracts import Dataset, DatasetSchema, DataError, canonical, encode_value, MAX_ROWS, MAX_BYTES
from .quality import _compatible

MAX_MATCHES=10_000_000
RELATIONAL={
    "join":{"version":1,"parameters":{"left_keys":"field list","right_keys":"field list","how":"inner/left/right/full/semi/anti","cardinality":"1:1/1:m/m:1/m:m","null_policy":"never/equal","right_names":"explicit collision map","allow_many_to_many":"explicit bool"},"order":"left ordinal, then right ordinal; unmatched right appended","units":"exact compatible key basis"},
    "append":{"version":1,"parameters":{},"order":"left then right","units":"exact schema equality"},
}

def _keys(s,names):
    if type(names) is not list or not names or len(set(names))!=len(names):
        raise DataError("Explicit unique join keys required")
    return [s[n] for n in names]

def join_shape(a,b,p):
    required={"left_keys","right_keys","how","cardinality"}
    optional={"null_policy","right_names","allow_many_to_many"}
    if type(p) is not dict or not required<=set(p) or set(p)-required-optional:
        raise DataError("Invalid join parameters")
    lf=_keys(a,p["left_keys"]); rf=_keys(b,p["right_keys"])
    if len(lf)!=len(rf) or any(not _compatible(x,y) for x,y in zip(lf,rf)):
        raise DataError("Join key types, units or domains differ; explicit conversion required")
    how=p["how"]; contract=p["cardinality"]
    if how not in {"inner","left","right","full","semi","anti"} or contract not in {"1:1","1:m","m:1","m:m"} or p.get("null_policy","never") not in {"never","equal"}:
        raise DataError("Invalid join policy")
    if type(p.get("allow_many_to_many",False)) is not bool or contract=="m:m" and not p.get("allow_many_to_many",False):
        raise DataError("Many-to-many requires explicit opt-in")
    m=p.get("right_names",{})
    if type(m) is not dict or any(k not in b.names or type(v) is not str for k,v in m.items()):
        raise DataError("Invalid right-column mapping")
    if how in {"semi","anti"}:
        if m: raise DataError("Semi/anti output contains only left columns")
        return a
    left=[replace(f,nullable=True) if how in {"right","full"} else f for f in a.fields]
    right=[]
    for f in b.fields:
        name=m.get(f.name,f.name)
        if name in a.names or name in [g.name for g in right]:
            raise DataError("Right-column collision; explicit right_names mapping required")
        rid=sha256(b"aetherdata-join-field-v1\0"+canonical([f.id,name,[x.id for x in a.fields]])).hexdigest()[:32]
        right.append(replace(f,name=name,id=rid,nullable=f.nullable or how in {"left","full"}))
    return DatasetSchema(left+right,time_axis=a.time_axis if how in {"inner","left"} else None,license=a.license if a.license==b.license else None)

def _key(row,fields,policy):
    if policy=="never" and any(row[f.name] is None for f in fields):
        return None
    return b"".join(encode_value(row[f.name],f) for f in fields)

def _counts(keys):
    return Counter(k for k in keys if k is not None)

def _estimate(lkeys,rkeys,how,contract):
    lc,rc=_counts(lkeys),_counts(rkeys)
    if contract.split(":")[0]=="1" and any(v>1 for v in lc.values()):
        raise DataError("Left key uniqueness violates join cardinality")
    if contract.split(":")[1]=="1" and any(v>1 for v in rc.values()):
        raise DataError("Right key uniqueness violates join cardinality")
    matches=sum(n*rc.get(k,0) for k,n in lc.items())
    if matches>MAX_MATCHES: raise DataError("Join match estimate exceeds budget before materialization")
    lmatch=sum(n for k,n in lc.items() if k in rc)
    rmatch=sum(n for k,n in rc.items() if k in lc)
    lu=len(lkeys)-lmatch; ru=len(rkeys)-rmatch
    count={"inner":matches,"left":matches+lu,"right":matches+ru,"full":matches+lu+ru,
           "semi":lmatch,"anti":lu}[how]
    if count>MAX_ROWS: raise DataError("Join output row estimate exceeds budget before materialization")
    return matches,count,lu,ru

def _pairs(lkeys,rkeys,how,*,cancel=None):
    # Polars computes only integer ordinal pairs on checked binary keys.
    # Semantic values never travel through an alternative type engine.
    l=pl.DataFrame({"k":pl.Series("k",lkeys,dtype=pl.Binary),"l":pl.Series("l",range(len(lkeys)),dtype=pl.Int64)})
    r=pl.DataFrame({"k":pl.Series("k",rkeys,dtype=pl.Binary),"r":pl.Series("r",range(len(rkeys)),dtype=pl.Int64)})
    if cancel is not None and cancel(): raise InterruptedError("Cancelled")
    if how in {"semi","anti"}:
        indices=l.join(r,on="k",how=how,nulls_equal=False)["l"].sort().to_list()
        return [(i,None) for i in indices]
    # Generate inner pairs then add unmatched rows explicitly; no reliance on backend order.
    hits=l.join(r,on="k",how="inner",nulls_equal=False).select("l","r").sort(["l","r"])
    pairs=list(hits.iter_rows())
    if how in {"left","full","right"}:
        ml={a for a,_ in pairs}; mr={b for _,b in pairs}
        if how in {"left","full"}:
            pairs.extend((i,None) for i in range(len(lkeys)) if i not in ml)
            pairs.sort(key=lambda p:(p[0],-1 if p[1] is None else p[1]))
        if how in {"right","full"}:
            pairs.extend((None,j) for j in range(len(rkeys)) if j not in mr)
    return pairs

def join(left,right,p,*,cancel=None):
    if not isinstance(left,Dataset) or not isinstance(right,Dataset):
        raise DataError("Join requires two typed datasets")
    schema=join_shape(left.schema,right.schema,p)
    lf=_keys(left.schema,p["left_keys"]); rf=_keys(right.schema,p["right_keys"])
    policy=p.get("null_policy","never"); how=p["how"]
    lrows=list(left.rows()); rrows=list(right.rows())
    lk=[_key(row,lf,policy) for row in lrows]; rk=[_key(row,rf,policy) for row in rrows]
    matches,count,lu,ru=_estimate(lk,rk,how,p["cardinality"])
    # Conservative exact encoded row-weight calculation before output materialization.
    lc,rc=_counts(lk),_counts(rk)
    lw=[sum(len(encode_value(row[f.name],f)) for f in left.schema.fields) for row in lrows]
    rw=[sum(len(encode_value(row[f.name],f)) for f in right.schema.fields) for row in rrows]
    if how in {"semi","anti"}: estimate=sum(w+32 for w,k in zip(lw,lk) if (k is not None and k in rc)==(how=="semi"))
    else:
        estimate=32*count+sum(w*rc.get(k,0) for w,k in zip(lw,lk))+sum(w*lc.get(k,0) for w,k in zip(rw,rk))
        if how in {"left","full"}: estimate+=sum(w+len(right.schema.fields) for w,k in zip(lw,lk) if k not in rc)
        if how in {"right","full"}: estimate+=sum(w+len(left.schema.fields) for w,k in zip(rw,rk) if k not in lc)
    if estimate>MAX_BYTES: raise DataError("Join logical byte estimate exceeds budget before materialization")
    pairs=_pairs(lk,rk,how,cancel=cancel)
    if len(pairs)!=count: raise DataError("Backend join count differs from independent preflight")
    if len(pairs)!=len(set(pairs)): raise DataError("Backend returned duplicate ordinal pair")
    opid=sha256(b"aetherdata-join-v1\0"+canonical([left.digest,right.digest,p])).hexdigest()
    rows=[]; ids=[]; ancestry=bytearray()
    for i,(a,b) in enumerate(pairs):
        if cancel is not None and i%4096==0 and cancel(): raise InterruptedError("Cancelled")
        if a is not None and b is not None and lk[a]!=rk[b]: raise DataError("Backend key mismatch")
        if how in {"semi","anti"}:
            rows.append(lrows[a]); ids.append(left.row_ids[a])
        else:
            row={f.name:(None if a is None else lrows[a][f.name]) for f in left.schema.fields}
            for f,g in zip(right.schema.fields,schema.fields[len(left.schema.fields):]):
                row[g.name]=None if b is None else rrows[b][f.name]
            rows.append(row)
            ids.append(sha256(b"aetherdata-join-row-v1\0"+canonical([opid,None if a is None else left.row_ids[a],None if b is None else right.row_ids[b]])).hexdigest())
        ancestry.extend(struct.pack("<ii",-1 if a is None else a,-1 if b is None else b))
    d=Dataset(schema,rows,source=opid,row_ids=ids)
    return d,{"operation_id":opid,"parents":[left.digest,right.digest],"estimated_matches":matches,"estimated_rows":count,
              "left_unmatched":lu,"right_unmatched":ru,"actual_rows":d.row_count,
              "ancestry":{"encoding":"signed-int32-le-ordinal-pairs-hex","pairs":ancestry.hex()},
              "license_policy":"common license retained; differing source licenses remain in parent provenance"}

def append_shape(a,b,p):
    if p!={} or a!=b: raise DataError("Append requires identical declared schema; explicit conversions first")
    return a

def append(left,right,p,*,cancel=None):
    s=append_shape(left.schema,right.schema,p)
    if left.row_count+right.row_count>MAX_ROWS: raise DataError("Append row budget")
    opid=sha256(b"aetherdata-append-v1\0"+canonical([left.digest,right.digest])).hexdigest()
    rows=[];ids=[]
    for side,d in enumerate((left,right)):
        for i,(rid,row) in enumerate(zip(d.row_ids,d.rows())):
            if cancel is not None and i%4096==0 and cancel(): raise InterruptedError("Cancelled")
            rows.append(row);ids.append(sha256(b"aetherdata-append-row-v1\0"+canonical([opid,side,rid])).hexdigest())
    return Dataset(s,rows,source=opid,row_ids=ids),{"operation_id":opid,"parents":[left.digest,right.digest],"parent_counts":[left.row_count,right.row_count]}
