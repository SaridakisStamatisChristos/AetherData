"""Local catalog and explicit, bounded snapshot comparison."""
from .contracts import Dataset, DataError, encode_value
from .storage import Project
from .quality import _compatible

MAX_COMPARE_CELLS=10_000_000

def schema_diff(left,right):
    a={f.id:f for f in left.fields}; b={f.id:f for f in right.fields}
    added=[f.name for f in right.fields if f.id not in a]
    removed=[f.name for f in left.fields if f.id not in b]
    changes=[]
    from dataclasses import asdict
    for f in left.fields:
        if f.id not in b: continue
        x,y=asdict(f),asdict(b[f.id])
        change={k:{"left":x[k],"right":y[k]} for k in x if x[k]!=y[k]}
        if change: changes.append({"field_id":f.id,"changes":change})
    return {"added":added,"removed":removed,"changed":changes,
            "order_changed":[f.id for f in left.fields]!=[f.id for f in right.fields],
            "keys_changed":left.keys!=right.keys,"candidate_keys_changed":left.candidate_keys!=right.candidate_keys,"annotations_changed":left.annotations!=right.annotations,"dataset_identity_changed":(left.dataset_id,left.dataset_version)!=(right.dataset_id,right.dataset_version),"time_axis_changed":left.time_axis!=right.time_axis,
            "license_changed":left.license!=right.license}

def catalog(project,*,revision=None,query="",offset=0,limit=100):
    if not isinstance(project,Project) or type(query) is not str or len(query)>256 or type(offset) is not int or offset<0 or type(limit) is not int or not 1<=limit<=200:
        raise DataError("Invalid catalog parameters")
    revision=project.head() if revision is None else revision
    if revision is None: return {"revision":None,"total":0,"datasets":[]}
    m=project.manifest(revision)
    names=[n for n in sorted(m["datasets"]) if query.casefold() in n.casefold()]
    entries=[]
    for n in names[offset:offset+limit]:
        e=m["datasets"][n]
        entries.append({"name":n,"digest":e["digest"],"rows":e["rows"],"source":e["source"],
                        "raw":e.get("raw"),"license":e["schema"].get("license"),"schema":e["schema"],
                        "lineage":e.get("lineage"),"quality":(e.get("lineage") or {}).get("quality") if isinstance(e.get("lineage"),dict) else None})
    return {"revision":revision,"parent":m["parent"],"total":len(names),"offset":offset,"datasets":entries}

def _index(dataset,keys):
    fs=[dataset.schema[k] for k in keys]
    result={}
    for rid,row in zip(dataset.row_ids,dataset.rows()):
        if any(row[f.name] is None for f in fs): raise DataError("Key alignment requires nonnull keys")
        k=tuple(encode_value(row[f.name],f) for f in fs)
        if k in result: raise DataError("Key alignment requires unique keys")
        result[k]=(rid,row)
    return result

def compare(left,right,*,alignment,keys=None):
    if not isinstance(left,Dataset) or not isinstance(right,Dataset):
        raise DataError("Expected datasets")
    if (left.row_count+right.row_count)*max(len(left.schema.fields),len(right.schema.fields))>MAX_COMPARE_CELLS:
        raise DataError("Comparison cell budget")
    if alignment=="key":
        if type(keys) is not list or not keys or len(set(keys))!=len(keys):
            raise DataError("Explicit unique alignment key list required")
        if any(not _compatible(left.schema[k],right.schema[k]) for k in keys):
            raise DataError("Alignment key type/unit mismatch")
        a=_index(left,keys); b=_index(right,keys)
    elif alignment=="ordinal":
        if keys is not None: raise DataError("Ordinal comparison cannot take keys")
        a=dict(enumerate(zip(left.row_ids,left.rows())))
        b=dict(enumerate(zip(right.row_ids,right.rows())))
    else: raise DataError("Explicit alignment required")
    right_by_id={f.id:f for f in right.schema.fields}
    comparable=[(f,right_by_id[f.id]) for f in left.schema.fields if f.id in right_by_id and _compatible(f,right_by_id[f.id])]
    incompatible=[f.name for f in left.schema.fields if f.id in right_by_id and not _compatible(f,right_by_id[f.id])]
    counts={f.name:0 for f,_ in comparable}; examples=[]; changed=0
    for k,(aid,ar) in a.items():
        if k not in b: continue
        bid,br=b[k]
        diff=[]
        for f,g in comparable:
            if encode_value(ar[f.name],f)!=encode_value(br[g.name],g):
                counts[f.name]+=1; diff.append(f.name)
        if diff:
            changed+=1
            if len(examples)<20: examples.append({"left_row_id":aid,"right_row_id":bid,"fields":diff})
    return {"version":1,"alignment":alignment,"keys":keys,"left_digest":left.digest,"right_digest":right.digest,
            "schema_diff":schema_diff(left.schema,right.schema),"left_rows":left.row_count,"right_rows":right.row_count,
            "row_count_delta":right.row_count-left.row_count,"matched":sum(k in b for k in a),
            "left_only":sum(k not in b for k in a),"right_only":sum(k not in a for k in b),
            "changed_matched_rows":changed,"changed_cells":counts,"incompatible_fields":incompatible,"examples":examples}
