"""Deterministic bounded multi-input execution and atomic quality-gated publication."""
from dataclasses import dataclass, replace
from collections import Counter, OrderedDict
from hashlib import sha256
from time import perf_counter
import json
from .contracts import Dataset, DatasetSchema, Field, DataError, canonical, MAX_ROWS, MAX_BYTES
from .expressions import compile_expr
from .foundation import versions
from .transforms import TRANSFORMS, transform_shape, transform_apply
from .joins import RELATIONAL, join, join_shape, append, append_shape

OP_REGISTRY = {
    **TRANSFORMS, **RELATIONAL,
    "select": {"version":1,"parameters":{"fields":"ordered list of field names"},"order":"stable","units":"preserve"},
    "filter": {"version":1,"parameters":{"predicate":"Boolean AST","keep_unknown":"explicit bool, default false"},"order":"stable","units":"preserve"},
    "derive": {"version":1,"parameters":{"name":"new field","expression":"typed AST"},"order":"stable","units":"typed expression"},
}
MAX_PLAN_BYTES=4*1024**2
MAX_LIVE_BYTES=768*1024**2

@dataclass(frozen=True)
class Result:
    status: str
    dataset: Dataset | None
    diagnostics: tuple
    plan_digest: str | None
    elapsed_s: float
    dependency_versions: dict

def _shape(schema,op,params):
    if type(params) is not dict: raise DataError("Parameters must be object")
    if op=="select":
        if set(params)!={"fields"} or type(params["fields"]) is not list: raise DataError("Invalid select parameters")
        fields=tuple(schema[n] for n in params["fields"])
        names={f.name for f in fields}
        return replace(schema,fields=fields,keys=schema.keys if set(schema.keys)<=names else (),candidate_keys=tuple(k for k in schema.candidate_keys if set(k)<=names),
                             time_axis=schema.time_axis if schema.time_axis in names else None),None
    if op=="filter":
        if set(params)-{"predicate","keep_unknown"} or "predicate" not in params or type(params.get("keep_unknown",False)) is not bool:
            raise DataError("Invalid filter parameters")
        f,fn=compile_expr(schema,params["predicate"])
        if f.dtype!="bool": raise DataError("Filter requires Boolean predicate")
        return schema,fn
    if op=="derive":
        if set(params)!={"name","expression"} or params["name"] in schema.names: raise DataError("Invalid derive target")
        f,fn=compile_expr(schema,params["expression"])
        f=replace(f,name=params["name"],id=None)
        return replace(schema,fields=schema.fields+(f,)),fn
    if op in TRANSFORMS: return transform_shape(schema,op,params),None
    raise DataError("Unsupported operation: "+str(op))

def validate_plan(schema,plan,*,input_schemas=None):
    if type(plan) is not list or not 1<=len(plan)<=64 or len(canonical(plan))>MAX_PLAN_BYTES:
        raise DataError("Plan shape or byte budget")
    extra={} if input_schemas is None else input_schemas
    if type(extra) is not dict or len(extra)>16 or "input" in extra or any(type(k) is not str or not k or len(k)>128 or not isinstance(v,DatasetSchema) for k,v in extra.items()):
        raise DataError("Invalid input schema mapping")
    nodes={}; previous="input"
    for i,node in enumerate(plan):
        if type(node) is not dict or set(node)-{"id","input","inputs","op","version","params"} or not {"op","params"}<=set(node):
            raise DataError("Invalid plan node")
        ident=node.get("id",str(i)); op=node["op"]
        if type(ident) is not str or not ident or len(ident)>128 or ident=="input" or ident in nodes or ident in extra:
            raise DataError("Invalid or duplicate node ID")
        if op not in OP_REGISTRY or type(node.get("version",1)) is not int or node.get("version",1)!=1: raise DataError("Unknown operation/version")
        if op in RELATIONAL:
            parents=node.get("inputs")
            if "input" in node or type(parents) is not list or len(parents)!=2 or any(type(x) is not str for x in parents):
                raise DataError("Relational operations require two named inputs")
        else:
            parent=node.get("input",previous)
            if "inputs" in node or type(parent) is not str: raise DataError("Single-input operation expected")
            parents=[parent]
        nodes[ident]=(tuple(parents),op,node["params"]); previous=ident
    schemas={"input":schema,**extra}; order=[]; active=set()
    def visit(ident):
        if ident in schemas: return
        if ident in active or ident not in nodes: raise DataError("Cycle or missing input")
        active.add(ident)
        parents,op,params=nodes[ident]
        for parent in parents: visit(parent)
        if op in RELATIONAL:
            a,b=(schemas[x] for x in parents)
            s=join_shape(a,b,params) if op=="join" else append_shape(a,b,params)
            fn=None
        else: s,fn=_shape(schemas[parents[0]],op,params)
        schemas[ident]=s
        order.append((ident,parents,op,params,s,fn)); active.remove(ident)
    for ident in nodes: visit(ident)
    return order,previous

def preflight_plan(dataset,plan,*,inputs=None):
    """Conservative output row bounds, not a memory or runtime guarantee."""
    extra=inputs or {}
    nodes,last=validate_plan(dataset.schema,plan,input_schemas={k:v.schema for k,v in extra.items()})
    bounds={"input":dataset.row_count,**{k:v.row_count for k,v in extra.items()}}
    estimates=[]
    for ident,parents,op,params,s,_ in nodes:
        parent=[bounds[x] for x in parents]; n=parent[0]
        if op=="join":
            a,b=parent
            # Include unmatched rows for outer joins; actual cardinality checked by join.
            n=None if a is None or b is None else a*b+a+b
        elif op=="append": n=None if any(x is None for x in parent) else sum(parent)
        elif op in {"melt","resample","pivot","group_by"}:
            n=None
        bounds[ident]=n
        estimates.append({"id":ident,"input_rows_upper":parent,"output_rows_upper":n,
                          "output_columns":len(s.fields),"row_limit":MAX_ROWS,
                          "upper_exceeds_limit":n is not None and n>MAX_ROWS})
    return {"nodes":estimates,"last":last,"input_bytes":sum(_size(x) for x in [dataset,*extra.values()]),
            "live_bytes_limit":MAX_LIVE_BYTES,"policy":"Conservative bounds; unknown means data-dependent. Execution enforces exact limits."}

def _size(dataset):
    return dataset.table.nbytes+64*dataset.row_count

class ExecutionCache:
    """Bounded process-local intermediate cache; keys bind input semantics."""
    def __init__(self,max_entries=16,max_bytes=256*1024**2):
        if type(max_entries) is not int or not 1<=max_entries<=64 or type(max_bytes) is not int or not 1<=max_bytes<=MAX_BYTES: raise DataError("Invalid cache budget")
        self.max_entries=max_entries; self.max_bytes=max_bytes; self._entries=OrderedDict()
    def clear(self): self._entries.clear()
    def invalidate(self,key): self._entries.pop(key,None)
    def get(self,key):
        if key not in self._entries: return None
        digest,dataset,details=self._entries[key]
        if len(details)<32 or sha256(details[32:]).digest()!=details[:32]: raise DataError("Cache diagnostics tampered")
        fresh=Dataset.from_arrow(dataset.schema,dataset.table,source=dataset.source,row_ids=dataset.row_ids)
        if fresh.digest!=digest or dataset.digest!=digest: raise DataError("Cache artifact tampered")
        self._entries.move_to_end(key)
        return fresh,json.loads(details[32:])
    def put(self,key,dataset,details):
        if _size(dataset)>self.max_bytes: return
        encoded=canonical(details)
        self._entries[key]=(dataset.digest,dataset,sha256(encoded).digest()+encoded)
        self._entries.move_to_end(key)
        while len(self._entries)>self.max_entries or sum(_size(x[1])+len(x[2]) for x in self._entries.values())>self.max_bytes:
            self._entries.popitem(last=False)

def _single(source,s,op,params,fn,cancel):
    if op in TRANSFORMS: return transform_apply(source,s,op,params,cancel=cancel)
    rows=[]; ids=[]; unknown=0
    for i,(rid,row) in enumerate(zip(source.row_ids,source.rows())):
        if cancel is not None and i%4096==0 and cancel(): raise InterruptedError("Cancelled")
        try:
            if op=="filter":
                keep=fn(row); unknown+=keep is None
                if keep is not True and not (keep is None and params.get("keep_unknown",False)): continue
            elif op=="derive": row[params["name"]]=fn(row)
            elif op=="select": row={f.name:row[f.name] for f in s.fields}
            rows.append(row); ids.append(rid)
        except DataError as exc: raise DataError("Row "+rid+": "+str(exc)) from exc
    return Dataset(s,rows,source=source.source,row_ids=ids),{"unknown":unknown}

def execute(dataset,plan,*,inputs=None,cache=None,quality_rules=None,cancel=None):
    start=perf_counter(); pd=None; diagnostics=[]; current=None; order=[]
    def result(status,output=None): return Result(status,output,tuple(diagnostics),pd,perf_counter()-start,versions())
    try:
        extra={} if inputs is None else inputs
        if not isinstance(dataset,Dataset) or type(extra) is not dict or any(not isinstance(d,Dataset) for d in extra.values()) or cache is not None and not isinstance(cache,ExecutionCache):
            raise DataError("Expected typed input datasets and cache")
        order,last=validate_plan(dataset.schema,plan,input_schemas={k:v.schema for k,v in extra.items()})
        artifacts={"input":dataset,**extra}
        input_digests={k:d.digest for k,d in artifacts.items()}
        pd=sha256(b"aetherdata-plan-v2\0"+canonical([plan,input_digests])).hexdigest()
        refs=Counter(p for _,parents,_,_,_,_ in order for p in parents)
        for current,parents,op,params,s,fn in order:
            if cancel is not None and cancel(): raise InterruptedError("Cancelled")
            if sum(_size(d) for d in artifacts.values())>MAX_LIVE_BYTES:
                diagnostics.append({"node":current,"message":"Live artifact budget exceeded"}); return result("resource_limit")
            sources=[artifacts[p] for p in parents]
            key=sha256(b"aetherdata-node-v1\0"+canonical([op,OP_REGISTRY[op]["version"],params,[d.digest for d in sources]])).hexdigest()
            cached=cache.get(key) if cache else None
            if cached:
                output,details=cached
            else:
                if op=="join": output,details=join(*sources,params,cancel=cancel)
                elif op=="append": output,details=append(*sources,params,cancel=cancel)
                else: output,details=_single(sources[0],s,op,params,fn,cancel)
                if cache is not None: cache.put(key,output,details)
            if output.schema!=s: raise DataError("Static and actual schema differ")
            if cancel is not None and cancel(): raise InterruptedError("Cancelled")
            artifacts[current]=output
            diagnostics.append({"node":current,"before":sources[0].row_count,"after":output.row_count,
                                "input_digest":sources[0].digest,"inputs":[d.digest for d in sources],
                                "output_digest":output.digest,"cache_key":key,"cache_hit":bool(cached),**details})
            for parent in parents:
                refs[parent]-=1
                if refs[parent]==0 and parent!=last: artifacts.pop(parent,None)
            if refs[current]==0 and current!=last: artifacts.pop(current,None)
        output=artifacts[last]
        if quality_rules is not None:
            from .quality import validate_quality
            report=validate_quality(output,quality_rules,references=extra)
            diagnostics.append({"quality":report})
            if not report["accepted"]: return result("constraint_failed")
        if cancel is not None and cancel(): raise InterruptedError("Cancelled")
        return result("ok",output)
    except InterruptedError as exc:
        diagnostics.append({"node":current,"message":str(exc)}); return result("cancelled")
    except (DataError,TypeError,KeyError,ValueError,ArithmeticError,RecursionError) as exc:
        diagnostics.append({"node":current,"message":str(exc)})
        if current is not None:
            blocked={current}
            for ident,parents,*_ in order:
                if any(parent in blocked for parent in parents):
                    blocked.add(ident);diagnostics.append({"node":ident,"status":"skipped_dependency"})
        return result("invalid_input")

def preview_plan(dataset,plan,*,limit=200,inputs=None):
    if type(limit) is not int or not 1<=limit<=200: raise DataError("Preview limit 1..200")
    def sample(d):
        from itertools import islice
        return Dataset(d.schema,islice(d.rows(),limit),source=d.source,row_ids=d.row_ids[:limit])
    result=execute(sample(dataset),plan,inputs={k:sample(v) for k,v in (inputs or {}).items()})
    return {"nonfinal":True,"sample_policy":"first input rows; full cardinality may differ","limit":limit,"result":result}

def execute_and_commit(project,input_name,output_name,plan,*,expected_revision,inputs=None,quality_rules=None,cache=None,cancel=None):
    from .storage import Conflict
    if project.head()!=expected_revision: raise Conflict("Expected revision mismatch")
    d=project.load(input_name,revision=expected_revision)
    extra={k:project.load(v,revision=expected_revision) for k,v in (inputs or {}).items()}
    r=execute(d,plan,inputs=extra,quality_rules=quality_rules,cache=cache,cancel=cancel)
    if r.status!="ok": return r,None
    def check():
        if cancel is not None and cancel(): raise InterruptedError("Cancelled before publication")
    try:
        revision=project.commit(output_name,r.dataset,expected_revision=expected_revision,
            lineage={"parent_refs":{"input":project.lineage_ref(input_name,expected_revision),**{k:project.lineage_ref(v,expected_revision) for k,v in (inputs or {}).items()}},"parent":d.digest,"inputs":{k:x.digest for k,x in extra.items()},"plan":plan,"quality_rules":quality_rules,"plan_digest":r.plan_digest,"diagnostics":r.diagnostics,"quality":next((x["quality"] for x in r.diagnostics if "quality" in x),None)},
            before_publish=check)
    except InterruptedError:
        return replace(r,status="cancelled",dataset=None),None
    return r,revision
