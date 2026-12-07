"""Deterministic bounded plan validation and execution."""
from dataclasses import dataclass, replace
from hashlib import sha256
from time import perf_counter
from .contracts import Dataset, DatasetSchema, Field, DataError, canonical, MAX_ROWS
from .expressions import compile_expr
from .foundation import versions
from .transforms import TRANSFORMS, transform_shape, transform_apply

OP_REGISTRY = {
    **TRANSFORMS,
    "select": {"version":1,"parameters":{"fields":"ordered list of field names"},"order":"stable","units":"preserve"},
    "filter": {"version":1,"parameters":{"predicate":"Boolean AST","keep_unknown":"explicit bool, default false"},"order":"stable","units":"preserve"},
    "derive": {"version":1,"parameters":{"name":"new field","expression":"typed AST"},"order":"stable","units":"typed expression"},
}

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
        return DatasetSchema(fields,keys=schema.keys if set(schema.keys)<=names else (),
                             time_axis=schema.time_axis if schema.time_axis in names else None,license=schema.license),None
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
    if op in TRANSFORMS:
        return transform_shape(schema,op,params),None
    raise DataError("Unsupported operation: "+str(op))

def validate_plan(schema,plan):
    if type(plan) is not list or not 1<=len(plan)<=64:
        raise DataError("Plan must have 1..64 nodes")
    nodes={}
    previous="input"
    for i,node in enumerate(plan):
        if type(node) is not dict or set(node)-{"id","input","op","version","params"} or not {"op","params"}<=set(node):
            raise DataError("Invalid plan node")
        ident=node.get("id",str(i))
        parent=node.get("input",previous)
        if type(ident) is not str or not ident or len(ident)>128 or ident=="input" or ident in nodes or type(parent) is not str:
            raise DataError("Invalid or duplicate node ID")
        if node["op"] not in OP_REGISTRY or type(node.get("version",1)) is not int or node.get("version",1)!=1:
            raise DataError("Unknown operation/version")
        nodes[ident]=(parent,node["op"],node["params"])
        previous=ident
    schemas={"input":schema}
    order=[]
    active=set()
    def visit(ident):
        if ident in schemas: return
        if ident in active or ident not in nodes: raise DataError("Cycle or missing input")
        active.add(ident)
        parent,op,params=nodes[ident]
        visit(parent)
        s,fn=_shape(schemas[parent],op,params)
        schemas[ident]=s
        order.append((ident,parent,op,params,s,fn))
        active.remove(ident)
    for ident in nodes: visit(ident)
    return order,previous

def execute(dataset,plan,*,cancel=None):
    start=perf_counter()
    pd=None
    diagnostics=[]
    try:
        if not isinstance(dataset,Dataset): raise DataError("Expected Dataset")
        order,last=validate_plan(dataset.schema,plan)
        pd=sha256(b"aetherdata-plan-v1\0"+canonical(plan)+bytes.fromhex(dataset.digest)).hexdigest()
        artifacts={"input":dataset}
        for ident,parent,op,params,s,fn in order:
            source=artifacts[parent]
            if op in TRANSFORMS:
                output, details=transform_apply(source,s,op,params,cancel=cancel)
                artifacts[ident]=output
                diagnostics.append({"node":ident,"before":source.row_count,"after":output.row_count,"input_digest":source.digest,"output_digest":output.digest,**details})
                continue
            rows=[]
            ids=[]
            unknown=0
            for i,(rid,row) in enumerate(zip(source.row_ids,source.rows())):
                if cancel is not None and i%4096==0 and cancel(): raise InterruptedError("Cancelled")
                try:
                    if op=="filter":
                        keep=fn(row)
                        unknown+=keep is None
                        if keep is not True and not (keep is None and params.get("keep_unknown",False)): continue
                    elif op=="derive": row[params["name"]]=fn(row)
                    elif op=="select": row={f.name:row[f.name] for f in s.fields}
                    rows.append(row)
                    ids.append(rid)
                except DataError as exc:
                    diagnostics.append({"node":ident,"row_id":rid,"message":str(exc)})
                    raise
            if len(rows)>MAX_ROWS: raise DataError("Output row limit")
            artifacts[ident]=Dataset(s,rows,source=source.source,row_ids=ids)
            diagnostics.append({"node":ident,"before":source.row_count,"after":len(rows),"unknown":unknown,
                                "input_digest":source.digest,"output_digest":artifacts[ident].digest})
        if cancel is not None and cancel(): raise InterruptedError("Cancelled")
        return Result("ok",artifacts[last],tuple(diagnostics),pd,perf_counter()-start,versions())
    except InterruptedError as exc:
        status="cancelled"; diagnostics.append({"message":str(exc)})
    except (DataError,TypeError,KeyError,ValueError,ArithmeticError) as exc:
        status="invalid_input"; diagnostics.append({"message":str(exc)})
    # exception names are cleared after handlers; use generic status if no row diagnostic.
    return Result(status,None,tuple(diagnostics)+({"message":status},),pd,perf_counter()-start,versions())
