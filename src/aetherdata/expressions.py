"""Bounded typed expression tree. No executable user text."""
from dataclasses import replace
from decimal import Decimal, localcontext
import math
from .contracts import Field, DataError, validate_value

from .units import additive_unit, product_unit

NUMERIC = {"int64","uint64","float64","decimal128"}
COMPARE = {"eq","ne","lt","le","gt","ge"}
ARITH = {"add","sub","mul","div"}

def compile_expr(schema, expr):
    """Return statically inferred field and scalar evaluation function."""
    count = 0
    def visit(node, depth):
        nonlocal count
        count += 1
        if count > 256 or depth > 24 or type(node) is not dict:
            raise DataError("Expression shape or complexity limit")
        op = node.get("op")
        if op == "field":
            if set(node) != {"op","name"}: raise DataError("Invalid field expression")
            f = schema[node["name"]]
            return f, lambda row: row[f.name]
        if op == "literal":
            if set(node) - {"op","dtype","value","unit","precision","scale"} or not {"dtype","value"} <= set(node):
                raise DataError("Invalid literal")
            f=Field("literal",node["dtype"],unit=node.get("unit"),precision=node.get("precision"),scale=node.get("scale"))
            v=node["value"]
            if f.dtype == "decimal128" and v is not None:
                if type(v) is not str or len(v)>128: raise DataError("Decimal literal must be a bounded string")
                try: v=Decimal(v)
                except ArithmeticError as exc: raise DataError("Invalid decimal") from exc
            validate_value(v,f)
            return f, lambda row: v
        if op=="if":
            if set(node)!={"op","condition","then","else"}: raise DataError("Invalid conditional")
            c,pred=visit(node["condition"],depth+1)
            l,a=visit(node["then"],depth+1); r,b=visit(node["else"],depth+1)
            if c.dtype!="bool" or (l.dtype,l.precision,l.scale,l.unit,l.timezone,l.categories,l.ordered)!=(r.dtype,r.precision,r.scale,r.unit,r.timezone,r.categories,r.ordered): raise DataError("Conditional type/unit mismatch")
            return replace(l,nullable=c.nullable or l.nullable or r.nullable),lambda row: a(row) if (v:=pred(row)) is True else b(row) if v is False else None
        if op in {"trim","lower","upper","prefix"}:
            if set(node)!=( {"op","arg","text"} if op=="prefix" else {"op","arg"} ): raise DataError("Invalid string operator")
            f,a=visit(node["arg"],depth+1)
            if f.dtype!="utf8" or f.categories is not None: raise DataError("String operation requires uncategorized UTF-8")
            prefix=node.get("text","")
            if type(prefix) is not str or len(prefix.encode())>16384: raise DataError("Invalid prefix")
            def text_value(row):
                v=a(row)
                if v is None: return None
                result=v.strip() if op=="trim" else v.lower() if op=="lower" else v.upper() if op=="upper" else prefix+v
                validate_value(result,f)
                return result
            return f,text_value
        if op in {"log","exp"}:
            if set(node)!={"op","arg"}: raise DataError("Invalid function")
            f,a=visit(node["arg"],depth+1)
            if f.dtype!="float64" or f.unit!="1": raise DataError("Dimensionless float64 required")
            def evaluate(row):
                v=a(row)
                if v is None: return None
                try: result=(math.log if op=="log" else math.exp)(v)
                except (ValueError,OverflowError) as exc: raise DataError("Function domain/range error") from exc
                if op=="exp" and result==0: raise DataError("Exponential underflow")
                validate_value(result,f)
                return result
            return f,evaluate
        if op in {"not","is_null"}:
            if set(node)!={"op","arg"}: raise DataError("Invalid unary expression")
            f,a=visit(node["arg"],depth+1)
            if op=="not" and f.dtype!="bool": raise DataError("NOT requires Boolean")
            return Field("result","bool",nullable=op=="not" and f.nullable), (
                (lambda row: a(row) is None) if op=="is_null" else (lambda row: None if (v:=a(row)) is None else not v))
        if op not in ARITH | COMPARE | {"and","or","coalesce"} or set(node)!={"op","left","right"}:
            raise DataError("Unsupported expression operator")
        l,a=visit(node["left"],depth+1)
        r,b=visit(node["right"],depth+1)
        if op in {"and","or"}:
            if l.dtype!="bool" or r.dtype!="bool": raise DataError("Boolean operands required")
            f=Field("result","bool",nullable=l.nullable or r.nullable)
            def evaluate(row):
                x,y=a(row),b(row)
                if op=="and": return False if x is False or y is False else None if x is None or y is None else True
                return True if x is True or y is True else None if x is None or y is None else False
            return f,evaluate
        if (l.dtype,l.precision,l.scale,l.timezone,l.categories,l.ordered)!=(r.dtype,r.precision,r.scale,r.timezone,r.categories,r.ordered):
            raise DataError("Explicit type/unit/domain alignment required")
        if op=="coalesce":
            if l.unit!=r.unit: raise DataError("Common unit basis required")
            return replace(l,nullable=l.nullable and r.nullable),lambda row: b(row) if (v:=a(row)) is None else v
        if op in COMPARE:
            if l.unit!=r.unit: raise DataError("Common unit basis required")
            if l.categories is not None and op not in {"eq","ne"}:
                raise DataError("Category order comparisons not admitted")
            if l.dtype in NUMERIC and l.unit is None and op not in {"eq","ne"}:
                raise DataError("Declare numeric unit basis for ordered comparison")
            f=Field("result","bool",nullable=l.nullable or r.nullable)
        else:
            if l.dtype not in NUMERIC: raise DataError("Arithmetic requires matching numeric types")
            out_unit=additive_unit(l.unit,r.unit,op) if op in {"add","sub"} else product_unit(l.unit,r.unit,op)
            if op=="div" and l.dtype in {"int64","uint64"}: raise DataError("Integer division requires explicit conversion")
            f=replace(l,nullable=l.nullable or r.nullable,unit=out_unit)
        def evaluate(row):
            x,y=a(row),b(row)
            if x is None or y is None: return None
            if op in COMPARE and l.dtype=="timestamp_us" and l.timezone:
                from datetime import timezone
                x,y=x.astimezone(timezone.utc),y.astimezone(timezone.utc)
            try:
                if op=="eq": z=x==y
                elif op=="ne": z=x!=y
                elif op=="lt": z=x<y
                elif op=="le": z=x<=y
                elif op=="gt": z=x>y
                elif op=="ge": z=x>=y
                elif op=="add": z=x+y
                elif op=="sub": z=x-y
                elif op=="mul": z=x*y
                elif op=="div":
                    if y==0: raise DataError("Division by zero")
                    z=x/y
                else: raise DataError("Unsupported operation")
                if l.dtype=="float64" and op in ARITH and z==0.0:
                    if (op=="mul" and x!=0 and y!=0) or (op=="div" and x!=0):
                        raise DataError("Floating arithmetic underflow")
                validate_value(z,f)
                return z
            except (ArithmeticError, OverflowError) as exc: raise DataError("Arithmetic failure") from exc
        def exact(row):
            if l.dtype=="decimal128":
                with localcontext() as ctx:
                    ctx.prec=160
                    ctx.traps[__import__("decimal").Inexact]=True
                    return evaluate(row)
            return evaluate(row)
        return f,exact
    return visit(expr,1)
