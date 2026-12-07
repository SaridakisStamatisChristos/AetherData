"""Versioned finite registry; exact rational conversion before declared storage."""
from fractions import Fraction
from decimal import Decimal
import math
from .contracts import DataError, validate_value

REGISTRY_VERSION=1
# Dimension, multiplier to base, additive offset, semantic kind.
UNITS={
    "1":((),Fraction(1),Fraction(0),"ratio"),
    "%":((),Fraction(1,100),Fraction(0),"ratio"),
    "m":((("length",1),),Fraction(1),Fraction(0),"quantity"),
    "cm":((("length",1),),Fraction(1,100),Fraction(0),"quantity"),
    "mm":((("length",1),),Fraction(1,1000),Fraction(0),"quantity"),
    "km":((("length",1),),Fraction(1000),Fraction(0),"quantity"),
    "s":((("time",1),),Fraction(1),Fraction(0),"quantity"),
    "ms":((("time",1),),Fraction(1,1000),Fraction(0),"quantity"),
    "kg":((("mass",1),),Fraction(1),Fraction(0),"quantity"),
    "g":((("mass",1),),Fraction(1,1000),Fraction(0),"quantity"),
    "K":((("temperature",1),),Fraction(1),Fraction(0),"absolute"),
    "degC":((("temperature",1),),Fraction(1),Fraction(27315,100),"absolute"),
    "delta_K":((("temperature",1),),Fraction(1),Fraction(0),"difference"),
    "delta_degC":((("temperature",1),),Fraction(1),Fraction(0),"difference"),
    "m2":((("length",2),),Fraction(1),Fraction(0),"quantity"),
    "m/s":((("length",1),("time",-1)),Fraction(1),Fraction(0),"quantity"),
}
UNITS["count"]=((("count",1),),Fraction(1),Fraction(0),"quantity")
def _dims(a,b,sign):
    result=dict(a)
    for k,v in b: result[k]=result.get(k,0)+sign*v
    return tuple(sorted((k,v) for k,v in result.items() if v))
# Finite registry closure over the explicitly admitted base units.
_atoms=tuple(k for k,v in UNITS.items() if v[3] in {"quantity","difference"} and k not in {"m2","m/s"})
for a in _atoms:
    for b in _atoms:
        x,y=UNITS[a],UNITS[b]
        UNITS.setdefault(a+"^2" if a==b else a+"*"+b,(_dims(x[0],y[0],1),x[1]*y[1],Fraction(0),"quantity"))
        UNITS.setdefault(a+"/"+b,(_dims(x[0],y[0],-1),x[1]/y[1],Fraction(0),"quantity"))

for a in _atoms:
    x=UNITS[a]
    UNITS["1/"+a]=(_dims((),x[0],-1),1/x[1],Fraction(0),"quantity")

def unit(name):
    if name not in UNITS: raise DataError("Unknown or unsupported physical unit: "+str(name))
    return UNITS[name]

def conversion(source,target):
    a=unit(source); b=unit(target)
    if a[0]!=b[0] or a[3]!=b[3]: raise DataError("Incompatible unit dimension or semantic kind")
    return a[1]/b[1],(a[2]-b[2])/b[1]

def fraction_value(value):
    if type(value) not in {int,float,Decimal}: raise DataError("Expected numeric value")
    return Fraction(value)

def to_storage(x,field,*,rounding=None):
    if field.dtype in {"int64","uint64"}:
        if x.denominator!=1: raise DataError("Inexact integer result")
        v=x.numerator
    elif field.dtype=="decimal128":
        scaled=x*10**field.scale
        if scaled.denominator!=1:
            if rounding!="half_even": raise DataError("Inexact decimal result; explicit rounding required")
            n=round(scaled)
        else: n=scaled.numerator
        sign=1 if n<0 else 0
        v=Decimal((sign,tuple(int(c) for c in str(abs(n))),-field.scale))
    elif field.dtype=="float64":
        try: v=float(x)
        except OverflowError as exc: raise DataError("Float conversion overflow") from exc
        if not math.isfinite(v) or v==0 and x!=0: raise DataError("Float conversion overflow or underflow")
    else: raise DataError("Numeric storage required")
    validate_value(v,field)
    return v

def convert(value,source,target,field,*,rounding=None):
    if value is None: return None
    scale,offset=conversion(source,target)
    return to_storage(fraction_value(value)*scale+offset,field,rounding=rounding)

def additive_unit(a,b,op):
    x,y=unit(a),unit(b)
    if x[:2]!=y[:2] and not (x[0]==y[0] and x[1]==y[1]):
        raise DataError("Explicit common unit basis required")
    if x[3]==y[3]=="absolute":
        if a!=b or op!="sub": raise DataError("Absolute temperatures cannot be added; align basis before subtraction")
        return {"K":"delta_K","degC":"delta_degC"}[a]
    if x[3]=="absolute" and y[3]=="difference": return a
    if y[3]=="absolute" and x[3]=="difference" and op=="add": return b
    if a==b and x[3]!="absolute": return a
    raise DataError("Incompatible additive quantity kinds")

def product_unit(a,b,op):
    x,y=unit(a),unit(b)
    if "absolute" in {x[3],y[3]} or "%" in {a,b}:
        raise DataError("Explicit ratio conversion required; absolute temperature products forbidden")
    if b=="1": return a
    if a=="1" and op=="mul": return b
    if a=="1" and op=="div":
        name="1/"+b
        if name in UNITS: return name
        raise DataError("Derived inverse unit outside registry")
    if a==b and op=="div": return "1"
    if a==b=="m" and op=="mul": return "m2"
    name=a+"^2" if a==b and op=="mul" else a+("*" if op=="mul" else "/")+b
    if name in UNITS: return name
    raise DataError("Derived unit outside finite registry")

def squared_unit(a):
    if a is None: return None
    if a in {"K","degC"}: a={"K":"delta_K","degC":"delta_degC"}[a]
    return product_unit(a,a,"mul")
