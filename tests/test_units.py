from decimal import Decimal
import pytest
from aetherdata.contracts import DatasetSchema, Field, DataError
from aetherdata.expressions import compile_expr
from aetherdata.units import conversion, product_unit, squared_unit

def test_units():
    assert conversion("degC","K")[1]==Decimal("273.15")
    assert product_unit("m","m","mul")=="m2"
    assert product_unit("m","s","div")=="m/s"
    assert squared_unit("degC")=="delta_degC^2"
    s=DatasetSchema([Field("x","float64",unit="degC"),Field("y","float64",unit="degC")])
    tree={"op":"sub","left":{"op":"field","name":"x"},"right":{"op":"field","name":"y"}}
    f,fn=compile_expr(s,tree)
    assert f.unit=="delta_degC" and fn({"x":20.0,"y":12.0})==8.0
    with pytest.raises(DataError): compile_expr(s,{**tree,"op":"add"})
