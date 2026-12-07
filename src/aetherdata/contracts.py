"""Strict flat logical types and immutable Arrow-backed snapshots."""
from dataclasses import dataclass, asdict, field
from datetime import date, datetime, timezone
from decimal import Decimal
from hashlib import sha256
import json
import math
import struct
from zoneinfo import ZoneInfo
import pyarrow as pa

MAX_ROWS = 2_000_000
MAX_COLUMNS = 256
MAX_BYTES = 512 * 1024**2
MAX_CELL = 16 * 1024
ROW_ID = "__aether_row_id"
TYPES = {"bool", "int64", "uint64", "float64", "decimal128", "utf8", "binary", "date32", "timestamp_us"}

class DataError(ValueError):
    """Invalid or unsupported data; never silently repaired."""

def canonical(obj):
    return json.dumps(obj, sort_keys=True, ensure_ascii=False, allow_nan=False,
                      separators=(",", ":")).encode("utf-8")

def _label(value, limit=256):
    if type(value) is not str or not value or len(value.encode("utf-8")) > limit or "\x00" in value:
        raise DataError("Invalid text identifier")
    return value

@dataclass(frozen=True, slots=True)
class Field:
    name: str
    dtype: str
    nullable: bool = True
    id: str | None = None
    precision: int | None = None
    scale: int | None = None
    unit: str | None = None
    role: str = "observation"
    timezone: str | None = None
    categories: tuple[str, ...] | None = None
    ordered: bool = False

    def __post_init__(self):
        _label(self.name)
        if self.name.startswith("__aether_"):
            raise DataError("Reserved field name")
        if self.dtype not in TYPES or type(self.nullable) is not bool or type(self.ordered) is not bool:
            raise DataError("Unsupported type or invalid flag")
        if self.id is None:
            object.__setattr__(self, "id", sha256(self.name.encode()).hexdigest()[:32])
        _label(self.id)
        if self.dtype == "decimal128":
            if type(self.precision) is not int or type(self.scale) is not int or not 1 <= self.precision <= 38 or not 0 <= self.scale <= self.precision:
                raise DataError("Decimal requires precision 1..38 and scale 0..precision")
        elif self.precision is not None or self.scale is not None:
            raise DataError("Decimal metadata on nondecimal")
        if self.timezone is not None:
            if self.dtype != "timestamp_us":
                raise DataError("Timezone on nontimestamp")
            _label(self.timezone)
            try:
                ZoneInfo(self.timezone)
            except Exception as exc:
                raise DataError("Unknown IANA timezone") from exc
        if self.unit is not None:
            _label(self.unit)
        _label(self.role)
        if self.categories is not None:
            if self.dtype != "utf8" or not isinstance(self.categories, (list, tuple)):
                raise DataError("Categories require UTF-8 labels")
            cats = tuple(self.categories)
            if len(cats) > MAX_ROWS or any(type(c) is not str or len(c.encode()) > MAX_CELL for c in cats) or len(set(cats)) != len(cats):
                raise DataError("Invalid category domain")
            object.__setattr__(self, "categories", cats)
        elif self.ordered:
            raise DataError("Ordered requires domain")

    def arrow_type(self):
        if self.dtype == "decimal128":
            return pa.decimal128(self.precision, self.scale)
        if self.dtype == "timestamp_us":
            return pa.timestamp("us", tz=self.timezone)
        return {"bool": pa.bool_(), "int64": pa.int64(), "uint64": pa.uint64(),
                "float64": pa.float64(), "utf8": pa.string(), "binary": pa.binary(),
                "date32": pa.date32()}[self.dtype]

@dataclass(frozen=True, slots=True)
class DatasetSchema:
    fields: tuple[Field, ...]
    keys: tuple[str, ...] = ()
    time_axis: str | None = None
    license: str | None = None
    schema_version: int = 1
    unit_registry_version: int = 1
    candidate_keys: tuple[tuple[str,...],...] = ()
    annotations: tuple[tuple[str,str],...] = ()
    dataset_id: str | None = None
    dataset_version: int | None = None

    def __post_init__(self):
        if type(self.schema_version) is not int or self.schema_version != 1:
            raise DataError("Unsupported schema version")
        if type(self.unit_registry_version) is not int or self.unit_registry_version!=1:
            raise DataError("Unsupported unit registry version")
        if not isinstance(self.fields, (list, tuple)) or not 1 <= len(self.fields) <= MAX_COLUMNS:
            raise DataError("Invalid field count")
        fields = tuple(Field(**f) if type(f) is dict else f for f in self.fields)
        if any(not isinstance(f, Field) for f in fields):
            raise DataError("Invalid field")
        if len({f.name for f in fields}) != len(fields) or len({f.id for f in fields}) != len(fields):
            raise DataError("Duplicate field name or ID")
        object.__setattr__(self, "fields", fields)
        if not isinstance(self.keys, (list, tuple)):
            raise DataError("Keys must be a sequence")
        keys = tuple(self.keys)
        if any(type(k) is not str for k in keys) or len(set(keys)) != len(keys) or any(k not in self.names for k in keys):
            raise DataError("Invalid key declaration")
        object.__setattr__(self, "keys", keys)
        if not isinstance(self.candidate_keys,(list,tuple)): raise DataError("Candidate keys must be a sequence")
        if any(not isinstance(k,(list,tuple)) for k in self.candidate_keys): raise DataError("Invalid candidate key")
        candidates=tuple(tuple(k) for k in self.candidate_keys)
        if len(candidates)>16 or any(not k or any(type(n) is not str or n not in self.names for n in k) or len(set(k))!=len(k) for k in candidates) or len({frozenset(k) for k in candidates})!=len(candidates): raise DataError("Invalid candidate keys")
        object.__setattr__(self,"candidate_keys",candidates)
        annotations=self.annotations.items() if isinstance(self.annotations,dict) else self.annotations
        if not isinstance(self.annotations,(dict,list,tuple)):raise DataError("Invalid annotations")
        pairs=tuple(tuple(a) for a in annotations)
        if len(pairs)>64 or any(len(a)!=2 or type(a[0]) is not str or type(a[1]) is not str or not a[0] or len(a[0].encode())>256 or len(a[1].encode())>4096 for a in pairs) or len({a[0] for a in pairs})!=len(pairs):raise DataError("Invalid annotations")
        object.__setattr__(self,"annotations",tuple(sorted(pairs)))
        if self.dataset_id is not None:_label(self.dataset_id)
        if self.dataset_version is not None and (type(self.dataset_version) is not int or self.dataset_version<1 or self.dataset_id is None):raise DataError("Invalid dataset version")
        if self.time_axis is not None and (self.time_axis not in self.names or self[self.time_axis].dtype not in {"date32", "timestamp_us"}):
            raise DataError("Time axis must reference a date or timestamp")
        if self.license is not None:
            _label(self.license, 4096)

    @property
    def names(self):
        return tuple(f.name for f in self.fields)

    def __getitem__(self, name):
        for f in self.fields:
            if f.name == name:
                return f
        raise DataError("Unknown field: " + str(name))

    def to_dict(self):
        d=asdict(self)
        # Preserve version-1 identity for legacy schemas with no extended declarations.
        for k in ("candidate_keys","annotations","dataset_id","dataset_version"):
            if not d[k]:d.pop(k)
        return d

    def arrow_schema(self):
        return pa.schema([pa.field(f.name, f.arrow_type(), nullable=f.nullable) for f in self.fields])

def scaled_decimal(value, f):
    if type(value) is not Decimal or not value.is_finite():
        raise DataError("Expected finite Decimal")
    sign, digits, exponent = value.as_tuple()
    if len(digits) > 1024 or abs(exponent) > 1024:
        raise DataError("Decimal input exceeds bound")
    n = 0
    for d in digits:
        n = n * 10 + d
    shift = exponent + f.scale
    if shift >= 0:
        n *= 10**shift
    else:
        n, remainder = divmod(n, 10**(-shift))
        if remainder:
            raise DataError("Inexact decimal scale")
    if n >= 10**f.precision:
        raise DataError("Decimal overflow")
    return -n if sign else n

def validate_value(value, f):
    if value is None:
        if not f.nullable:
            raise DataError("Null in nonnullable field " + f.name)
        return
    t = f.dtype
    if t == "bool" and type(value) is bool:
        return
    if t in {"int64", "uint64"} and type(value) is int:
        lo, hi = (-2**63, 2**63 - 1) if t == "int64" else (0, 2**64 - 1)
        if lo <= value <= hi:
            return
    if t == "float64" and type(value) is float and math.isfinite(value):
        return
    if t == "decimal128":
        scaled_decimal(value, f)
        return
    if t == "utf8" and type(value) is str and len(value.encode("utf-8")) <= MAX_CELL:
        if f.categories is None or value in f.categories:
            return
    if t == "binary" and type(value) is bytes and len(value) <= MAX_CELL:
        return
    if t == "date32" and type(value) is date:
        return
    if t == "timestamp_us" and type(value) is datetime:
        if f.timezone is None and value.tzinfo is None:
            return
        if f.timezone is not None and value.tzinfo is not None and value.utcoffset() is not None:
            # Require a declared local wall time to be representable; no silent DST shift.
            if getattr(value.tzinfo, "key", None) == f.timezone or (f.timezone == "UTC" and value.utcoffset().total_seconds() == 0):
                back = value.astimezone(timezone.utc).astimezone(ZoneInfo(f.timezone))
                if back.replace(tzinfo=None) == value.replace(tzinfo=None) and back.utcoffset() == value.utcoffset():
                    return
    raise DataError("Value incompatible with " + f.name + " (" + t + ")")

def encode_value(value, f):
    validate_value(value, f)
    if value is None:
        return b"\x00"
    t = f.dtype
    if t == "bool":
        raw = bytes([value])
    elif t == "int64":
        raw = struct.pack("<q", value)
    elif t == "uint64":
        raw = struct.pack("<Q", value)
    elif t == "float64":
        raw = struct.pack("<d", 0.0 if value == 0.0 else value)
    elif t == "decimal128":
        raw = scaled_decimal(value, f).to_bytes(16, "little", signed=True)
    elif t in {"utf8", "binary"}:
        b = value.encode("utf-8") if t == "utf8" else value
        raw = struct.pack("<I", len(b)) + b
    elif t == "date32":
        raw = struct.pack("<i", (value - date(1970, 1, 1)).days)
    else:
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc).replace(tzinfo=None)
        delta = value - datetime(1970, 1, 1)
        raw = struct.pack("<q", (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds)
    return b"\x01" + raw

def row_identity(source, ordinal):
    return sha256(b"aetherdata-row-v1\0" + canonical([source, ordinal])).hexdigest()

@dataclass(frozen=True, slots=True, init=False)
class Dataset:
    schema: DatasetSchema
    _table: pa.Table = field(repr=False)
    row_ids: tuple[str, ...]
    source: str
    digest: str
    values_digest: str

    def __init__(self, schema, rows, *, source, row_ids=None):
        if not isinstance(schema, DatasetSchema):
            raise DataError("Expected DatasetSchema")
        _label(source, 4096)
        ids = iter(row_ids) if row_ids is not None else None
        columns = [[] for _ in schema.fields]
        seen_ids, seen_keys, identities = set(), set(), []
        prefix = canonical(schema.to_dict())
        h = sha256(b"aetherdata-semantic-v1\0" + struct.pack("<Q", len(prefix)) + prefix)
        v = sha256(b"aetherdata-values-v1\0" + struct.pack("<Q", len(prefix)) + prefix)
        budget = len(prefix)
        declared_keys=([schema.keys] if schema.keys else [])+list(schema.candidate_keys)
        key_indices=[[schema.names.index(k) for k in key] for key in declared_keys]
        key_sets=[set() for _ in declared_keys]
        for i, row in enumerate(rows):
            if i >= MAX_ROWS:
                raise DataError("Row budget exceeded")
            if type(row) is not dict or set(row) != set(schema.names):
                raise DataError("Row field mismatch")
            rid = next(ids, None) if ids is not None else row_identity(source, i)
            if type(rid) is not str or len(rid) != 64 or any(c not in "0123456789abcdef" for c in rid) or rid in seen_ids:
                raise DataError("Invalid or duplicate row identity")
            seen_ids.add(rid)
            identities.append(rid)
            encoded = []
            for col, f in zip(columns, schema.fields):
                val = row[f.name]
                b = encode_value(val, f)
                encoded.append(b)
                col.append(val)
            for indices,seen in zip(key_indices,key_sets):
                if any(row[schema.fields[k].name] is None for k in indices):raise DataError("Null declared key")
                key=tuple(encoded[k] for k in indices)
                if key in seen:raise DataError("Duplicate declared key")
                seen.add(key)
            payload = b"".join(encoded)
            budget += len(payload) + 32
            if budget > MAX_BYTES:
                raise DataError("Logical byte budget exceeded")
            h.update(bytes.fromhex(rid))
            h.update(payload)
            v.update(payload)
        if ids is not None and next(ids, None) is not None:
            raise DataError("Excess row identities")
        n = struct.pack("<Q", len(identities))
        h.update(n)
        v.update(n)
        try:
            arrays = [pa.array(c, type=f.arrow_type(), safe=True) for c, f in zip(columns, schema.fields)]
            table = pa.Table.from_arrays(arrays, schema=schema.arrow_schema())
            # Arrow builders allocate writable buffers; freeze public snapshots on immutable bytes.
            sink=pa.BufferOutputStream()
            with pa.ipc.new_file(sink,table.schema) as writer: writer.write_table(table)
            table=pa.ipc.open_file(pa.BufferReader(sink.getvalue().to_pybytes())).read_all()
        except (pa.ArrowException, OverflowError) as exc:
            raise DataError("Arrow representation rejected") from exc
        object.__setattr__(self, "schema", schema)
        object.__setattr__(self, "_table", table)
        object.__setattr__(self, "row_ids", tuple(identities))
        object.__setattr__(self, "source", source)
        object.__setattr__(self, "digest", h.hexdigest())
        object.__setattr__(self, "values_digest", v.hexdigest())

    @property
    def row_count(self):
        return len(self.row_ids)

    @property
    def table(self):
        return self._table

    def rows(self):
        # Arrow timestamps may use pytz; normalize representation to the declared IANA zone.
        for batch in self._table.to_batches(max_chunksize=4096):
            for row in batch.to_pylist():
                for f in self.schema.fields:
                    if f.dtype == "timestamp_us" and f.timezone and row[f.name] is not None:
                        row[f.name] = row[f.name].astimezone(ZoneInfo(f.timezone))
                yield row

    @classmethod
    def from_arrow(cls, schema, table, *, source, row_ids=None):
        if not isinstance(table, pa.Table) or table.num_rows > MAX_ROWS or table.nbytes > MAX_BYTES:
            raise DataError("Unsupported Arrow table or resource limit")
        if not table.schema.equals(schema.arrow_schema(), check_metadata=True):
            raise DataError("Arrow schema mismatch; explicit conversion required")
        def rows():
            for batch in table.to_batches(max_chunksize=4096):
                for row in batch.to_pylist():
                    for f in schema.fields:
                        if f.dtype == "timestamp_us" and f.timezone and row[f.name] is not None:
                            row[f.name] = row[f.name].astimezone(ZoneInfo(f.timezone))
                    yield row
        return cls(schema, rows(), source=source, row_ids=row_ids)
