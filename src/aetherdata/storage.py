"""Content-addressed immutable snapshots and atomic compare-and-swap revisions."""
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
import json
import os
import re
import tempfile
import uuid
import pyarrow as pa
from .contracts import Dataset, DatasetSchema, DataError, canonical, ROW_ID, MAX_ROWS, MAX_BYTES

RAW_LIMIT = 128 * 1024**2
META_LIMIT = 64 * 1024**2
_HEX = re.compile(r"[a-f0-9]{64}\Z")
_RESERVED = {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1,10)), *(f"LPT{i}" for i in range(1,10))}

class Conflict(DataError):
    pass

def _digest(data):
    return sha256(data).hexdigest()

def _hex(value):
    if type(value) is not str or not _HEX.fullmatch(value):
        raise DataError("Invalid content identifier")
    return value

def _safe(p):
    for q in (p, *p.parents):
        if q.is_symlink() or (hasattr(q, "is_junction") and q.is_junction()):
            raise DataError("Symlink or junction path refused")
        if q.name and (q.name.rstrip(" .") != q.name or q.name.split(".")[0].upper() in _RESERVED):
            raise DataError("Unsafe path alias")
    return p

def _read(p, limit):
    _safe(p)
    if not p.is_file() or p.stat().st_size > limit:
        raise DataError("Missing or oversized artifact: " + p.name)
    with p.open("rb") as f:
        b = f.read(limit + 1)
    if len(b) > limit:
        raise DataError("Artifact exceeds limit")
    return b

def _sync_dir(path):
    if os.name == "posix":
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

def _atomic(path, data):
    _safe(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".stage-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as file:
            file.write(data)
            file.flush()
            os.fsync(file.fileno())
        os.replace(tmp, path)
        _sync_dir(path.parent)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)

def _json(b):
    def pairs(xs):
        result = {}
        for k, v in xs:
            if k in result:
                raise DataError("Duplicate JSON key")
            result[k] = v
        return result
    try:
        return json.loads(b, object_pairs_hook=pairs, parse_constant=lambda x: (_ for _ in ()).throw(DataError("Nonfinite JSON")))
    except (ValueError, UnicodeError) as exc:
        raise DataError("Malformed manifest") from exc

class Project:
    def __init__(self, root):
        raw = Path(root)
        if ".." in raw.parts:
            raise DataError("Traversal refused")
        self.root = _safe(raw.absolute())
        self.root.mkdir(parents=True, exist_ok=True)
        for name in ("raw", "objects", "revisions"):
            _safe(self.root / name).mkdir(exist_ok=True)

    def _p(self, name, key=None):
        return _safe(self.root / name / _hex(key) if key is not None else self.root / name)

    @contextmanager
    def lock(self):
        path = self._p("LOCK")
        token = uuid.uuid4().hex
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError as exc:
            raise Conflict("Project locked; explicit recovery required") from exc
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(canonical({"token": token, "pid": os.getpid()}))
                f.flush()
                os.fsync(f.fileno())
            yield
        finally:
            if path.exists() and _json(_read(path, 4096)).get("token") == token:
                path.unlink()
                _sync_dir(self.root)

    def recover_lock(self, token, *, confirm_owner_stopped=False):
        if confirm_owner_stopped is not True:
            raise Conflict("Confirm owner is stopped before removing stale lock")
        path = self._p("LOCK")
        if _json(_read(path, 4096)).get("token") != token:
            raise Conflict("Lock token changed")
        path.unlink()
        _sync_dir(self.root)

    def _put(self, folder, data, limit):
        if len(data) > limit:
            raise DataError("Artifact budget exceeded")
        key = _digest(data)
        path = self._p(folder, key)
        if path.exists():
            if _read(path, limit) != data:
                raise DataError("Existing content-addressed object corrupted")
        else:
            _atomic(path, data)
        return key

    def _get(self, folder, key, limit):
        b = _read(self._p(folder, key), limit)
        if _digest(b) != key:
            raise DataError("Artifact checksum mismatch")
        return b

    def raw(self, key):
        return self._get("raw", key, RAW_LIMIT)

    def head(self):
        p = self._p("HEAD")
        if not p.exists():
            return None
        try:
            revision = _read(p, 65).decode("ascii").strip()
        except UnicodeError as exc:
            raise DataError("Malformed HEAD") from exc
        self.manifest(revision)
        return revision

    def manifest(self, revision):
        data = _json(self._get("revisions", revision, META_LIMIT))
        if type(data) is not dict or data.get("version") != 1 or type(data.get("version")) is not int:
            raise DataError("Unsupported project version")
        if set(data) != {"version","parent","datasets"} or type(data["datasets"]) is not dict:
            raise DataError("Malformed revision")
        if data["parent"] is not None:
            _hex(data["parent"])
        return data

    def _snapshot(self, dataset):
        table = dataset.table.append_column(ROW_ID, pa.array(dataset.row_ids, type=pa.string()))
        out = pa.BufferOutputStream()
        with pa.ipc.new_file(out, table.schema) as writer:
            writer.write_table(table)
        data = out.getvalue().to_pybytes()
        artifact = self._put("objects", data, MAX_BYTES + 160 * 1024**2)
        return {"artifact": artifact, "schema": dataset.schema.to_dict(), "source": dataset.source,
                "digest": dataset.digest, "values_digest": dataset.values_digest, "rows": dataset.row_count}

    def commit(self, name, dataset, *, expected_revision, raw_bytes=None, raw_hash=None, lineage=None, before_publish=None):
        if type(name) is not str or not name or len(name.encode()) > 256 or name.startswith("__aether_"):
            raise DataError("Invalid dataset label")
        if not isinstance(dataset, Dataset):
            raise DataError("Expected typed dataset")
        if raw_bytes is not None and type(raw_bytes) is not bytes:
            raise DataError("Raw content must be bytes")
        with self.lock():
            head = self.head()
            if head != expected_revision:
                raise Conflict("Expected revision does not match HEAD")
            datasets = {} if head is None else dict(self.manifest(head)["datasets"])
            if raw_bytes is not None:
                actual = self._put("raw", raw_bytes, RAW_LIMIT)
                if raw_hash is not None and raw_hash != actual:
                    raise DataError("Raw hash mismatch")
                raw_hash = actual
            elif raw_hash is not None:
                self.raw(raw_hash)
            if lineage is not None:
                encoded = canonical(lineage)
                if len(encoded) > META_LIMIT:
                    raise DataError("Lineage budget exceeded")
            entry = self._snapshot(dataset)
            entry.update(raw=raw_hash, lineage=lineage)
            datasets[name] = entry
            rev = self._put("revisions", canonical({"version":1,"parent":head,"datasets":datasets}), META_LIMIT)
            # Verification precedes publication.
            self.load(name, revision=rev)
            if before_publish is not None:
                before_publish()
            _atomic(self._p("HEAD"), (rev + "\n").encode("ascii"))
            return rev

    def load(self, name, *, revision=None):
        rev = self.head() if revision is None else revision
        if rev is None:
            raise DataError("Project has no accepted revision")
        entry = self.manifest(rev)["datasets"].get(name)
        if entry is None:
            raise DataError("Unknown dataset")
        if entry.get("raw") is not None:
            self.raw(entry["raw"])
        data = self._get("objects", entry["artifact"], MAX_BYTES + 160 * 1024**2)
        schema = DatasetSchema(**entry["schema"])
        try:
            reader = pa.ipc.open_file(pa.BufferReader(data))
            expected = schema.arrow_schema().append(pa.field(ROW_ID, pa.string()))
            if not reader.schema.equals(expected, check_metadata=True):
                raise DataError("Stored Arrow schema mismatch")
            table = reader.read_all()
            if table.num_rows > MAX_ROWS:
                raise DataError("Snapshot row budget exceeded")
            d = Dataset.from_arrow(schema, table.drop([ROW_ID]), source=entry["source"], row_ids=table[ROW_ID].to_pylist())
        except (pa.ArrowException, KeyError, TypeError) as exc:
            raise DataError("Malformed snapshot") from exc
        if d.digest != entry["digest"] or d.values_digest != entry["values_digest"] or d.row_count != entry["rows"]:
            raise DataError("Semantic snapshot mismatch")
        return d

    def lineage_ref(self,name,revision):
        entry=self.manifest(revision)["datasets"].get(name)
        if entry is None: raise DataError("Unknown lineage dataset")
        return {"revision":revision,"name":name,"digest":entry["digest"],"artifact":entry["artifact"]}

    def lineage_graph(self,name,*,revision=None,max_nodes=256):
        """Resolve exact revision/name references; never guess historical parents by digest."""
        if type(max_nodes) is not int or not 1<=max_nodes<=1024: raise DataError("Invalid lineage bound")
        rev=self.head() if revision is None else revision
        root=self.lineage_ref(name,rev); nodes={}; active=set(); complete=True
        def visit(ref):
            nonlocal complete
            if type(ref) is not dict or set(ref)!={"revision","name","digest","artifact"}: raise DataError("Malformed lineage reference")
            key=(ref["revision"],ref["name"])
            if key in active: raise DataError("Lineage cycle")
            if key in nodes:return
            if len(nodes)>=max_nodes:raise DataError("Lineage graph budget")
            if self.lineage_ref(key[1],key[0])!=ref:raise DataError("Lineage reference mismatch")
            entry=self.manifest(key[0])["datasets"][key[1]]
            if entry["raw"] is not None:self.raw(entry["raw"])
            self.load(key[1],revision=key[0])
            lineage=entry.get("lineage")
            parents=(lineage or {}).get("parent_refs",{}) if isinstance(lineage,dict) else {}
            if not isinstance(parents,dict):raise DataError("Invalid lineage parent map")
            if isinstance(lineage,dict) and any(x in lineage for x in ("plan","job","rollback_to")) and not parents:complete=False
            active.add(key)
            nodes[key]={**ref,"raw_hash":entry["raw"],"lineage":lineage}
            for p in parents.values():visit(p)
            active.remove(key)
        visit(root)
        return {"version":1,"root":root,"nodes":list(nodes.values()),"complete":complete,
                "raw_hashes":sorted({n["raw_hash"] for n in nodes.values() if n["raw_hash"] is not None})}

    def replay_lineage(self,name,*,revision=None,max_nodes=256):
        from .ingest import ImportSpec,import_bytes
        from .planner import execute
        graph=self.lineage_graph(name,revision=revision,max_nodes=max_nodes)
        if not graph["complete"]:raise DataError("Legacy lineage has no exact parent references")
        checked={};statuses=[]
        def replay(ref):
            key=(ref["revision"],ref["name"])
            if key in checked:return checked[key]
            d=self.load(key[1],revision=key[0]);entry=self.manifest(key[0])["datasets"][key[1]]
            l=entry.get("lineage") or {};parents=l.get("parent_refs",{})
            mode="normalized_snapshot"
            if parents:
                inputs={k:replay(p) for k,p in parents.items()}
                if "rollback_to" in l:expected=inputs["input"]
                else:
                    recipe=l.get("recipe",l);plan=recipe["plan"]
                    result=execute(inputs.pop("input"),plan,inputs=inputs,quality_rules=recipe.get("quality_rules",recipe.get("rules")))
                    if result.status!="ok":raise DataError("Lineage plan replay failed")
                    if l.get("plan_digest") is not None and l["plan_digest"]!=result.plan_digest:raise DataError("Lineage plan digest mismatch")
                    expected=result.dataset
                if expected.digest!=d.digest:raise DataError("Lineage semantic replay mismatch")
                mode="transformation_replay"
            elif entry["raw"] is not None and "import" in l:
                expected=import_bytes(self.raw(entry["raw"]),ImportSpec(**l["import"])).dataset
                if expected.digest!=d.digest:raise DataError("Raw lineage replay mismatch")
                mode="raw_replay"
            checked[key]=d;statuses.append({**ref,"verification":mode})
            return d
        result=replay(graph["root"])
        return {"status":"ok","digest":result.digest,"nodes":statuses,"raw_hashes":graph["raw_hashes"],
                "source_replay_complete":all(x["verification"]!="normalized_snapshot" for x in statuses)}

    def recovery_report(self):
        head=self.head();accepted=set();rev=head
        while rev is not None:
            if rev in accepted or len(accepted)>=100000:raise DataError("Invalid or oversized revision history")
            accepted.add(rev);rev=self.manifest(rev)["parent"]
        orphan=[]
        for path in self._p("revisions").iterdir():
            if _HEX.fullmatch(path.name) and path.name not in accepted:
                if len(orphan)>=10000:raise DataError("Recovery report budget")
                orphan.append(path.name)
        return {"head":head,"lock_present":self._p("LOCK").exists(),"unpublished_revisions":sorted(orphan),
                "staged_files":sorted(str(p.relative_to(self.root)) for folder in (self.root,self._p("raw"),self._p("objects"),self._p("revisions")) for p in folder.glob(".stage-*"))}
