"""Hash-checked bounded research archives and deterministic replay."""
import io,os,stat,tempfile,zipfile,platform,re
from pathlib import Path
from hashlib import sha256
from .contracts import DataError,canonical
from .storage import _safe,_read,_json,_sync_dir,META_LIMIT,RAW_LIMIT
from .exports import export_bytes,read_bytes
from .ingest import ImportSpec,import_bytes
from .planner import execute
from .foundation import versions
from .reports import report_artifacts

BUNDLE_LIMIT=1024**3
MAX_MEMBERS=128

def _dataset(artifacts,prefix,d):
    b,m=export_bytes(d,"arrow")
    artifacts[prefix+".arrow"]=b;artifacts[prefix+".json"]=canonical(m)

def write_bundle(dataset,path,*,plan,inputs=None,quality_rules=None,raw=None,import_spec=None,confirm_raw=False,charts=None,raw_sha256=None):
    if raw is not None and (confirm_raw is not True or type(raw) is not bytes or len(raw)>RAW_LIMIT or import_spec is None):raise DataError("Explicit private raw inclusion and import spec required")
    if raw is not None:
        actual=sha256(raw).hexdigest()
        if raw_sha256 is not None and actual!=raw_sha256:raise DataError("Raw source hash mismatch")
        raw_sha256=actual
    if raw_sha256 is not None and (type(raw_sha256) is not str or not re.fullmatch(r"[a-f0-9]{64}",raw_sha256)):raise DataError("Invalid raw source hash")
    if import_spec is not None:
        spec=import_spec if isinstance(import_spec,ImportSpec) else ImportSpec(**import_spec)
        import_spec=spec.to_dict()
        if raw is not None and import_bytes(raw,spec).dataset.digest!=dataset.digest:raise DataError("Raw replay does not equal normalized input")
    extra=inputs or {}
    if type(extra) is not dict or len(extra)>16:raise DataError("Input bound")
    r=execute(dataset,plan,inputs=extra,quality_rules=quality_rules)
    if r.status!="ok":raise DataError("Only accepted transformation results may be archived: "+r.status)
    artifacts={}
    _dataset(artifacts,"input",dataset);_dataset(artifacts,"output",r.dataset)
    input_map={}
    for i,(k,d) in enumerate(sorted(extra.items())):
        prefix=f"extra-{i:02d}";input_map[k]=prefix;_dataset(artifacts,prefix,d)
    if raw is not None:artifacts["raw.bin"]=raw
    report=report_artifacts(r.dataset,rules=[],charts=charts,lineage={"input":dataset.digest,"plan":plan,"diagnostics":r.diagnostics})
    # Normalized output already archived; avoid duplicate large artifacts.
    artifacts.update({"report-"+k:v for k,v in report.items() if not k.startswith("dataset.")})
    recipe={"plan":plan,"quality_rules":quality_rules,"extra":input_map,"import_spec":import_spec,"raw_included":raw is not None,"raw_sha256":raw_sha256,"raw_required_for_source_replay":import_spec is not None and raw is None,"input_digest":dataset.digest,"output_digest":r.dataset.digest,"plan_digest":r.plan_digest}
    artifacts["recipe.json"]=canonical(recipe)
    artifacts["environment.json"]=canonical({"python":platform.python_version(),"platform":platform.platform(),"dependencies":versions()})
    m={"version":1,"kind":"aetherdata-research","members":[{"name":n,"size":len(b),"sha256":sha256(b).hexdigest()} for n,b in sorted(artifacts.items())]}
    artifacts["manifest.json"]=canonical(m)
    if len(artifacts)>MAX_MEMBERS or sum(map(len,artifacts.values()))>BUNDLE_LIMIT:raise DataError("Bundle resource budget")
    rawpath=Path(path)
    if ".." in rawpath.parts:raise DataError("Traversal refused")
    p=_safe(rawpath.absolute())
    if p.exists():raise DataError("Bundle destination exists")
    p.parent.mkdir(parents=True,exist_ok=True)
    fd,tmp=tempfile.mkstemp(prefix=".bundle-",dir=p.parent);os.close(fd);tmp=Path(tmp)
    try:
        with zipfile.ZipFile(tmp,"w",compression=zipfile.ZIP_STORED) as z:
            for n,b in sorted(artifacts.items()):
                info=zipfile.ZipInfo(n,date_time=(1980,1,1,0,0,0));info.external_attr=0o600<<16;z.writestr(info,b)
        evidence=replay_bundle(tmp)
        if evidence["output_digest"]!=r.dataset.digest:raise DataError("Archive replay mismatch")
        with tmp.open("r+b") as stream:
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp,p);_sync_dir(p.parent)
    finally:tmp.unlink(missing_ok=True)
    return {"status":"ok","path":str(p),"manifest_sha256":sha256(artifacts["manifest.json"]).hexdigest(),**evidence}

def _load(path):
    raw=Path(path)
    if ".." in raw.parts:raise DataError("Traversal refused")
    p=_safe(raw.absolute())
    if not p.is_file() or p.stat().st_size>BUNDLE_LIMIT+2*1024**2:raise DataError("Archive size limit")
    try:
        with zipfile.ZipFile(p) as z:
            infos=z.infolist();names=[i.filename for i in infos]
            if len(names)>MAX_MEMBERS or len(set(names))!=len(names) or "manifest.json" not in names:raise DataError("Invalid archive membership")
            if sum(i.file_size for i in infos)>BUNDLE_LIMIT:raise DataError("Expanded archive budget")
            for i in infos:
                if i.filename in {"",".",".."} or any(x in i.filename for x in ["/","\\",":","\x00"]) or i.is_dir() or stat.S_ISLNK(i.external_attr>>16) or i.flag_bits&1 or i.compress_type!=zipfile.ZIP_STORED:
                    raise DataError("Unsafe or unsupported archive member")
            def read(n,limit):
                i=z.getinfo(n)
                if i.file_size>limit:raise DataError("Archive member size limit")
                with z.open(i) as s:b=s.read(limit+1)
                if len(b)!=i.file_size or len(b)>limit:raise DataError("Archive size mismatch")
                return b
            manifest=_json(read("manifest.json",META_LIMIT))
            if type(manifest) is not dict or set(manifest)!={"version","kind","members"} or type(manifest["version"]) is not int or manifest["version"]!=1 or manifest["kind"]!="aetherdata-research":raise DataError("Unknown archive version")
            members=manifest["members"]
            if type(members) is not list or sorted(x["name"] for x in members)!=sorted(n for n in names if n!="manifest.json"):raise DataError("Unexpected or missing archive members")
            files={}
            for a in members:
                if type(a) is not dict or set(a)!={"name","size","sha256"}:raise DataError("Malformed artifact declaration")
                b=read(a["name"],META_LIMIT if a["name"].endswith(".json") else BUNDLE_LIMIT)
                if len(b)!=a["size"] or sha256(b).hexdigest()!=a["sha256"]:raise DataError("Archive hash mismatch")
                files[a["name"]]=b
            _check_members(files)
            return files
    except (zipfile.BadZipFile,RuntimeError,KeyError,TypeError) as e:raise DataError("Invalid archive") from e

def _check_members(files):
    """The recipe and report schema, not a mutable manifest, define membership."""
    recipe=_json(files["recipe.json"])
    extra=recipe.get("extra")
    if type(extra) is not dict or len(extra)>16 or any(type(k) is not str or not k or k=="input" for k in extra):
        raise DataError("Invalid archive inputs")
    if sorted(extra.values())!=[f"extra-{i:02d}" for i in range(len(extra))]:
        raise DataError("Invalid archive input prefixes")
    if type(recipe.get("raw_included")) is not bool:
        raise DataError("Invalid raw inclusion flag")
    required={"recipe.json","environment.json","input.arrow","input.json","output.arrow","output.json",
              "report-report.json","report-report.html","report-profile.json","report-quality.json","report-dictionary.json"}
    for prefix in extra.values(): required.update({prefix+".arrow",prefix+".json"})
    if recipe["raw_included"]: required.add("raw.bin")
    report=_json(files["report-report.json"])
    charts=report.get("charts")
    if type(charts) is not list or len(charts)>12: raise DataError("Invalid report charts")
    for i,c in enumerate(charts,1):
        prefix=f"chart-{i:02d}"
        if type(c) is not dict or c.get("source")!=prefix+".json": raise DataError("Invalid chart reference")
        required.update("report-"+prefix+ext for ext in (".json",".csv",".svg",".png"))
        if sha256(files["report-"+prefix+".json"]).hexdigest()!=c.get("sha256"): raise DataError("Chart source mismatch")
    if set(files)!=required: raise DataError("Unexpected or missing archive members")

def replay_bundle(path):
    files=_load(path);recipe=_json(files["recipe.json"]);env=_json(files["environment.json"])
    if env.get("dependencies")!=versions():raise DataError("Recorded dependency versions differ; explicit migration required")
    required={"plan","quality_rules","extra","import_spec","raw_included","raw_required_for_source_replay","input_digest","output_digest","plan_digest"}
    if not required<=set(recipe) or set(recipe)-required-{"raw_sha256"}:raise DataError("Unknown replay recipe")
    raw_hash=recipe.get("raw_sha256")
    if raw_hash is not None and (type(raw_hash) is not str or not re.fullmatch(r"[a-f0-9]{64}",raw_hash)):raise DataError("Invalid source hash")
    def d(prefix):return read_bytes(files[prefix+".arrow"],_json(files[prefix+".json"]))
    original=d("input");expected=d("output")
    if original.digest!=recipe["input_digest"] or expected.digest!=recipe["output_digest"]:raise DataError("Recipe semantic mismatch")
    if recipe["raw_included"]:
        if raw_hash is not None and sha256(files["raw.bin"]).hexdigest()!=raw_hash:raise DataError("Raw source hash mismatch")
        rebuilt=import_bytes(files["raw.bin"],ImportSpec(**recipe["import_spec"])).dataset
        if rebuilt.digest!=original.digest:raise DataError("Raw replay semantic mismatch")
        source_status="verified"
    elif recipe["raw_required_for_source_replay"]:source_status="external_raw_required"
    else:source_status="not_supplied_normalized_replay_only"
    if bool(recipe["raw_included"])!=("raw.bin" in files):raise DataError("Raw membership mismatch")
    extra={k:d(v) for k,v in recipe["extra"].items()}
    r=execute(original,recipe["plan"],inputs=extra,quality_rules=recipe["quality_rules"])
    if r.status!="ok" or r.dataset.digest!=expected.digest or r.plan_digest!=recipe["plan_digest"]:raise DataError("Replay did not reproduce accepted semantic identity")
    return {"status":"ok","normalized_replay":"verified","source_replay":source_status,"raw_sha256":raw_hash,"input_digest":original.digest,"output_digest":expected.digest,"verified_members":len(files)}
