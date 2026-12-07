"""Native F5 qualification: fresh wheelhouse installation and guarded runtime."""
import argparse, hashlib, json, os, platform, shutil, subprocess, sys
import venv
from pathlib import Path
import xml.etree.ElementTree as ET

ROOT=Path(__file__).resolve().parents[1]
OUT=ROOT/"qualification-evidence"
VENV=ROOT/".qualification-venv"
WH=ROOT/"wheelhouse"
PY=VENV/("Scripts/python.exe" if os.name=="nt" else "bin/python")
OUT.mkdir(exist_ok=True)
commands=[]

def run(args, *, env=None, capture=None, cwd=ROOT):
    args=list(map(str,args));commands.append(args)
    print("QUALIFY",json.dumps(args),flush=True)
    (OUT/"commands.json").write_text(json.dumps(commands,indent=2),encoding="utf-8")
    if capture:
        p=subprocess.run(args,env=env,cwd=cwd,stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
        (OUT/capture).write_bytes(p.stdout)
        print(p.stdout.decode("utf-8",errors="replace"),flush=True)
        p.check_returncode()
        return p.stdout
    subprocess.run(args,env=env,cwd=cwd,check=True)

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--acquire-only",action="store_true")
    parser.add_argument("--runtime-only",action="store_true")
    a=parser.parse_args()
    sha=subprocess.check_output(["git","rev-parse","HEAD"],cwd=ROOT,text=True).strip()
    if os.environ.get("GITHUB_SHA") and sha!=os.environ["GITHUB_SHA"]:raise RuntimeError("Unexpected candidate SHA")
    (OUT/"candidate.json").write_text(json.dumps({"sha":sha,"python":sys.version,"platform":platform.platform(),"machine":platform.machine(),"runner":os.environ.get("RUNNER_OS")},indent=2),encoding="utf-8")
    if not a.runtime_only:
        wheels=list((ROOT/"dist").glob("aetherdata-*.whl"))
        if len(wheels)!=1:raise RuntimeError("Expected exactly one application wheel")
        wheel=wheels[0];WH.mkdir(exist_ok=True)
        run([sys.executable,"-m","pip","download","--only-binary=:all:","--dest",WH,"-c",ROOT/"constraints.txt",wheel,"pytest==8.3.5","playwright==1.51.0"],capture="acquisition.log")
        if VENV.exists():raise RuntimeError("Fresh qualification venv required")
        venv.EnvBuilder(with_pip=True).create(VENV)
        run([PY,"-m","pip","install","--no-index","--find-links",WH,wheel,"pytest==8.3.5","playwright==1.51.0"],capture="installation.log")
        run([PY,"-m","playwright","install",*(["--with-deps"] if sys.platform=="linux" else []),"chromium"],capture="browser-acquisition.log")
        shutil.copy2(wheel,OUT/wheel.name)
        (OUT/"wheelhouse.json").write_text(json.dumps([{"name":p.name,"sha256":hashlib.sha256(p.read_bytes()).hexdigest()} for p in sorted(WH.glob("*.whl"))],indent=2),encoding="utf-8")
    if a.acquire_only:return
    env={**os.environ,"PYTHONPATH":str(ROOT/"scripts/offline_guard"),"AETHER_QUALIFY_OFFLINE":"1","PIP_NO_INDEX":"1","PYTHONUTF8":"1","POLARS_MAX_THREADS":"2","OMP_NUM_THREADS":"1","OPENBLAS_NUM_THREADS":"1"}
    run([PY,ROOT/"scripts/check_offline.py"],env=env,capture="installed-import.log")
    run([PY,"-m","pip","check"],env=env,capture="pip-check.log")
    run([PY,"-m","pip","freeze"],env=env,capture="dependencies.txt")
    run([PY,ROOT/"scripts/inventory.py"],env=env,capture="inventory.json")
    run([PY,"-m","aetherdata.cli","doctor","--json"],env=env,capture="doctor.json")
    run([PY,"-m","pytest","-q","--junitxml",OUT/"tests.xml"],env=env,capture="pytest.log")
    doc=ET.parse(OUT/"tests.xml").getroot()
    suites=[doc] if doc.tag=="testsuite" else list(doc.findall("testsuite"))
    totals={key:sum(int(s.attrib.get(key,"0")) for s in suites) for key in ("tests","failures","errors","skipped")}
    assert totals["tests"]>0 and not any(totals[k] for k in ("failures","errors","skipped")),totals
    entries=json.loads(run([PY,"-m","aetherdata.cli","gallery","--json"],env=env,capture="gallery.json"))["examples"]
    results=[]
    (OUT/"gallery-artifacts").mkdir(exist_ok=True)
    for e in entries:
        raw=run([PY,"-m","aetherdata.cli","gallery","--example",e["id"],"--output",OUT/"gallery-artifacts"/e["id"],"--json"],env=env,capture="gallery-last.json")
        results.append(json.loads(raw))
    (OUT/"gallery-results.json").write_text(json.dumps(results,indent=2),encoding="utf-8")
    run([PY,ROOT/"scripts/browser_smoke.py",OUT],env=env,capture="browser.json")
    run([PY,ROOT/"scripts/figure_evidence.py",OUT],env=env,capture="figures.log")
    (OUT/"summary.json").write_text(json.dumps({"status":"passed","sha":sha,**totals,"gallery_examples":len(entries),"offline_scope":"Python socket audit guard, browser route guard; not OS-level air gap"},indent=2),encoding="utf-8")
    print("NATIVE_QUALIFICATION_PASSED",sha,totals,len(entries),flush=True)

if __name__=="__main__":
    try:main()
    finally:
        manifest={p.relative_to(OUT).as_posix():{"sha256":hashlib.sha256(p.read_bytes()).hexdigest(),"bytes":p.stat().st_size} for p in sorted(OUT.rglob("*")) if p.is_file() and p.name!="artifact-hashes.json"}
        (OUT/"artifact-hashes.json").write_text(json.dumps(manifest,indent=2),encoding="utf-8")
        print("NATIVE_EVIDENCE_HASHES",json.dumps(manifest,sort_keys=True),flush=True)
