import json
import subprocess
import sys
from aetherdata import DatasetSchema, Field, ImportSpec, import_dataset, execute, Project

def call(*args,check=True):
    return subprocess.run([sys.executable,"-m","aetherdata.cli",*map(str,args)],capture_output=True,text=True,check=check)

def test_sdk_cli_parity(tmp_path):
    root=tmp_path/"project with space é"
    source=tmp_path/"source.csv"
    source.write_text("x,keep\n001,true\n002,false\n",encoding="utf-8")
    schema=DatasetSchema([Field("x","utf8"),Field("keep","bool")])
    spec=ImportSpec("csv",schema)
    settings=tmp_path/"import.json"
    settings.write_text(json.dumps(spec.to_dict()),encoding="utf-8")
    result=json.loads(call("import",source,"--spec",settings,"--output",root).stdout)
    d=import_dataset(source,spec).dataset
    assert result["digest"]==d.digest
    plan=[{"op":"filter","params":{"predicate":{"op":"field","name":"keep"}}}]
    pp=tmp_path/"plan.json"; pp.write_text(json.dumps(plan))
    r=json.loads(call("run",root,"--plan",pp,"--dataset","observations","--output-dataset","filtered","--expected-revision",result["revision"]).stdout)
    assert r["digest"]==execute(d,plan).dataset.digest
    assert list(Project(root).load("filtered").rows())==[{"x":"001","keep":True}]
    assert call("run",root,"--plan",pp,"--dataset","observations","--output-dataset","filtered","--expected-revision",result["revision"],check=False).returncode==4
