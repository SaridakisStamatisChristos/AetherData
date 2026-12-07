from aetherdata.gallery import run_example
import json
from hashlib import sha256
def test_gallery_report_and_expected_failure(tmp_path):
    ok=tmp_path/"ok";r=run_example("sensor",output_path=ok)
    assert r["report"]["dataset_digest"]==r["output_digest"]
    assert (ok/"chart-01.png").read_bytes().startswith(b"\x89PNG")
    for a in r["report"]["artifacts"]:assert sha256((ok/a["path"]).read_bytes()).hexdigest()==a["sha256"]
    bad=tmp_path/"bad";r=run_example("invalid",output_path=bad)
    assert r["reference_passed"] and r["output_digest"] is None
    assert r["report"]["accepted_dataset"] is False
    assert sorted(p.name for p in bad.iterdir())==["diagnostic.json","manifest.json"]
