from aetherdata.gallery import gallery,run_example
from aetherdata.planner import OP_REGISTRY

def test_gallery():
    entries=gallery()["examples"]
    assert len(entries)>=20
    used=set()
    for e in entries:
        r=run_example(e["id"])
        for n in r.get("plan") or []:used.add(n["op"])
    assert used==set(OP_REGISTRY)
