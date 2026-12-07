"""Transport actual small evidence files through the observed CI log."""
import base64, hashlib, sys
from pathlib import Path
p=Path(sys.argv[1])
for name in ("workbench.png","pipeline.png","histogram.svg","missingness.svg","scatter.svg","figures.json","browser.json","benchmarks.jsonl"):
    path=p/name
    if not path.is_file(): continue
    raw=path.read_bytes()
    if len(raw)>1500000: raise ValueError("Evidence transport limit")
    encoded=base64.b64encode(raw).decode("ascii")
    print("AETHER_VISUAL_BEGIN",name,len(raw),hashlib.sha256(raw).hexdigest())
    for i in range(0,len(encoded),4000): print("AETHER_VISUAL_CHUNK",name,encoded[i:i+4000])
    print("AETHER_VISUAL_END",name)
