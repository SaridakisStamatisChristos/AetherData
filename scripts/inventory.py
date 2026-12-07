"""Platform-resolved dependency inventory and file-level license evidence."""
import importlib.metadata as md
from hashlib import sha256
from pathlib import Path
import json,platform,sys
def main():
    rows=[]
    for d in sorted(md.distributions(),key=lambda d:(d.metadata.get("Name") or "").lower()):
        files=[]
        for f in d.files or []:
            if any(k in f.name.lower() for k in ("license","licence","notice","copying")):
                p=Path(d.locate_file(f))
                if p.is_file():files.append({"path":str(f),"sha256":sha256(p.read_bytes()).hexdigest()})
        license=d.metadata.get("License-Expression") or d.metadata.get("License")
        classifiers=[x for x in d.metadata.get_all("Classifier",[]) if x.startswith("License ::")]
        rows.append({"name":d.metadata.get("Name"),"version":d.version,"license_metadata":license,"license_classifiers":classifiers,"notice_files":files,"review_required":not bool(license or classifiers or files)})
    print(json.dumps({"format":"aetherdata-installed-inventory-v1","python":sys.version,"platform":platform.platform(),"packages":rows},indent=2,ensure_ascii=True))
if __name__=="__main__":main()
