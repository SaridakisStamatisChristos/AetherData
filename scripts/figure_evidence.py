from pathlib import Path
import sys,json
from aetherdata import Dataset,DatasetSchema,Field
from aetherdata.visualization import chart_data,render_chart
from aetherdata.contracts import canonical
from hashlib import sha256

def main():
    p=Path(sys.argv[1]);p.mkdir(parents=True,exist_ok=True)
    d=Dataset(DatasetSchema([Field("temperature","float64",unit="degC"),Field("station","utf8"),Field("time","int64",unit="s")]),[{"temperature":None if i%9==0 else 18.0+(i%17)/4,"station":["A","B","C"][i%3],"time":i} for i in range(120)],source="synthetic-figure-v1")
    entries=[]
    for kind,kwargs in [("histogram",{"field":"temperature"}),("missingness",{}),("scatter",{"field":"temperature","other":"time"})]:
        c=chart_data(d,kind,**kwargs);b=canonical(c);(p/(kind+".json")).write_bytes(b);(p/(kind+".svg")).write_bytes(render_chart(c));(p/(kind+".png")).write_bytes(render_chart(c,"png"))
        entries.append({"kind":kind,"data_sha256":sha256(b).hexdigest(),"dataset_digest":d.digest})
    (p/"figures.json").write_text(json.dumps(entries,indent=2))
    print(json.dumps(entries))
if __name__=="__main__":main()
