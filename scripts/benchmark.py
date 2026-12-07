"""Deterministic CPU benchmark; raw timings, parity assertions, no speedup claim."""
import argparse,csv,io,json,os,platform,random,statistics,time,tempfile,hashlib
from datetime import datetime,timedelta,timezone
from fractions import Fraction
from pathlib import Path
from collections import Counter
import pyarrow as pa
import pyarrow.csv as pc
import polars as pl
import numpy as np
from aetherdata import Dataset,DatasetSchema,Field,ImportSpec,import_bytes,profile,execute
from aetherdata.exports import export_bytes,read_bytes
from aetherdata.bundle import write_bundle,replay_bundle
from aetherdata.reports import report_artifacts
from aetherdata.foundation import versions

def rss():
    try:
        import resource
        x=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return x if platform.system()=="Darwin" else x*1024
    except ImportError:return None

def measure(name,fn,check,*,repeats,meta):
    warm=fn();check(warm);del warm
    times=[];peaks=[]
    for _ in range(repeats):
        start=time.perf_counter();result=fn();times.append(time.perf_counter()-start)
        check(result);del result;peaks.append(rss())
    print(json.dumps({"workload":name,"seconds":times,"median":statistics.median(times),"min":min(times),"max":max(times),"process_lifetime_peak_rss_bytes":peaks,"python_allocation_peak":None,"python_allocation_note":"Not measured; process RSS is separate","warmups":1,"repeats":repeats,"parity":"asserted",**meta}),flush=True)

def main():
    parser=argparse.ArgumentParser();parser.add_argument("--scale",type=float,default=1);parser.add_argument("--repeats",type=int,default=3);args=parser.parse_args()
    if not 0<args.scale<=1 or args.repeats<3:raise ValueError("Invalid benchmark settings")
    n=lambda x:max(20,int(x*args.scale));rng=random.Random(42)
    print(json.dumps({"environment":{"platform":platform.platform(),"processor":platform.processor(),"cpu_count":os.cpu_count(),"python":platform.python_version(),"dependencies":versions(),"thread_settings":{k:os.environ.get(k) for k in ["POLARS_MAX_THREADS","OPENBLAS_NUM_THREADS","OMP_NUM_THREADS"]},"seed":42,"scale":args.scale,"rss_semantics":"process lifetime high water, not per-operation memory or hard cap"}}),flush=True)
    names=[f"x{i}" for i in range(10)]+["g","label"]
    fields=[Field(x,"int64",unit="1") for x in names[:10]]+[Field("g","utf8"),Field("label","utf8")]
    s=DatasetSchema(fields);N=n(100000);stream=io.StringIO(newline="");w=csv.writer(stream);w.writerow(names)
    for i in range(N):
        vals=[str(rng.randrange(-1000,1001)) if rng.random()>=.05 else "NA" for _ in range(10)]+[f"g{i%100}","NA" if rng.random()<.05 else "synthetic, label"]
        w.writerow(vals)
    raw=stream.getvalue().encode();spec=ImportSpec("csv",s,null_tokens=["NA"])
    reference=pc.read_csv(pa.BufferReader(raw),convert_options=pc.ConvertOptions(column_types={f.name:f.arrow_type() for f in s.fields},null_values=["NA"],strings_can_be_null=True))
    d=import_bytes(raw,spec).dataset
    assert d.table.equals(reference)
    measure("csv_import",lambda:import_bytes(raw,spec).dataset,lambda r:assert_equal(r.digest,d.digest),repeats=args.repeats,meta={"rows":N,"columns":12,"input_sha256":hashlib.sha256(raw).hexdigest(),"output_digest":d.digest,"baseline":"independent PyArrow typed parse; compare exact Arrow values/nulls"})
    measure("csv_direct_arrow",lambda:pc.read_csv(pa.BufferReader(raw),convert_options=pc.ConvertOptions(column_types={f.name:f.arrow_type() for f in s.fields},null_values=["NA"],strings_can_be_null=True)),lambda r:assert_equal(r.equals(reference),True),repeats=args.repeats,meta={"rows":N,"columns":12,"comparison_scope":"parser only; excludes semantic IDs, raw provenance, validation; no equivalent speedup claim"})
    N=n(250000)
    p=Dataset(s,({**{x:(None if rng.random()<.05 else rng.randrange(-1000,1001)) for x in names[:10]},"g":f"g{i%100}","label":"synthetic"} for i in range(N)),source="bench-profile")
    # Independent NumPy integer counts/sums/quantiles (small magnitudes avoid overflow).
    truth={}
    for f in names[:10]:
        vals=[v for v in p.table[f].to_pylist() if v is not None];a=np.array(vals,dtype=np.int64)
        truth[f]=(len(vals),int(a.sum()),float(np.mean(a)),float(np.var(a,ddof=1)),np.quantile(a,[.25,.5,.75]).tolist())
    def check_profile(r):
        for c in r["columns"][:10]:
            cnt,total,mean,var,q=truth[c["field"]];assert c["observed"]==cnt and c["missing"]==N-cnt
            assert rat(c["sum"])==total and np.isclose(float(rat(c["mean"])),mean,rtol=1e-10,atol=1e-10)
            assert np.isclose(float(rat(c["sample_variance"])),var,rtol=1e-10,atol=1e-10)
            assert np.allclose([float(rat(c["quantiles"][k])) for k in ["1/4","1/2","3/4"]],q,rtol=1e-10,atol=1e-10)
    measure("profile",lambda:profile(p,correlations=["x0","x1"]),check_profile,repeats=args.repeats,meta={"rows":N,"columns":12,"correlation_fields":["x0","x1"],"input_digest":p.digest,"baseline":"independent NumPy counts/sums/variance/quantiles, subset not timed as equivalent"})
    f=pl.from_arrow(p.table)
    expected=f.filter(pl.col("x0")>0).with_columns((pl.col("x0")+1).alias("v")).group_by("g",maintain_order=True).agg(pl.col("v").sum().alias("total"),pl.col("v").count().alias("count")).to_dicts()
    plan=[{"op":"filter","params":{"predicate":{"op":"gt","left":{"op":"field","name":"x0"},"right":{"op":"literal","dtype":"int64","value":0,"unit":"1"}}}},{"op":"derive","params":{"name":"v","expression":{"op":"add","left":{"op":"field","name":"x0"},"right":{"op":"literal","dtype":"int64","value":1,"unit":"1"}}}},{"op":"group_by","params":{"keys":["g"],"null_group":"separate","aggregates":[{"op":"sum","field":"v","name":"total","semantics":"total"},{"op":"count_nonnull","field":"v","name":"count"}]}}]
    def check_group(r):assert r.status=="ok" and list(r.dataset.rows())==expected
    measure("filter_derive_group",lambda:execute(p,plan),check_group,repeats=args.repeats,meta={"rows":N,"groups":100,"input_digest":p.digest,"baseline":"direct Polars value/order/count parity; excludes provenance and checked storage"})
    del p,f
    N=n(200000);K=n(10000);s1=DatasetSchema([Field("k","int64"),Field("v","int64")])
    left=Dataset(s1,({"k":K if i%50==0 else i%K,"v":i} for i in range(N)),source="fact")
    right=Dataset(DatasetSchema([Field("k","int64"),Field("label","int64")]),({"k":i,"label":i*2} for i in range(K)),source="dimension")
    joinplan=[{"op":"join","inputs":["input","right"],"params":{"left_keys":["k"],"right_keys":["k"],"how":"left","cardinality":"m:1","right_names":{"k":"rk"}}}]
    def check_join(r):
        assert r.status=="ok" and r.dataset.row_count==N
        for i,row in enumerate(r.dataset.rows()):
            k=K if i%50==0 else i%K
            assert row["v"]==i and row["k"]==k and row["label"]==(None if k==K else k*2)
    measure("many_to_one_join",lambda:execute(left,joinplan,inputs={"right":right}),check_join,repeats=args.repeats,meta={"rows":N,"dimension_rows":K,"input_digests":[left.digest,right.digest],"baseline":"independent key arithmetic and full ordinal comparison"})
    del left,right
    N=n(100000);ts=DatasetSchema([Field("entity","int64"),Field("t","timestamp_us",timezone="UTC"),Field("v","int64",unit="1",role="extensive")],time_axis="t");epoch=datetime(2025,1,1,tzinfo=timezone.utc)
    t=Dataset(ts,({"entity":i%10,"t":epoch+timedelta(minutes=(i//10)*2+(i//1000)*5),"v":1} for i in range(N)),source="time")
    bins=Counter((i%10,((i//10)*2+(i//1000)*5)//30) for i in range(N))
    tp=[{"op":"resample","params":{"time":"t","groups":["entity"],"interval":"fixed_us","step":1800000000,"anchor":epoch.isoformat(),"aggregates":[{"op":"sum","field":"v","name":"total","semantics":"counted measurements"}],"closed":"left","label":"left","missing":"drop"}}]
    def check_time(r):
        assert r.status=="ok" and sum(x["total"] for x in r.dataset.rows())==N
        assert {(x["entity"],int((x["t"]-epoch).total_seconds())//1800):x["total"] for x in r.dataset.rows()}==bins
    measure("utc_resample",lambda:execute(t,tp),check_time,repeats=args.repeats,meta={"rows":N,"entities":10,"input_digest":t.digest,"baseline":"independent integer interval enumeration"})
    def roundtrip():
        b,m=export_bytes(d,"parquet");return read_bytes(b,m),len(b)
    measure("parquet_roundtrip",roundtrip,lambda r:assert_equal(r[0].digest,d.digest),repeats=args.repeats,meta={"rows":d.row_count,"input_digest":d.digest,"parquet_bytes":len(export_bytes(d,"parquet")[0]),"baseline":"exact semantic hash, PyArrow file reader"})
    # Report/bundle use the same mixed dataset but explicitly bounded chart correlations.
    # Record actual sizes, not a claim about hardware limits.
    with tempfile.TemporaryDirectory() as tmp:
        index=0
        def archive():
            nonlocal index
            index+=1;path=Path(tmp)/f"{index}.zip"
            r=write_bundle(d,path,plan=[{"op":"select","params":{"fields":list(d.schema.names)}}])
            result=replay_bundle(path);size=path.stat().st_size;path.unlink();return result,size
        measure("research_bundle_replay",archive,lambda r:assert_equal(r[0]["output_digest"],d.digest),repeats=args.repeats,meta={"rows":d.row_count,"input_digest":d.digest,"baseline":"normalized replay and independent SHA-256 checks"})
def rat(x):return Fraction(int(x["numerator"]),int(x["denominator"]))
def assert_equal(a,b):assert a==b
if __name__=="__main__":main()
