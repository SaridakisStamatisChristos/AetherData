"""Deterministic CPU benchmark; raw timings, parity assertions, no speedup claim."""
import argparse,csv,io,json,os,platform,random,statistics,time,tempfile,hashlib,tracemalloc,gc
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
from aetherdata.contracts import canonical,encode_value
from aetherdata.planner import validate_plan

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
    gc.collect()
    tracemalloc.start()
    try:
        result=fn();_,python_peak=tracemalloc.get_traced_memory()
    finally:tracemalloc.stop()
    check(result);del result
    print(json.dumps({"workload":name,"seconds":times,"median":statistics.median(times),"min":min(times),"max":max(times),"process_lifetime_peak_rss_bytes":peaks,"python_allocation_peak":python_peak,"python_allocation_note":"Separate full workload execution with tracemalloc; excluded from timings","warmups":1,"repeats":repeats,"parity":"asserted",**meta}),flush=True)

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
    def validated_arrow_import():
        table=pc.read_csv(pa.BufferReader(raw),convert_options=pc.ConvertOptions(column_types={f.name:f.arrow_type() for f in s.fields},null_values=["NA"],strings_can_be_null=True))
        rh=hashlib.sha256(raw).digest()
        source=hashlib.sha256(b"aetherdata-import-v1\0"+rh+canonical(spec.to_dict())).hexdigest()
        # Fixture contains one logical record per physical line; source mapping checked independently.
        positions=tuple((i+2,i+2) for i in range(table.num_rows))
        assert table.num_rows==N and len(positions)==N
        return Dataset.from_arrow(s,table,source=source)
    measure("csv_validated_arrow_baseline",validated_arrow_import,lambda r:assert_equal(r.digest,d.digest),repeats=args.repeats,meta={"rows":N,"columns":12,"comparison_scope":"same typed dataset, nulls, raw hash, row identities, source locations and semantic validation on this admitted fixture; not general dialect/quarantine parity"})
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
    oracle=execute(p,plan);assert oracle.status=="ok"
    shapes=validate_plan(p.schema,plan)[0]
    def validated_polars_group():
        # Independent direct Polars computation, with the same intermediate typed validation and row identities.
        base=pl.from_arrow(p.table).with_row_index("ordinal")
        filtered=base.filter(pl.col("x0")>0)
        ordinals=filtered["ordinal"].to_list();ids=tuple(p.row_ids[i] for i in ordinals)
        first=Dataset(shapes[0][4],filtered.drop("ordinal").to_dicts(),source=p.source,row_ids=ids)
        derived=filtered.with_columns((pl.col("x0")+1).alias("v"))
        second=Dataset(shapes[1][4],derived.drop("ordinal").to_dicts(),source=p.source,row_ids=ids)
        grouped=derived.group_by("g",maintain_order=True).agg(pl.col("v").sum().alias("total"),pl.col("v").count().alias("count")).to_dicts()
        opid=hashlib.sha256(b"aetherdata-reshape-v1\0"+canonical([second.digest,"group_by",plan[-1]["params"]])).hexdigest()
        row_ids=[hashlib.sha256(b"aetherdata-group-row-v1\0"+canonical([opid,[encode_value(r["g"],p.schema["g"]).hex()]])).hexdigest() for r in grouped]
        return Dataset(shapes[2][4],grouped,source=opid,row_ids=row_ids)
    measure("filter_derive_group_validated_polars_baseline",validated_polars_group,lambda r:assert_equal(r.digest,oracle.dataset.digest),repeats=args.repeats,meta={"rows":N,"groups":100,"comparison_scope":"same fixture intermediate typed validation, row IDs, grouping order, final semantic digest; excludes generic plan diagnostics and cancellation"} )
    del p,f,oracle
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
    oracle=execute(left,joinplan,inputs={"right":right});assert oracle.status=="ok"
    schema=oracle.dataset.schema
    def validated_scalar_join():
        lookup={r["k"]:(i,r["label"]) for i,r in enumerate(right.rows())}
        assert len(lookup)==right.row_count and left.row_count<=2_000_000
        opid=hashlib.sha256(b"aetherdata-join-v1\0"+canonical([left.digest,right.digest,joinplan[0]["params"]])).hexdigest()
        rows=[];ids=[]
        for i,row in enumerate(left.rows()):
            match=lookup.get(row["k"]);j,label=match if match is not None else (None,None)
            rows.append({**row,"rk":row["k"] if match is not None else None,"label":label})
            ids.append(hashlib.sha256(b"aetherdata-join-row-v1\0"+canonical([opid,left.row_ids[i],right.row_ids[j] if j is not None else None])).hexdigest())
        return Dataset(schema,rows,source=opid,row_ids=ids)
    measure("many_to_one_validated_scalar_baseline",validated_scalar_join,lambda r:assert_equal(r.digest,oracle.dataset.digest),repeats=args.repeats,meta={"rows":N,"dimension_rows":K,"comparison_scope":"same fixture m:1 cardinality, exact ordered values and child IDs, checked typed output; excludes general join preflight and diagnostics"})
    del left,right,oracle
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
        preview=archive()
        # Actual temporary artifact byte size is recorded independently of timing.
        measure("research_bundle_replay",archive,lambda r:assert_equal(r[0]["output_digest"],d.digest),repeats=args.repeats,meta={"rows":d.row_count,"input_digest":d.digest,"baseline":"normalized replay and independent SHA-256 checks","archive_bytes":preview[1]})
def rat(x):return Fraction(int(x["numerator"]),int(x["denominator"]))
def assert_equal(a,b):assert a==b
if __name__=="__main__":main()
