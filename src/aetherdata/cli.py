import argparse
import json
import sys
from pathlib import Path
from .foundation import doctor, capabilities
from .contracts import DataError
from .storage import Project, Conflict, _read, _json
from .ingest import ImportSpec, import_dataset
from .planner import execute, validate_plan, execute_and_commit
from .profile import profile
from .quality import validate_quality
from .catalog import catalog, compare
from .exports import export_dataset, read_export
from .envelope import write_envelope, read_envelope

def _file(path):
    return _json(_read(Path(path).absolute(),16*1024**2))

def _summary(d):
    return {"status":"ok","rows":d.row_count,"schema":d.schema.to_dict(),
            "digest":d.digest,"values_digest":d.values_digest}

def main(argv=None):
    parser=argparse.ArgumentParser(prog="aetherdata")
    sub=parser.add_subparsers(dest="command",required=True)
    for name in ("doctor","capabilities"):
        sub.add_parser(name).add_argument("--json",action="store_true")
    imp=sub.add_parser("import")
    imp.add_argument("source"); imp.add_argument("--spec",required=True); imp.add_argument("--output",required=True)
    imp.add_argument("--dataset",default="observations"); imp.add_argument("--expected-revision")
    ins=sub.add_parser("inspect"); ins.add_argument("project"); ins.add_argument("--dataset",required=True); ins.add_argument("--revision")
    val=sub.add_parser("validate"); val.add_argument("project"); val.add_argument("--dataset",required=True); val.add_argument("--rules")
    plan=sub.add_parser("plan"); plan.add_argument("action",choices=["validate"]); plan.add_argument("plan")
    plan.add_argument("--project",required=True); plan.add_argument("--dataset",required=True)
    run=sub.add_parser("run"); run.add_argument("project"); run.add_argument("--plan",required=True)
    run.add_argument("--dataset",required=True); run.add_argument("--output-dataset",required=True)
    run.add_argument("--expected-revision",required=True); run.add_argument("--input",action="append",default=[]); run.add_argument("--quality-rules")
    prof=sub.add_parser("profile"); prof.add_argument("project"); prof.add_argument("--dataset",required=True); prof.add_argument("--bins",type=int,default=10)
    cat=sub.add_parser("catalog"); cat.add_argument("project"); cat.add_argument("--query",default=""); cat.add_argument("--offset",type=int,default=0)
    cmp=sub.add_parser("compare"); cmp.add_argument("project"); cmp.add_argument("--dataset",required=True); cmp.add_argument("--left",required=True); cmp.add_argument("--right",required=True); cmp.add_argument("--alignment",choices=["ordinal","key"],required=True); cmp.add_argument("--keys",nargs="+"); cmp.add_argument("--output")
    ex=sub.add_parser("export"); ex.add_argument("project"); ex.add_argument("output"); ex.add_argument("--dataset",required=True); ex.add_argument("--format",required=True,choices=["arrow","parquet","csv","tsv","jsonl"]); ex.add_argument("--spreadsheet",action="store_true")
    rd=sub.add_parser("read-export"); rd.add_argument("path")
    env=sub.add_parser("envelope"); env.add_argument("project"); env.add_argument("output"); env.add_argument("--dataset",required=True)
    ev=sub.add_parser("read-envelope"); ev.add_argument("path")
    for p in (imp,ins,val,plan,run,prof,cat,cmp,ex,rd,env,ev): p.add_argument("--json",action="store_true")
    server=sub.add_parser("serve"); server.add_argument("project"); server.add_argument("--port",type=int,default=8765)
    gal=sub.add_parser("gallery"); gal.add_argument("--example"); gal.add_argument("--output"); gal.add_argument("--json",action="store_true")
    report=sub.add_parser("report"); report.add_argument("project"); report.add_argument("output"); report.add_argument("--dataset",required=True); report.add_argument("--rules"); report.add_argument("--charts"); report.add_argument("--previous"); report.add_argument("--json",action="store_true")
    bun=sub.add_parser("bundle"); bun.add_argument("project"); bun.add_argument("output"); bun.add_argument("--dataset",required=True); bun.add_argument("--plan"); bun.add_argument("--include-raw",action="store_true"); bun.add_argument("--confirm-private-data",action="store_true"); bun.add_argument("--json",action="store_true")
    replay=sub.add_parser("replay"); replay.add_argument("bundle"); replay.add_argument("--json",action="store_true")
    lin=sub.add_parser("lineage"); lin.add_argument("project"); lin.add_argument("--dataset",required=True); lin.add_argument("--revision"); lin.add_argument("--replay",action="store_true"); lin.add_argument("--json",action="store_true")
    args=parser.parse_args(argv)
    try:
        command=args.command
        if command=="serve":
            from .workbench import serve
            serve(args.project,args.port); return 0
        if command=="gallery":
            from .gallery import gallery,run_example
            if args.output and not args.example:raise DataError("Gallery output requires explicit example")
            result=run_example(args.example,output_path=args.output) if args.example else gallery()
        elif command=="bundle":
            from .bundle import write_bundle
            p=Project(args.project); rev=p.head(); entry=p.manifest(rev)["datasets"][args.dataset]; d=p.load(args.dataset)
            if args.include_raw and not args.confirm_private_data: raise DataError("Raw data may contain private information; explicit confirmation required")
            raw=p.raw(entry["raw"]) if args.include_raw and entry["raw"] else None
            if args.include_raw and raw is None: raise DataError("No direct raw source for selected revision")
            result=write_bundle(d,args.output,plan=_file(args.plan) if args.plan else [{"op":"select","params":{"fields":list(d.schema.names)}}],raw=raw,import_spec=entry["lineage"].get("import") if entry["raw"] and entry.get("lineage") else None,confirm_raw=args.confirm_private_data,raw_sha256=entry["raw"])
        elif command=="replay":
            from .bundle import replay_bundle
            result=replay_bundle(args.bundle)
        elif command=="report":
            from .reports import write_report
            p=Project(args.project); rev=p.head(); d=p.load(args.dataset); entry=p.manifest(rev)["datasets"][args.dataset]
            result=write_report(d,args.output,rules=_file(args.rules) if args.rules else [],charts=_file(args.charts) if args.charts else [],previous=p.load(args.dataset,revision=args.previous) if args.previous else None,lineage={"revision":rev,"entry":entry})
        elif command=="lineage":
            project=Project(args.project)
            result=(project.replay_lineage if args.replay else project.lineage_graph)(args.dataset,revision=args.revision)
        elif command=="doctor": result=doctor()
        elif command=="capabilities": result=capabilities()
        elif command=="import":
            spec=ImportSpec(**_file(args.spec))
            r=import_dataset(args.source,spec)
            p=Project(args.output)
            revision=p.commit(args.dataset,r.dataset,expected_revision=args.expected_revision,
                              raw_bytes=r.raw_bytes,raw_hash=r.raw_hash,
                              lineage={"import":spec.to_dict(),"rejected":r.rejected,"locations":r.locations})
            result={**_summary(r.dataset),"revision":revision,"raw_hash":r.raw_hash,"records":r.records,"rejected":len(r.rejected)}
        elif command in {"inspect","validate"}:
            d=Project(args.project).load(args.dataset,revision=getattr(args,"revision",None))
            result=_summary(d)
            if command=="validate" and args.rules:
                result=validate_quality(d,_file(args.rules))
                if not result["accepted"]:
                    print(json.dumps(result,ensure_ascii=True,allow_nan=False)); return 3
        elif command=="profile":
            result=profile(Project(args.project).load(args.dataset),bins=args.bins)
        elif command=="catalog":
            result=catalog(Project(args.project),query=args.query,offset=args.offset)
        elif command=="compare":
            p=Project(args.project)
            result=compare(p.load(args.dataset,revision=args.left),p.load(args.dataset,revision=args.right),alignment=args.alignment,keys=args.keys)
            if args.output:
                from .storage import _safe,_atomic
                from .contracts import canonical
                dest=_safe(Path(args.output).absolute())
                if ".." in Path(args.output).parts or dest.exists():raise DataError("Unsafe or existing drift report destination")
                _atomic(dest,canonical(result))
        elif command=="export":
            d=Project(args.project).load(args.dataset)
            result=export_dataset(d,args.output,format=args.format,spreadsheet=args.spreadsheet)
        elif command=="read-export": result=_summary(read_export(args.path))
        elif command=="envelope":
            project=Project(args.project); rev=project.head(); entry=project.manifest(rev)["datasets"][args.dataset]
            result=write_envelope(project.load(args.dataset),args.output,provenance={"revision":rev,"raw":entry["raw"],"lineage":entry["lineage"]})
        elif command=="read-envelope": result=_summary(read_envelope(args.path))
        elif command=="plan":
            d=Project(args.project).load(args.dataset)
            nodes,last=validate_plan(d.schema,_file(args.plan))
            result={"status":"ok","nodes":[{"id":n[0],"schema":n[4].to_dict()} for n in nodes],"output":last}
        else:
            p=Project(args.project)
            if p.head()!=args.expected_revision: raise Conflict("Expected revision mismatch")
            d=p.load(args.dataset,revision=args.expected_revision)
            plan=_file(args.plan)
            extra={}
            for item in args.input:
                key,sep,name=item.partition("=")
                if not sep or not key or key=="input" or key in extra: raise DataError("Inputs must be unique name=dataset")
                extra[key]=name
            r,revision=execute_and_commit(p,args.dataset,args.output_dataset,plan,expected_revision=args.expected_revision,inputs=extra,quality_rules=_file(args.quality_rules) if args.quality_rules else None)
            if r.status!="ok":
                print(json.dumps({"status":r.status,"diagnostics":r.diagnostics}),file=sys.stderr)
                return 3
            result={**_summary(r.dataset),"revision":revision,"plan_digest":r.plan_digest}
        print(json.dumps(result,ensure_ascii=True,allow_nan=False,sort_keys=True))
        return 0
    except Conflict as exc:
        print(json.dumps({"status":"conflict","message":str(exc)}),file=sys.stderr); return 4
    except (ValueError,TypeError,KeyError,RuntimeError,OSError) as exc:
        print(json.dumps({"status":"invalid_input","message":str(exc)}),file=sys.stderr); return 2
    except KeyboardInterrupt:
        return 130

if __name__=="__main__":
    raise SystemExit(main())
