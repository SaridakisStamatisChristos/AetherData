"""Loopback-only scientific workstation using the SDK; no network assets."""
from base64 import b64decode,b64encode
from hashlib import sha256
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from importlib.resources import files
from itertools import islice
from threading import BoundedSemaphore
from urllib.parse import urlsplit
import json,secrets
from .contracts import DataError,canonical
from .storage import Project,Conflict,RAW_LIMIT,_json
from .ingest import ImportSpec,import_bytes
from .profile import profile,wire
from .quality import validate_quality
from .catalog import catalog,compare
from .planner import OP_REGISTRY,validate_plan,execute,preview_plan,preflight_plan

BODY_LIMIT=RAW_LIMIT*4//3+8*1024**2
RESPONSE_LIMIT=32*1024**2

def page(d,offset=0,limit=50,query=""):
    if type(offset) is not int or offset<0 or type(limit) is not int or not 1<=limit<=200 or type(query) is not str or len(query)>256: raise DataError("Invalid page")
    records=[]; n=0
    for rid,r in zip(d.row_ids,d.rows()):
        if query and not any(query.casefold() in str(v).casefold() for v in r.values() if v is not None): continue
        if n>=offset and len(records)<limit: records.append({"id":rid,"cells":{k:wire(v) for k,v in r.items()}})
        n+=1
        if n>=offset+limit and not query: break
    return {"schema":d.schema.to_dict(),"digest":d.digest,"rows":d.row_count,"offset":offset,"limit":limit,"records":records,"matched":n if query else d.row_count}

class Workbench(ThreadingHTTPServer):
    daemon_threads=True
    request_queue_size=8
    allow_reuse_address=True
    def __init__(self,project,port=0):
        self.project=project if isinstance(project,Project) else Project(project)
        from .jobs import JobManager
        self.jobs=JobManager(self.project)
        self.token=secrets.token_urlsafe(32)
        self.slots=BoundedSemaphore(4)
        super().__init__(("127.0.0.1",port),Handler)
        self.origin="http://127.0.0.1:"+str(self.server_port)
    def server_close(self):
        self.jobs.close()
        super().server_close()
    def process_request(self,request,address):
        if not self.slots.acquire(blocking=False):
            request.sendall(b"HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
            self.shutdown_request(request);return
        try: super().process_request(request,address)
        except BaseException: self.slots.release();raise
    def process_request_thread(self,request,address):
        try: super().process_request_thread(request,address)
        finally: self.slots.release()

class Handler(BaseHTTPRequestHandler):
    server_version="AetherData"
    sys_version=""
    def setup(self):
        super().setup()
        self.connection.settimeout(30)
    def log_message(self,*args): pass
    def _send(self,status,body,mime="application/json"):
        if len(body)>RESPONSE_LIMIT:
            status=413; body=b'{"error":"Response budget exceeded"}'; mime="application/json"
        self.send_response(status)
        self.send_header("Content-Type",mime)
        self.send_header("Content-Length",str(len(body)))
        self.send_header("Cache-Control","no-store")
        self.send_header("X-Content-Type-Options","nosniff")
        self.send_header("Referrer-Policy","no-referrer")
        self.send_header("X-Frame-Options","DENY")
        self.send_header("Content-Security-Policy","default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'; form-action 'none'")
        self.end_headers(); self.wfile.write(body)
    def _json(self,status,data): self._send(status,canonical(data))
    def _authorized(self,post=False):
        if self.headers.get("Host")!=self.server.origin.removeprefix("http://"):
            return False
        origin=self.headers.get("Origin")
        if origin is not None and origin!=self.server.origin: return False
        if post and (origin!=self.server.origin or not secrets.compare_digest(self.headers.get("X-Aether-Token",""),self.server.token)): return False
        return True
    def do_GET(self):
        if not self._authorized(): self._json(403,{"error":"Invalid Host/Origin"});return
        path=urlsplit(self.path).path
        if path not in {"/","/app.js","/style.css"}:
            self._json(404,{"error":"Unknown local route"});return
        name,mime={"/":("index.html","text/html; charset=utf-8"),"/app.js":("app.js","text/javascript; charset=utf-8"),"/style.css":("style.css","text/css; charset=utf-8")}[path]
        data=files("aetherdata").joinpath("web",name).read_bytes()
        if path=="/": data=data.replace(b"__SESSION_TOKEN__",self.server.token.encode("ascii"))
        self._send(200,data,mime)
    def do_POST(self):
        if not self._authorized(True): self._json(403,{"error":"Invalid Host/Origin/CSRF"});return
        if self.headers.get("Content-Type")!="application/json" or self.headers.get("Transfer-Encoding"):
            self._json(415,{"error":"JSON requests only"});return
        try:
            n=int(self.headers.get("Content-Length","-1"))
            if not 0<=n<=BODY_LIMIT: self._json(413,{"error":"Body limit"});return
            b=self.rfile.read(n)
            if len(b)!=n: raise DataError("Truncated body")
            p=_json(b)
            if type(p) is not dict: raise DataError("Expected object")
            result=self.dispatch(urlsplit(self.path).path,p)
            self._json(200,result)
        except Conflict as exc: self._json(409,{"error":str(exc)})
        except (ValueError,TypeError,KeyError,ArithmeticError,OSError,RecursionError) as exc: self._json(400,{"error":str(exc)[:2048]})
    def dispatch(self,path,p):
        project=self.server.project
        if path=="/api/catalog": return {"head":project.head(),"catalog":catalog(project),"operators":OP_REGISTRY}
        if path in {"/api/import-preview","/api/import"}:
            raw=b64decode(p["raw"],validate=True)
            spec=ImportSpec(**p["spec"]); r=import_bytes(raw,spec)
            result={"raw_hash":r.raw_hash,"rejected":len(r.rejected),"records":r.records,"preview":page(r.dataset)}
            if path=="/api/import":
                if p.get("confirmed") is not True or p.get("digest")!=r.dataset.digest: raise DataError("Confirm exact preview digest")
                result["revision"]=project.commit(p["name"],r.dataset,expected_revision=p.get("head"),raw_bytes=raw,raw_hash=r.raw_hash,lineage={"import":spec.to_dict(),"rejected":r.rejected,"locations":r.locations})
            return result
        if path=="/api/gallery":
            from .gallery import gallery,run_example
            return run_example(p["example"]) if p.get("example") else gallery()
        if path=="/api/job-submit": return self.server.jobs.submit(p)
        if path=="/api/job-status": return self.server.jobs.status(p["id"])
        if path=="/api/job-cancel": return self.server.jobs.cancel(p["id"])
        if path=="/api/job-commit": return self.server.jobs.commit(p["id"],p.get("review"),p.get("confirmed"))
        if path in {"/api/preflight","/api/plan-preview","/api/plan-review","/api/plan-commit"}:
            rev=p.get("head")
            if rev!=project.head(): raise Conflict("HEAD changed; refresh and review again")
            d=project.load(p["name"],revision=rev)
            inputs={k:project.load(v,revision=rev) for k,v in p.get("inputs",{}).items()}
            plan=p["plan"]; rules=p.get("rules")
            if path=="/api/preflight":
                nodes,last=validate_plan(d.schema,plan,input_schemas={k:v.schema for k,v in inputs.items()})
                return {"nodes":[{"id":n[0],"inputs":n[1],"op":n[2],"schema":n[4].to_dict()} for n in nodes],"last":last,"input_rows":d.row_count,"estimates":preflight_plan(d,plan,inputs=inputs),"budget":"Exact join expansion checked at execution; preview is not a full cardinality guarantee"}
            if path=="/api/plan-preview":
                r=preview_plan(d,plan,inputs=inputs)["result"]
                return {"nonfinal":True,"status":r.status,"diagnostics":r.diagnostics,"after":page(r.dataset) if r.dataset is not None else None}
            r=execute(d,plan,inputs=inputs,quality_rules=rules)
            result={"nonfinal":False,"status":r.status,"diagnostics":r.diagnostics,"plan_digest":r.plan_digest,"before":page(d),"after":page(r.dataset) if r.dataset is not None else None}
            if r.status!="ok": return result
            review=sha256(canonical([rev,p["name"],p["output"],p.get("inputs",{}),plan,rules,r.dataset.digest])).hexdigest()
            result["review"]=review
            if path=="/api/plan-commit":
                if p.get("confirmed") is not True or p.get("review")!=review: raise DataError("Exact full result review required")
                result["revision"]=project.commit(p["output"],r.dataset,expected_revision=rev,lineage={"parent_refs":{"input":project.lineage_ref(p["name"],rev),**{k:project.lineage_ref(v,rev) for k,v in p.get("inputs",{}).items()}},"parent":d.digest,"inputs":{k:x.digest for k,x in inputs.items()},"plan":plan,"quality_rules":rules,"plan_digest":r.plan_digest,"diagnostics":r.diagnostics,"quality":next((x["quality"] for x in r.diagnostics if "quality" in x),None)})
            return result
        if path=="/api/compare":
            return compare(project.load(p["name"],revision=p["left"]),project.load(p["name"],revision=p["right"]),alignment=p["alignment"],keys=p.get("keys"))
        if path=="/api/rollback":
            if p.get("confirmed") is not True: raise DataError("Explicit rollback confirmation required")
            d=project.load(p["name"],revision=p["revision"])
            return {"revision":project.commit(p["name"],d,expected_revision=p.get("head"),lineage={"parent_refs":{"input":project.lineage_ref(p["name"],p["revision"])},"rollback_to":p["revision"],"digest":d.digest})}
        if path=="/api/row":
            d=project.load(p["name"],revision=p.get("revision"))
            try: i=d.row_ids.index(p["id"])
            except ValueError as exc: raise DataError("Unknown row identity") from exc
            from .contracts import Dataset
            row=next(Dataset.from_arrow(d.schema,d.table.slice(i,1),source=d.source,row_ids=[d.row_ids[i]]).rows())
            return {"id":p["id"],"ordinal":i,"cells":{k:wire(v) for k,v in row.items()}}
        if path=="/api/export":
            if p.get("confirmed") is not True: raise DataError("Confirm local export")
            from .exports import export_bytes,read_bytes
            import io,zipfile
            d=project.load(p["name"],revision=p.get("revision"))
            fmt=p["format"];data,meta=export_bytes(d,fmt,spreadsheet=p.get("spreadsheet",False))
            if meta["profile"]=="lossless":read_bytes(data,meta)
            side=canonical(meta)
            if len(data)+len(side)>16*1024**2:raise DataError("Browser export exceeds 16 MiB; use CLI export")
            sink=io.BytesIO()
            with zipfile.ZipFile(sink,"w",compression=zipfile.ZIP_STORED) as z:
                z.writestr("dataset."+fmt,data);z.writestr("dataset."+fmt+".aether.json",side)
            return {"filename":"aetherdata-export.zip","base64":b64encode(sink.getvalue()).decode("ascii"),"digest":d.digest,"loss":meta["loss"],"profile":meta["profile"]}
        if path=="/api/chart":
            from .visualization import chart_data,render_chart
            rev=p.get("revision") or project.head()
            d=project.load(p["name"],revision=rev)
            chart=chart_data(d,p["kind"],field=p.get("field"),other=p.get("other"),limit=p.get("limit",1000))
            return {"chart":chart,"revision":rev,"name":p["name"],"svg":b64encode(render_chart(chart,"svg")).decode("ascii")}
        if path in {"/api/page","/api/profile","/api/quality","/api/lineage"}:
            d=project.load(p["name"],revision=p.get("revision"))
            if path=="/api/page": return page(d,p.get("offset",0),p.get("limit",50),p.get("query",""))
            if path=="/api/profile": return profile(d)
            if path=="/api/quality": return validate_quality(d,p["rules"])
            rev=p.get("revision") or project.head()
            return {"revision":rev,"entry":project.manifest(rev)["datasets"][p["name"]],"graph":project.lineage_graph(p["name"],revision=rev)}
        raise DataError("Unknown API route")

def serve(project,port=8765):
    with Workbench(project,port) as server:
        print(server.origin,flush=True)
        try: server.serve_forever()
        except KeyboardInterrupt: pass
