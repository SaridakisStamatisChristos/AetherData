"""Persistent bounded local job lifecycle. No result published without explicit review."""
from pathlib import Path
from queue import Queue,Full,Empty
from threading import Thread,Event,RLock
from hashlib import sha256
from uuid import uuid4
from .contracts import DataError,canonical
from .storage import _safe,_read,_atomic,_json,_hex,META_LIMIT,Conflict
from .planner import execute
from .envelope import write_envelope,read_envelope
from .profile import wire

class JobManager:
    def __init__(self,project,max_queue=4):
        if type(max_queue) is not int or not 1<=max_queue<=16: raise DataError("Invalid job queue bound")
        self.project=project; self.root=_safe(project.root/"jobs"); self.root.mkdir(exist_ok=True)
        self.guard=RLock();self.queue=Queue(max_queue);self.stop=Event();self.events={}
        # One manager per project. Persistent job records survive process failure.
        self.lock=_safe(self.root/"MANAGER")
        import os
        try: self.fd=os.open(self.lock,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
        except FileExistsError as e: raise Conflict("Job manager lock exists; recover only after owner is stopped") from e
        os.write(self.fd,canonical({"pid":os.getpid(),"token":uuid4().hex}))
        os.fsync(self.fd)
        try:
            for p in self.root.glob("*.json"):
                r=_json(_read(p,META_LIMIT))
                if r["status"]=="completed":
                    # If HEAD publication succeeded but job-record write did not, recover the exact committed revision.
                    rev=self.project.head();found=None;visited=set()
                    while rev is not None:
                        if rev in visited or len(visited)>=100000:raise DataError("Invalid revision history")
                        visited.add(rev);m=self.project.manifest(rev);entry=m["datasets"].get(r["recipe"]["output"],{})
                        if (entry.get("lineage") or {}).get("job")==r["id"] and entry.get("digest")==r.get("digest"):found=rev
                        rev=m["parent"]
                    if found is not None and r.get("revision")!=found:r["revision"]=found;self._save(r)
                    try:
                        if read_envelope(self.root/r["id"]).digest!=r["digest"]:raise DataError("Completed job artifact mismatch")
                    except (DataError,OSError) as exc:
                        r.update(status="failed",message=str(exc),progress="artifact verification failed");self._save(r)
                if r["status"] in {"queued","running","cancel_requested"}:
                    r.update(status="interrupted",message="Previous manager stopped before completion")
                    self._save(r)
            self.thread=Thread(target=self._worker,daemon=True);self.thread.start()
        except BaseException:
            os.close(self.fd);self.lock.unlink(missing_ok=True);raise

    @staticmethod
    def recover(project,*,confirm_owner_stopped):
        if confirm_owner_stopped is not True: raise Conflict("Confirm owner stopped")
        _safe(project.root/"jobs"/"MANAGER").unlink(missing_ok=True)

    def _path(self,id):return _safe(self.root/(_hex(id)+".json"))
    def _save(self,r):
        data=canonical(r)
        if len(data)>META_LIMIT:raise DataError("Job record budget exceeded")
        _atomic(self._path(r["id"]),data)
    def status(self,id):
        with self.guard:return _json(_read(self._path(id),META_LIMIT))
    def submit(self,p):
        if type(p) is not dict or not {"name","output","head","plan"}<=set(p) or set(p)-{"name","output","head","plan","inputs","rules"} or len(canonical(p))>4*1024**2:raise DataError("Invalid job recipe")
        if p["head"]!=self.project.head():raise Conflict("HEAD changed")
        with self.guard:
            if self.stop.is_set() or self.queue.full():raise DataError("Job queue saturated or stopped")
            id=sha256(uuid4().bytes).hexdigest()
            r={"id":id,"version":1,"status":"queued","progress":"queued","recipe":p,"message":None}
            self.events[id]=Event();self._save(r);self.queue.put_nowait(id);return r
    def cancel(self,id):
        with self.guard:
            r=self.status(id)
            if r["status"] in {"queued","running"}:
                self.events[id].set()
                r.update(status="cancelled" if r["status"]=="queued" else "cancel_requested",progress="cancellation requested");self._save(r)
            return r
    def _worker(self):
        while not self.stop.is_set():
            try:id=self.queue.get(timeout=.1)
            except Empty:continue
            try:
                with self.guard:
                    r=self.status(id)
                    if r["status"]=="cancelled":continue
                    r.update(status="running",progress="loading inputs");self._save(r)
                    ev=self.events[id]
                p=r["recipe"];rev=p["head"]
                d=self.project.load(p["name"],revision=rev)
                inputs={k:self.project.load(v,revision=rev) for k,v in p.get("inputs",{}).items()}
                with self.guard:
                    r=self.status(id);r["progress"]="executing validated plan";self._save(r)
                result=execute(d,p["plan"],inputs=inputs,quality_rules=p.get("rules"),cancel=lambda:ev.is_set() or self.stop.is_set())
                if result.status=="ok" and not ev.is_set() and not self.stop.is_set():
                    target=_safe(self.root/id)
                    write_envelope(result.dataset,target,history=p["plan"],provenance={"revision":rev,"input":d.digest})
                    checked=read_envelope(target)
                    with self.guard:
                        r=self.status(id)
                        if ev.is_set() or self.stop.is_set():r.update(status="cancelled",progress="not published")
                        else:
                            review=sha256(canonical([p,checked.digest])).hexdigest()
                            from itertools import islice
                            r.update(status="completed",progress="review required",digest=checked.digest,review=review,rows=checked.row_count,preview=[{k:wire(v) for k,v in x.items()} for x in islice(checked.rows(),20)],diagnostics=list(result.diagnostics))
                        self._save(r)
                else:
                    with self.guard:
                        r=self.status(id);r.update(status="cancelled" if ev.is_set() or self.stop.is_set() or result.status=="cancelled" else "failed",progress="not published",message=result.status,diagnostics=list(result.diagnostics));self._save(r)
            except Exception as exc:
                with self.guard:
                    r=self.status(id);r.pop("diagnostics",None);r.pop("preview",None);r.update(status="failed",message=str(exc)[:2048],progress="not published");self._save(r)
            finally:
                with self.guard:self.events.pop(id,None)
                self.queue.task_done()
    def commit(self,id,review,confirmed):
        with self.guard:
            r=self.status(id)
            if r["status"]!="completed" or r.get("revision") or confirmed is not True or review!=r["review"]:raise DataError("Exact completed job review required")
            p=r["recipe"];d=read_envelope(self.root/id)
            if d.digest!=r["digest"] or sha256(canonical([p,d.digest])).hexdigest()!=review:raise DataError("Job result integrity mismatch")
            rev=self.project.commit(p["output"],d,expected_revision=p["head"],lineage={"parent_refs":{"input":self.project.lineage_ref(p["name"],p["head"]),**{k:self.project.lineage_ref(v,p["head"]) for k,v in p.get("inputs",{}).items()}},"job":id,"recipe":p,"diagnostics":r["diagnostics"]})
            r["revision"]=rev;self._save(r);return r
    def close(self):
        import os
        if self.stop.is_set():return
        self.stop.set()
        with self.guard:
            for ev in self.events.values():ev.set()
        self.thread.join()
        with self.guard:
            while True:
                try:id=self.queue.get_nowait()
                except Empty:break
                r=self.status(id)
                if r["status"]=="queued":r.update(status="interrupted",message="Manager closed",progress="not published");self._save(r)
                self.events.pop(id,None);self.queue.task_done()
        os.close(self.fd);self.lock.unlink(missing_ok=True)
