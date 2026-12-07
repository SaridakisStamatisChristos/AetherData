import json,threading,urllib.request,urllib.error,base64
import pytest
from aetherdata.workbench import Workbench
from aetherdata import ImportSpec,import_bytes

def test_local_api(tmp_path):
    with Workbench(tmp_path) as server:
        t=threading.Thread(target=server.serve_forever,daemon=True);t.start()
        def request(route,data,token=server.token,origin=server.origin):
            req=urllib.request.Request(server.origin+"/api/"+route,data=json.dumps(data).encode(),headers={"Content-Type":"application/json","Origin":origin,"X-Aether-Token":token})
            return json.loads(urllib.request.urlopen(req).read())
        try:
            with pytest.raises(urllib.error.HTTPError) as e: request("catalog",{},"bad")
            assert e.value.code==403
            raw=b"\xef\xbb\xbfx\nNA\n<script>\n"
            spec={"format":"csv","encoding":"utf-8-sig","null_tokens":["NA"],"schema":{"fields":[{"name":"x","dtype":"utf8"}]}}
            p={"raw":base64.b64encode(raw).decode(),"spec":spec,"name":"x","head":None}
            r=request("import-preview",p)
            d=import_bytes(raw,ImportSpec(**spec)).dataset
            assert r["preview"]["digest"]==d.digest
            result=request("import",{**p,"confirmed":True,"digest":d.digest})
            assert result["revision"]==server.project.head()
            page=request("page",{"name":"x"})
            assert page["records"][1]["cells"]["x"]=="<script>"
            assert page["digest"]==d.digest
            with pytest.raises(urllib.error.HTTPError) as e: request("catalog",{},origin="http://evil.test")
            assert e.value.code==403
        finally: server.shutdown();t.join()
