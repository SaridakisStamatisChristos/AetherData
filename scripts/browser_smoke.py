"""Native Playwright end-to-end loopback test and real application screenshot."""
import json,threading,sys,tempfile
from pathlib import Path
from playwright.sync_api import sync_playwright,expect
from aetherdata import Dataset,DatasetSchema,Field,Project,ImportSpec,import_bytes,execute
from aetherdata.workbench import Workbench

def main():
    out=Path(sys.argv[1]);out.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        project=Project(Path(tmp)/"project")
        raw=b"\xef\xbb\xbfstation,x,keep\nA,1,true\nB,2,true\nA,NA,false\nA,4,true\n<script>,5,false\n"
        source=Path(tmp)/"data.csv";source.write_bytes(raw)
        spec={"format":"csv","encoding":"utf-8-sig","null_tokens":["NA"],"schema":{"fields":[{"name":"station","dtype":"utf8"},{"name":"x","dtype":"int64","unit":"1"},{"name":"keep","dtype":"bool"}]}}
        d=import_bytes(raw,ImportSpec(**spec)).dataset
        dim=Dataset(DatasetSchema([Field("station","utf8"),Field("zone","utf8")]),[{"station":"A","zone":"north"},{"station":"B","zone":"south"}],source="synthetic-dimension")
        project.commit("dimension",dim,expected_revision=None)
        with Workbench(project) as server:
            thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
            try:
                with sync_playwright() as pw:
                    browser=pw.chromium.launch(headless=True)
                    ctx=browser.new_context(viewport={"width":1440,"height":1000},device_scale_factor=1)
                    external=[]
                    def guard(route):
                        if route.request.url.startswith(server.origin+"/"):route.continue_()
                        else:external.append(route.request.url);route.abort()
                    ctx.route("**/*",guard);page=ctx.new_page();page.goto(server.origin)
                    expect(page.locator("#dataset option")).to_have_count(1)
                    page.locator("#source").set_input_files(str(source));page.locator("#spec").fill(json.dumps(spec));page.locator("#name").fill("observations")
                    page.locator("#preview").click();expect(page.locator("#accept")).to_be_enabled()
                    expect(page.locator("#import-result")).to_contain_text(d.digest)
                    page.locator("#accept").click();expect(page.locator("#dataset option")).to_have_count(2)
                    page.locator("#dataset").select_option("observations");page.locator("#load").click()
                    expect(page.locator("#table")).to_contain_text("<script>")
                    assert page.locator("#table script").count()==0
                    expect(page.locator("#page-info")).to_contain_text(d.digest)
                    page.locator("#rules").fill(json.dumps([{"op":"nonnull","fields":["x"],"severity":"advisory"}]))
                    page.locator("#quality").click();expect(page.locator("#quality-result")).to_contain_text('"failed": 1')
                    page.locator("#chart-kind").select_option("histogram");page.locator("#chart-field").fill("x")
                    page.locator("#chart").click();expect(page.locator("#figure")).to_have_attribute("src",__import__("re").compile("^data:image/svg"))
                    page.locator("#chart-info").scroll_into_view_if_needed();page.screenshot(path=str(out/"workbench.png"),full_page=False)
                    plan=[{"id":"cast","op":"cast","params":{"field":"x","dtype":"float64"}},{"id":"filter","op":"filter","params":{"predicate":{"op":"field","name":"keep"}}},{"id":"join","op":"join","inputs":["filter","dim"],"params":{"left_keys":["station"],"right_keys":["station"],"how":"left","cardinality":"m:1","right_names":{"station":"dim_station"}}},{"id":"group","op":"group_by","params":{"keys":["zone"],"null_group":"separate","aggregates":[{"op":"sum","field":"x","name":"total","semantics":"synthetic counts"}]}}]
                    expected=execute(d,plan,inputs={"dim":dim},quality_rules=[])
                    assert expected.status=="ok"
                    page.locator("#rules").fill("[]");page.locator("#plan").fill(json.dumps(plan));page.locator("#inputs").fill('{"dim":"dimension"}');page.locator("#output").fill("summary")
                    page.locator("#preflight").focus();page.keyboard.press("Enter");expect(page.locator("#plan-result")).to_contain_text('"last": "group"')
                    expect(page.locator("#plan-result")).to_contain_text("output_rows_upper")
                    page.locator("#review").click();expect(page.locator("#commit")).to_be_enabled();expect(page.locator("#plan-result")).to_contain_text(expected.dataset.digest)
                    page.locator("#commit").click();expect(page.locator("#dataset option")).to_have_count(3)
                    page.reload();expect(page.locator("#dataset option")).to_have_count(3);page.locator("#dataset").select_option("summary");page.locator("#load").click();expect(page.locator("#page-info")).to_contain_text(expected.dataset.digest)
                    assert project.load("summary").digest==expected.dataset.digest
                    page.locator("#chart-kind").select_option("missingness")
                    page.locator("#chart").click()
                    expect(page.locator("#chart-row option")).to_have_count(expected.dataset.row_count)
                    page.locator("#chart-row-open").click()
                    expect(page.locator("#row-detail")).to_contain_text(expected.dataset.row_ids[0])
                    page.on("dialog",lambda dialog:dialog.accept())
                    with page.expect_download() as downloaded:page.locator("#export").click()
                    import zipfile
                    from aetherdata.exports import read_bytes
                    with zipfile.ZipFile(downloaded.value.path()) as z:
                        restored=read_bytes(z.read("dataset.arrow"),json.loads(z.read("dataset.arrow.aether.json")))
                    assert restored.digest==expected.dataset.digest
                    from aetherdata.reports import write_report
                    report=Path(tmp)/"offline-report"
                    write_report(restored,report,charts=[{"kind":"missingness"}])
                    offline=browser.new_context(offline=True)
                    reportpage=offline.new_page();requests=[]
                    reportpage.on("request",lambda req:requests.append(req.url) if req.url.startswith(("http:","https:")) else None)
                    reportpage.goto((report/"report.html").resolve().as_uri())
                    expect(reportpage.locator("body")).to_contain_text(restored.digest)
                    assert not requests
                    offline.close()
                    assert not external,external
                    page.screenshot(path=str(out/"pipeline.png"),full_page=False)
                    browser.close()
            finally:server.shutdown();thread.join()
    print(json.dumps({"status":"ok","input_digest":d.digest,"output_digest":expected.dataset.digest,"external_requests":external,"screenshots":["workbench.png","pipeline.png"]}))
if __name__=="__main__":main()
