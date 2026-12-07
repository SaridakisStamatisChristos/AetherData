"use strict";
const $=id=>document.getElementById(id);
const token=document.querySelector('meta[name="aether-token"]').content;
const state={head:null,offset:0,operators:{},preview:null};
const pretty=v=>JSON.stringify(v,null,2);
function report(v){$("status").textContent=v;}
async function api(path,body={}){
  const res=await fetch("/api/"+path,{method:"POST",headers:{"Content-Type":"application/json","X-Aether-Token":token},body:JSON.stringify(body)});
  const data=await res.json(); if(!res.ok)throw Error(data.error||res.status); return data;
}
function action(id,fn){$(id).addEventListener("click",async()=>{try{report("Working…");await fn();report("Ready");}catch(e){report(e.message);}});}
function value(v){if(v===null)return "∅";if(typeof v==="object")return Object.values(v)[0];return String(v);}
function showPage(p){
 const table=$("table");table.replaceChildren();let h=table.createTHead().insertRow();
 for(const f of p.schema.fields){let t=document.createElement("th");t.textContent=f.name+(f.unit?" ["+f.unit+"]":"");h.append(t);}
 let body=table.createTBody();for(const r of p.records){let tr=body.insertRow();tr.dataset.rowId=r.id;for(const f of p.schema.fields)tr.insertCell().textContent=value(r.cells[f.name]);}
 $("page-info").textContent=p.rows+" rows · offset "+p.offset+" · digest "+p.digest;
 $("metadata").textContent=pretty(p.schema);
}
function selection(){return {name:$("dataset").value,revision:$("revision").value||null};}
function operators(){let q=$("operator-search").value.toLowerCase();$("operators").textContent=pretty(Object.fromEntries(Object.entries(state.operators).filter(([k])=>k.includes(q))));}
async function refresh(){
 let r=await api("catalog");state.head=r.head;state.operators=r.operators;$("head").textContent=r.head?"HEAD "+r.head.slice(0,12):"Empty project";
 let previous=$("dataset").value;$("dataset").replaceChildren();
 const entries=r.catalog.datasets||r.catalog.entries||[];
 for(const item of entries){let o=document.createElement("option");o.value=item.name;o.textContent=item.name;$("dataset").append(o);}
 if([...$("dataset").options].some(o=>o.value===previous))$("dataset").value=previous;
 operators();
}
async function load(){showPage(await api("page",{...selection(),offset:state.offset,query:$("search").value}));}
async function source(){
 const file=$("source").files[0];if(!file)throw Error("Select a local file");
 if(file.size>128*1024*1024)throw Error("File exceeds 128 MiB limit");
 const raw=await new Promise((resolve,reject)=>{let r=new FileReader();r.onload=()=>resolve(r.result.split(",")[1]);r.onerror=reject;r.readAsDataURL(file);});
 return {raw,spec:JSON.parse($("spec").value),name:$("name").value,head:state.head};
}
for(const id of ["source","spec","name"])$(id).addEventListener("input",()=>{state.preview=null;$("accept").disabled=true;});
action("refresh",refresh);action("load",async()=>{state.offset=0;await load();});
action("search-button",async()=>{state.offset=0;await load();});action("prev",async()=>{state.offset=Math.max(0,state.offset-50);await load();});action("next",async()=>{state.offset+=50;await load();});
action("preview",async()=>{let p=await source(),r=await api("import-preview",p);state.preview={...p,digest:r.preview.digest};$("import-result").textContent=pretty({raw_hash:r.raw_hash,records:r.records,rejected:r.rejected,digest:r.preview.digest});showPage(r.preview);$("accept").disabled=false;});
action("accept",async()=>{if(!state.preview)throw Error("Preview required");let r=await api("import",{...state.preview,confirmed:true});state.preview=null;$("accept").disabled=true;$("import-result").textContent=pretty({revision:r.revision,raw_hash:r.raw_hash});await refresh();await load();});
action("profile",async()=>{$("metadata").textContent=pretty(await api("profile",selection()));});
action("quality",async()=>{let p={...selection(),revision:selection().revision||state.head},r=await api("quality",{...p,rules:JSON.parse($("rules").value)});$("quality-result").textContent=pretty(r);state.qualitySelection=p;rowOptions("quality-row",r.rules.flatMap(x=>x.example_row_ids.map(id=>({id,label:x.id+" · "+id.slice(0,12)}))));});
action("lineage",async()=>{$("metadata").textContent=pretty(await api("lineage",selection()));});
$("operator-search").addEventListener("input",operators);
refresh().catch(e=>report(e.message));

action("chart",async()=>{let r=await api("chart",{...selection(),kind:$("chart-kind").value,field:$("chart-field").value,other:$("chart-other").value||null});$("figure").src="data:image/svg+xml;base64,"+r.svg;$("chart-info").textContent=pretty(r.chart);state.chartSelection={name:r.name,revision:r.revision};rowOptions("chart-row",r.chart.points?r.chart.points.map(p=>({id:p.id,label:value(p.x)+" · "+value(p.y)+" · "+p.id.slice(0,12)})):(r.chart.matrix?.row_ids||[]).map((id,i)=>({id,label:"Matrix row "+i+" · "+id.slice(0,12)})));});
action("find-row",async()=>{$("row-detail").textContent=pretty(await api("row",{...selection(),id:$("row-id").value}));});

function planPayload(){return {name:$("dataset").value,head:state.head,output:$("output").value,plan:JSON.parse($("plan").value),inputs:JSON.parse($("inputs").value),rules:JSON.parse($("rules").value)};}
function invalidate(){state.review=null;$("commit").disabled=true;}
for(const id of ["plan","inputs","output","dataset","rules","revision"])$(id).addEventListener("input",invalidate);
action("preflight",async()=>{invalidate();$("plan-result").textContent=pretty(await api("preflight",planPayload()));});
action("plan-preview",async()=>{invalidate();$("plan-result").textContent=pretty(await api("plan-preview",planPayload()));});
action("review",async()=>{invalidate();let p=planPayload(),r=await api("plan-review",p);$("plan-result").textContent=pretty(r);if(r.status==="ok"){state.review={...p,review:r.review};$("commit").disabled=false;}});
action("commit",async()=>{if(!state.review)throw Error("Full review required");let r=await api("plan-commit",{...state.review,confirmed:true});invalidate();$("plan-result").textContent=pretty(r);await refresh();});
action("compare",async()=>{$("comparison").textContent=pretty(await api("compare",{name:$("dataset").value,left:$("left").value,right:$("right").value,alignment:$("alignment").value,keys:$("alignment").value==="key"?JSON.parse($("keys").value):null}));});
action("rollback",async()=>{if(!$("revision").value)throw Error("Enter a historical revision");if(!window.confirm("Restore this dataset as a new immutable revision?"))return;let r=await api("rollback",{...selection(),head:state.head,confirmed:true});$("comparison").textContent=pretty(r);$("revision").value="";invalidate();await refresh();await load();});

function showJob(r){$("job-result").textContent=pretty(r);state.job=r;$("job-commit").disabled=r.status!=="completed"||!!r.revision;}
$("job-id").addEventListener("input",()=>{$("job-commit").disabled=true;state.job=null;});
action("submit-job",async()=>{let r=await api("job-submit",planPayload());$("job-id").value=r.id;showJob(r);});
action("job-status",async()=>showJob(await api("job-status",{id:$("job-id").value})));
action("job-cancel",async()=>showJob(await api("job-cancel",{id:$("job-id").value})));
action("job-commit",async()=>{if(!state.job||state.job.id!==$("job-id").value)throw Error("Review job first");showJob(await api("job-commit",{id:state.job.id,review:state.job.review,confirmed:true}));await refresh();});

action("gallery-load",async()=>{let r=await api("gallery");$("gallery-example").replaceChildren();for(const e of r.examples){let o=document.createElement("option");o.value=e.id;o.textContent=e.title;$("gallery-example").append(o);}$("gallery-result").textContent=pretty(r);});
action("gallery-run",async()=>{state.example=await api("gallery",{example:$("gallery-example").value});$("gallery-result").textContent=pretty(state.example);});
action("gallery-edit",async()=>{if(!state.example||!state.example.plan)throw Error("Run a plan example first");$("plan").value=pretty(state.example.plan);invalidate();});

function rowOptions(id,items){const el=$(id);el.replaceChildren();for(const p of items){const o=document.createElement("option");o.value=p.id;o.textContent=p.label;el.append(o);}}
async function inspectLinked(id,sel){if(!sel||!$(id).value)throw Error("Select an available row");let r=await api("row",{...sel,id:$(id).value});$("row-detail").textContent=pretty(r);$("row-id").value=r.id;}
action("chart-row-open",()=>inspectLinked("chart-row",state.chartSelection));
action("quality-row-open",()=>inspectLinked("quality-row",state.qualitySelection));
action("export",async()=>{if(!window.confirm("Download this selected local dataset and schema sidecar?"))return;let r=await api("export",{...selection(),format:$("export-format").value,spreadsheet:$("spreadsheet").checked,confirmed:true});let bytes=Uint8Array.from(atob(r.base64),c=>c.charCodeAt(0));let url=URL.createObjectURL(new Blob([bytes],{type:"application/zip"}));let a=document.createElement("a");a.href=url;a.download=r.filename;a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);$("export-result").textContent=pretty({digest:r.digest,profile:r.profile,loss:r.loss});});
