const demoMessages = [
  {id:'msg_8f2c1a',topic:'orders.process',broker:'Kafka',cause:'Schema validation mismatch',attempts:6,firstSeen:'18:42:16',status:'retryable',partition:'12',key:'ord_7f42a',trace:'trc_48d90a1',payload:{orderId:'ord_7f42a',customerEmail:'maya.chen@example.com',customerName:'Maya Chen',amount:128.5,currency:'USD',schemaVersion:'v2',receivedVersion:'v3'}},
  {id:'msg_30bfa1',topic:'payments.retry',broker:'RabbitMQ',cause:'Authorization timeout',attempts:8,firstSeen:'18:39:04',status:'blocked',partition:'queue-02',key:'pay_b6819',trace:'trc_6a1e7c2',payload:{paymentId:'pay_b6819',authorization:'Bearer sample-token-83d1',amount:64.9,currency:'USD',provider:'stripe',attempt:8}},
  {id:'msg_2cd441',topic:'notifications.email',broker:'Redis Streams',cause:'Consumer acknowledgement timeout',attempts:3,firstSeen:'18:36:51',status:'retryable',partition:'stream-1',key:'ntf_9a17d',trace:'trc_f64b912',payload:{notificationId:'ntf_9a17d',email:'luca.rossi@example.com',template:'order-shipped',locale:'en-US',attempt:3}},
  {id:'msg_a829de',topic:'inventory.sync',broker:'Kafka',cause:'Upstream 503 response',attempts:5,firstSeen:'18:31:27',status:'retryable',partition:'04',key:'sku_43291',trace:'trc_26c497d',payload:{sku:'sku_43291',warehouse:'us-west-2',syncVersion:184,source:'wms-api',lastHttpStatus:503}},
  {id:'msg_c8d119',topic:'billing.invoice',broker:'RabbitMQ',cause:'Payload exceeds max size',attempts:1,firstSeen:'18:26:09',status:'blocked',partition:'queue-07',key:'inv_5c18d',trace:'trc_b32e04c',payload:{invoiceId:'inv_5c18d',account:'acct_0062',lineItems:942,encoding:'json',sizeBytes:2098441}},
  {id:'msg_7bd80c',topic:'orders.process',broker:'Kafka',cause:'Schema validation mismatch',attempts:4,firstSeen:'18:21:42',status:'retryable',partition:'08',key:'ord_128d5',trace:'trc_2ff95e3',payload:{orderId:'ord_128d5',customerEmail:'elena.kim@example.com',customerName:'Elena Kim',amount:42,currency:'USD',schemaVersion:'v2',receivedVersion:'v3'}},
  {id:'msg_90a4bc',topic:'cache.invalidate',broker:'Redis Streams',cause:'Consumer acknowledgement timeout',attempts:12,firstSeen:'18:15:18',status:'blocked',partition:'stream-3',key:'cache_0a81',trace:'trc_61ddc4b',payload:{cacheKey:'product:834',reason:'catalog-update',consumer:'worker-12',pendingForMs:300000}},
  {id:'msg_11d6fa',topic:'payments.retry',broker:'RabbitMQ',cause:'Authorization timeout',attempts:6,firstSeen:'18:10:56',status:'retryable',partition:'queue-02',key:'pay_84dd1',trace:'trc_ea1f49a',payload:{paymentId:'pay_84dd1',phone:'+1 415 555 0184',amount:39.25,currency:'USD',provider:'stripe',attempt:6}},
  {id:'msg_47e3d2',topic:'orders.process',broker:'Kafka',cause:'Missing required field',attempts:2,firstSeen:'18:02:10',status:'blocked',partition:'15',key:'ord_87c3f',trace:'trc_9fb5d13',payload:{orderId:'ord_87c3f',customerEmail:'noah.park@example.com',amount:19.95,currency:'USD',receivedAt:'2026-12-23T18:01:56Z'}},
  {id:'msg_003b9f',topic:'notifications.email',broker:'Redis Streams',cause:'Provider rate limit',attempts:7,firstSeen:'17:57:33',status:'retryable',partition:'stream-1',key:'ntf_0db43',trace:'trc_5c44f81',payload:{notificationId:'ntf_0db43',email:'aria.wilson@example.com',template:'welcome',provider:'mail-api',lastStatus:429}},
  {id:'msg_88c02a',topic:'inventory.sync',broker:'Kafka',cause:'Upstream 503 response',attempts:9,firstSeen:'17:45:22',status:'retryable',partition:'04',key:'sku_51038',trace:'trc_0d8eac2',payload:{sku:'sku_51038',warehouse:'eu-central-1',syncVersion:180,source:'wms-api',lastHttpStatus:503}},
  {id:'msg_d2618b',topic:'billing.invoice',broker:'RabbitMQ',cause:'Malformed JSON payload',attempts:1,firstSeen:'17:39:03',status:'blocked',partition:'queue-07',key:'inv_91eb1',trace:'trc_c2d3f88',payload:{invoiceId:'inv_91eb1',account:'acct_0039',encoding:'json',parseError:'Unexpected token at position 481'}},
  {id:'msg_507cae',topic:'orders.process',broker:'Kafka',cause:'Schema validation mismatch',attempts:5,firstSeen:'17:28:48',status:'retryable',partition:'12',key:'ord_650be',trace:'trc_6f109c2',payload:{orderId:'ord_650be',customerEmail:'samir.patel@example.com',customerName:'Samir Patel',amount:310.1,currency:'USD',schemaVersion:'v2',receivedVersion:'v3'}},
  {id:'msg_947ab1',topic:'payments.retry',broker:'RabbitMQ',cause:'Authorization timeout',attempts:11,firstSeen:'17:11:32',status:'blocked',partition:'queue-02',key:'pay_37f71',trace:'trc_04db967',payload:{paymentId:'pay_37f71',authorization:'Bearer sample-token-f00b',amount:104,currency:'USD',provider:'stripe',attempt:11}},
  {id:'msg_194dea',topic:'notifications.email',broker:'Redis Streams',cause:'Provider rate limit',attempts:4,firstSeen:'16:52:14',status:'retryable',partition:'stream-1',key:'ntf_428ec',trace:'trc_2df509e',payload:{notificationId:'ntf_428ec',email:'oliver.jones@example.com',template:'receipt',provider:'mail-api',lastStatus:429}}
];
const demoJobs = [
  {id:'demo_84291',name:'Example replay · Kafka',broker:'Kafka',queue:'orders.process',started:'Example · 6:12 PM',messages:42,succeeded:41,failed:1,status:'completed',duration:'sample'},
  {id:'demo_84276',name:'Example replay · Redis Streams',broker:'Redis Streams',queue:'notifications.email',started:'Example · 5:48 PM',messages:86,succeeded:86,failed:0,status:'completed',duration:'sample'},
  {id:'demo_84103',name:'Example replay · RabbitMQ',broker:'RabbitMQ',queue:'payments.retry',started:'Example · 5:31 PM',messages:56,succeeded:51,failed:5,status:'completed',duration:'sample'}
];
let messages = [...demoMessages];
let jobs = [...demoJobs];
let selected = new Set();
let customRules = [];
let payloadRevealed = false;
let dataMode = 'demo';
let healthSnapshot = null;
let busy = false;
const $ = (selector, root=document) => root.querySelector(selector);
const $$ = (selector, root=document) => [...root.querySelectorAll(selector)];

function esc(value) {
  return String(value ?? '').replace(/[&<>"']/g, char => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[char]));
}
function icon(id) { return `<svg><use href="#${id}"/></svg>`; }
function toast(text, type='success') {
  const item=document.createElement('div'); item.className='toast'+(type==='error'?' error':'');
  item.innerHTML=`${icon(type==='error'?'i-x':'i-check')}<span>${esc(text)}</span>`;
  $('#toastStack').append(item); setTimeout(()=>item.remove(),4000);
}
function isLive() { return dataMode==='live' || dataMode==='partial'; }
function fmtTime(value) {
  if (!value) return '—';
  const date=new Date(value);
  return Number.isNaN(date.getTime()) ? String(value) : date.toLocaleTimeString([], {hour:'2-digit',minute:'2-digit',second:'2-digit'});
}
function fmtJobTime(value) {
  if (!value) return '—';
  const date=new Date(value);
  return Number.isNaN(date.getTime()) ? String(value) : date.toLocaleString();
}
function setPage(page) {
  $$('.view').forEach(view=>view.classList.toggle('active',view.id===`view-${page}`));
  $$('.nav-link').forEach(nav=>nav.classList.toggle('active',nav.dataset.page===page));
  const labels={dashboard:'Overview',explorer:'Dead-letter queue',replays:'Replay jobs',connections:'Connectors',rules:'Masking rules'};
  $('#breadcrumbPage').textContent=labels[page]||'Overview';
  if(page==='explorer') renderExplorer(); if(page==='replays') renderJobs(); if(page==='rules') renderRulePreview();
  window.scrollTo({top:0,behavior:'smooth'});
}
function causeClass(cause) {
  return /timeout|size|malformed|missing|required|authorization/i.test(cause)?'critical':/503|schema|rate limit|5xx/i.test(cause)?'warning':'info';
}
function calcCounts() {
  const retryable=messages.filter(message=>message.status==='retryable').length;
  const blocked=messages.filter(message=>message.status==='blocked').length;
  const groups=new Set(messages.map(message=>(message.cause||'Unclassified').trim().toLowerCase()));
  return {total:messages.length,retryable,blocked,groups:groups.size,percent:messages.length?Math.round(retryable/messages.length*100):0};
}
function renderCauses() {
  const groups=new Map();
  for(const message of messages) {
    const name=String(message.cause||'Unclassified'); const key=name.toLowerCase();
    if(!groups.has(key)) groups.set(key,{name,desc:`${message.topic||'—'} · ${message.broker||'—'}`,count:0,retry:0});
    const group=groups.get(key); group.count++; if(message.status==='retryable') group.retry++;
  }
  const rows=[...groups.values()].sort((a,b)=>b.count-a.count).slice(0,5); const max=rows[0]?.count||1;
  $('#causeList').innerHTML=rows.map((group,index)=>{
    const retry=Math.round(group.retry/group.count*100);
    return `<div class="cause-row" data-cause="${esc(group.name)}"><span class="cause-num">0${index+1}</span><div class="cause-text"><b>${esc(group.name)}</b><small>${esc(group.desc)}</small></div><span class="cause-count">${group.count}</span><span class="cause-bar"><i style="width:${group.count/max*100}%;background:${causeClass(group.name)==='critical'?'#e98277':'#dfac70'}"></i></span><span class="cause-label ${retry?'retry':'block'}">${retry?`${retry}% retry`:'blocked'}</span></div>`;
  }).join('')||'<div class="empty-cell">No messages in this snapshot.</div>';
  $('#causeDescription').textContent=isLive()?'Groups derived from the current broker snapshot':'Groups derived from illustrative sample rows';
}
function getFilterValues(prefix='') {
  const ids=prefix==='explorer'?{q:'explorerSearch',broker:'explorerBrokerFilter',status:'explorerStatusFilter'}:{q:'searchInput',broker:'brokerFilter',status:'statusFilter'};
  return {q:($('#'+ids.q)?.value||'').trim().toLowerCase(),broker:$('#'+ids.broker)?.value||'all',status:$('#'+ids.status)?.value||'all'};
}
function filteredMessages(prefix='') {
  const filter=getFilterValues(prefix);
  return messages.filter(message=>{
    const hay=[message.id,message.topic,message.cause,message.broker,message.trace,message.key].join(' ').toLowerCase();
    return (!filter.q||hay.includes(filter.q))&&(filter.broker==='all'||message.broker===filter.broker)&&(filter.status==='all'||message.status===filter.status);
  });
}
function brokerHtml(broker) {
  const cls=broker==='RabbitMQ'?'rabbit':broker==='Redis Streams'?'redis':'';
  return `<span class="broker-tag"><i class="broker-dot ${cls}"></i>${esc(broker||'Unknown')}</span>`;
}
function causeHtml(cause) { return `<span class="cause-cell"><i class="severity-dot ${causeClass(cause||'')}"></i>${esc(cause||'Unclassified')}</span>`; }
function statusHtml(status) {
  const labels={retryable:'Retryable',blocked:'Blocked',queued:'Queued',replayed:'Replayed',completed:'Completed',partial:'Partial',failed:'Failed',running:'Running'};
  const style=status==='completed'?'replayed':status;
  return `<span class="status-pill status-${esc(style)}">${labels[status]||'Unknown'}</span>`;
}
function tableRows(list,bodyId) {
  const body=$('#'+bodyId); if(!body)return;
  body.innerHTML=list.map(message=>`<tr data-id="${esc(message.id)}"><td><input type="checkbox" class="row-check" data-id="${esc(message.id)}" ${selected.has(message.id)?'checked':''} aria-label="Select ${esc(message.id)}"></td><td><div class="msg-id-topic"><b>${esc(message.id)}</b><small>${esc(message.topic)}</small></div></td><td>${brokerHtml(message.broker)}</td><td>${causeHtml(message.cause)}</td><td><span class="attempt-count">${Number(message.attempts)||1}×</span></td><td><span class="first-seen">${esc(fmtTime(message.firstSeen))}</span></td><td>${statusHtml(message.status)}</td><td><button class="row-more" aria-label="Inspect ${esc(message.id)}">${icon('i-ellipsis')}</button></td></tr>`).join('')||'<tr><td colspan="8" class="empty-cell">No messages match these filters.</td></tr>';
}
function updateSelection() {
  $('#selectedCount').textContent=selected.size; $('#explorerSelectedCount').textContent=selected.size;
  const disabled=busy||!selected.size||dataMode==='configured-unavailable'||dataMode==='offline-demo';
  $('#replayTopBtn').disabled=disabled; $('#explorerReplayBtn').disabled=disabled;
}
function renderTables() {
  const counts=calcCounts(); const dashboard=filteredMessages('').slice(0,8);
  tableRows(dashboard,'messageRows'); tableRows(filteredMessages('explorer'),'explorerRows');
  $('#messageTotal').textContent=String(messages.length); $('#navCount').textContent=String(messages.length);
  $('#tableShowing').textContent=isLive()?`Showing ${dashboard.length} of ${messages.length} fetched messages · bounded snapshot`:`Showing ${dashboard.length} of ${messages.length} illustrative sample rows`;
  $('#explorerShowing').textContent=isLive()?`Showing ${filteredMessages('explorer').length} of ${messages.length} fetched messages`:`Showing ${filteredMessages('explorer').length} illustrative sample rows`;
  $('#explorerAll').textContent=counts.total; $('#explorerRetryable').textContent=counts.retryable; $('#explorerBlocked').textContent=counts.blocked; $('#explorerGroups').textContent=counts.groups;
  $('#selectAll').checked=dashboard.length>0&&dashboard.every(message=>selected.has(message.id));
  $('#explorerSelectAll').checked=filteredMessages('explorer').length>0&&filteredMessages('explorer').every(message=>selected.has(message.id));
  updateSelection();
}
function renderMetrics() {
  const counts=calcCounts();
  $('#metricDlqTitle').textContent=isLive()?'Messages fetched':dataMode==='demo'||dataMode==='offline-demo'?'Sample messages':'Messages fetched';
  $('#metricDlq').textContent=String(counts.total);
  $('#metricDlqFoot').textContent=isLive()?'Bounded broker snapshot · not total queue depth':dataMode==='demo'||dataMode==='offline-demo'?'Illustrative rows · not broker data':'No broker snapshot available';
  $('#metricGroupCount').textContent=String(counts.groups);
  $('#metricGroupFoot').textContent=isLive()?'Groups in fetched snapshot':'Groups in sample rows';
  $('#metricAutoCount').textContent=String(counts.groups);
  $('#metricRetryPercent').textContent=String(counts.percent);
  $('#retryProgress').style.width=`${counts.percent}%`;
  $('#metricRetryFoot').textContent=`${counts.retryable} retryable · heuristic from ${counts.total} rows`;
  const completed=jobs.filter(job=>['completed','partial'].includes(job.status));
  const total=completed.reduce((sum,job)=>sum+(Number(job.messages)||0),0);
  const succeeded=completed.reduce((sum,job)=>sum+(Number(job.succeeded)||0),0);
  $('#metricReplayRate').textContent=total?String(Math.round(succeeded/total*100)):'—';
  $('#metricReplayFoot').textContent=total?(isLive()?'Server job history · in-memory':'Illustrative sample jobs'):'No replay jobs recorded';
  $('#metricReplayCount').textContent=String(succeeded);
  if(isLive()) {
    $('#chartMetric').textContent=String(counts.total); $('#chartDelta').textContent='snapshot'; $('#chartMetricLabel').textContent='fetched';
  }
}
function renderDashboardTable() { renderTables(); }
function renderExplorer() { renderTables(); }
function renderAll() { renderStatus(); renderCauses(); renderMetrics(); renderTables(); renderJobs(); }

function getRuleSet() {
  const saved=localStorage.getItem('qd-mask-rules');
  return saved?new Set(JSON.parse(saved)):new Set(['email','phone','authorization','access_token','customerName',...customRules]);
}
function maskPayload(value,reveal=false,rulesOverride=null) {
  if(reveal)return value; const rules=rulesOverride||getRuleSet();
  const recurse=item=>{
    if(Array.isArray(item))return item.map(recurse);
    if(item&&typeof item==='object') {
      const out={}; for(const [key,child] of Object.entries(item)) {
        out[key]=[...rules].some(rule=>key.toLowerCase().includes(rule.toLowerCase()))?'••••••••':recurse(child);
      } return out;
    }
    return item;
  };
  return recurse(value);
}
function openDrawer(id) {
  const message=messages.find(item=>item.id===id); if(!message)return;
  payloadRevealed=false; $('#messageDrawer').classList.add('open'); $('#messageDrawer').setAttribute('aria-hidden','false'); $('#drawerBackdrop').classList.add('open'); renderDrawer(message);
}
function renderDrawer(message) {
  const payload=maskPayload(message.payload,payloadRevealed);
  const mapping=message.replayTarget?`<div class="detail-field"><span>Replay destination</span><b>${esc(message.replayTarget)}</b></div>`:'';
  $('#drawerContent').innerHTML=`<h2 class="drawer-title">${esc(message.topic)}</h2><div class="drawer-id">${esc(message.id)}</div><div class="drawer-tags">${brokerHtml(message.broker)} ${statusHtml(message.status)}</div><div class="drawer-section"><h3>DELIVERY DETAILS</h3><div class="detail-grid"><div class="detail-field"><span>Root cause</span><b>${esc(message.cause)}</b></div><div class="detail-field"><span>Attempts</span><b>${Number(message.attempts)||1} retries</b></div><div class="detail-field"><span>Partition / queue</span><b>${esc(message.partition)}</b></div><div class="detail-field"><span>Message key</span><b>${esc(message.key)}</b></div><div class="detail-field"><span>Trace ID</span><b>${esc(message.trace)}</b></div><div class="detail-field"><span>First seen</span><b>${esc(fmtTime(message.firstSeen))}</b></div>${mapping}</div></div><div class="drawer-section"><div class="payload-head"><h3>PAYLOAD PREVIEW</h3><button id="togglePayload">${icon('i-eye')} ${payloadRevealed?'Mask values':'Reveal values'}</button></div><pre class="payload-code">${esc(JSON.stringify(payload??{},null,2))}</pre><p class="drawer-footnote">${payloadRevealed?'Raw payload values are visible in this inspector.':'Sensitive fields are masked by the current browser rules.'}</p></div><div class="drawer-section"><h3>FAILURE CONTEXT</h3><div class="detail-field"><span>Classified cause</span><b>${esc(message.cause)}</b></div></div><div class="drawer-actions"><button class="button button-primary" id="drawerReplay" data-id="${esc(message.id)}">${icon('i-rotate')} Replay this message</button><button class="button button-secondary" id="drawerCopy">Copy ID</button></div>`;
  $('#togglePayload').addEventListener('click',()=>{payloadRevealed=!payloadRevealed;renderDrawer(message);});
  $('#drawerReplay').addEventListener('click',()=>{closeDrawer();openReplayModal([message.id]);});
  $('#drawerCopy').addEventListener('click',async()=>{try{await navigator.clipboard.writeText(message.id);toast('Message ID copied.');}catch{toast(`Message ID: ${message.id}`);}});
}
function closeDrawer() { $('#messageDrawer').classList.remove('open'); $('#messageDrawer').setAttribute('aria-hidden','true'); $('#drawerBackdrop').classList.remove('open'); }
function openReplayModal(ids=[...selected]) {
  if(!isLive()&&dataMode!=='demo') { toast('Replay is disabled while the local server or a configured broker is unavailable.','error'); return; }
  const valid=ids.filter(id=>messages.some(message=>message.id===id));
  if(!valid.length) { toast('Select at least one message to replay.','error'); return; }
  const entries=valid.map(id=>messages.find(message=>message.id===id));
  if(isLive()) {
    const missing=entries.filter(message=>!message.replayTarget);
    if(missing.length) { toast(`Replay blocked: configure destination mappings for ${[...new Set(missing.map(message=>message.topic))].join(', ')} first.`,'error'); return; }
    const destinations=[...new Set(entries.map(message=>`${message.broker}: ${message.topic} → ${message.replayTarget}`))];
    $('#modalDestination').textContent=destinations.join(' · ');
    $('#replayModalCopy').textContent='This publishes one copy per selected message. Original DLQ entries remain in place.';
    $('#replayWarning').textContent='This confirmation sends writes to the mapped broker destinations. Review the mappings above.';
    $('#confirmReplay').lastChild.textContent=' Publish copies';
  } else {
    $('#modalDestination').textContent='Local demo only · no broker target';
    $('#replayModalCopy').textContent='This demo will create a local sample job and change only sample rows.';
    $('#replayWarning').textContent='No message will be sent to Kafka, RabbitMQ, or Redis in demo mode.';
    $('#confirmReplay').lastChild.textContent=' Run demo';
  }
  $('#modalSelectedCount').textContent=String(valid.length); $('#replayModal').dataset.ids=JSON.stringify(valid);
  $('#replayModal').classList.add('open'); $('#replayModal').setAttribute('aria-hidden','false');
}
function closeModal() { $('#replayModal').classList.remove('open'); $('#replayModal').setAttribute('aria-hidden','true'); }
function makeRequestId() { return globalThis.crypto?.randomUUID?.().replaceAll('-','')||`qds_${Date.now()}_${Math.random().toString(16).slice(2)}`; }
async function completeReplay() {
  const ids=JSON.parse($('#replayModal').dataset.ids||'[]'); if(!ids.length||busy)return;
  if(!isLive()) {
    const affected=messages.filter(message=>ids.includes(message.id)); affected.forEach(message=>message.status='replayed');
    jobs.unshift({id:`demo_${Date.now()}`,name:`Demo replay · ${affected[0]?.broker||'sample'}`,broker:affected[0]?.broker||'Demo',queue:[...new Set(affected.map(message=>message.topic))].join(', '),started:'Just now · demo',messages:affected.length,succeeded:affected.length,failed:0,status:'completed',duration:'sample'});
    selected.clear(); closeModal(); renderAll(); toast(`${affected.length} sample message${affected.length===1?'':'s'} updated locally; no broker write occurred.`); return;
  }
  busy=true; $('#confirmReplay').disabled=true; updateSelection();
  try {
    const response=await fetch('/api/replay',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({requestId:makeRequestId(),ids})});
    const body=await response.json().catch(()=>({}));
    if(!response.ok) throw new Error(body.error||`Replay API returned HTTP ${response.status}`);
    const succeeded=Number(body.job?.succeeded)||0; const failed=Number(body.job?.failed)||0;
    selected.clear(); closeModal();
    toast(failed?`${succeeded} copies published; ${failed} failed. Originals remain in the DLQ.`:`${succeeded} copies published to mapped destinations. Originals remain in the DLQ.`,failed?'error':'success');
    await refreshBackend(true);
  } catch(error) {
    selected.clear(); closeModal(); renderTables();
    toast(`Replay outcome not confirmed: ${error.message}. Inspect the destination before retrying.`,'error');
  } finally { busy=false; $('#confirmReplay').disabled=false; updateSelection(); }
}
function download(filename,text,type='application/json') {
  const blob=new Blob([text],{type}); const link=document.createElement('a'); link.href=URL.createObjectURL(blob); link.download=filename; document.body.append(link); link.click(); link.remove(); setTimeout(()=>URL.revokeObjectURL(link.href),1500);
}
function exportMessages() {
  const visible=filteredMessages($('#view-explorer').classList.contains('active')?'explorer':'');
  const exported=visible.map(message=>maskPayload(message,false));
  download('queue-doctor-messages.json',JSON.stringify(exported,null,2)); toast(`Exported ${exported.length} ${isLive()?'broker-backed':'sample'} messages with masking applied.`);
}
function renderJobs() {
  const filter=$('#jobFilter')?.value||'all'; const list=jobs.filter(job=>filter==='all'||job.status===filter);
  $('#jobsList').innerHTML=list.map(job=>`<div class="job-row"><div class="job-name"><span class="job-icon">${icon('i-rotate')}</span><div><b>${esc(job.name||job.id)}</b><small>${esc(job.id)} · ${esc(job.started||fmtJobTime(job.createdAt))}</small></div></div><div class="job-cell"><span>${esc(job.queue||job.results?.map(result=>result.target).filter(Boolean).join(', ')||'—')}</span><small>${esc(job.broker||job.name||'—')}</small></div><div class="job-cell"><span>${Number(job.succeeded)||0}/${Number(job.messages)||0} published</span><small>${job.failed?`${Number(job.failed)} failed`:'No failures'}</small></div><div class="job-cell">${statusHtml(job.status)}<small>${esc(job.duration|| (isLive()?'server job':'sample'))}</small></div><button class="row-more job-actions" data-job="${esc(job.id)}" aria-label="Job details">${icon('i-ellipsis')}</button></div>`).join('')||'<div class="empty-job">No replay jobs in this view.</div>';
  $('#replayCount').textContent=String(jobs.length); $('#jobsToday').textContent=String(jobs.length); $('#replayedTotal').textContent=String(jobs.reduce((sum,job)=>sum+(Number(job.succeeded)||0),0));
  $('#jobSuccessRate').textContent=jobs.length?`${Math.round(jobs.reduce((sum,job)=>sum+(Number(job.succeeded)||0),0)/Math.max(1,jobs.reduce((sum,job)=>sum+(Number(job.messages)||0),0))*100)}%`:'—';
  $('#jobInProgress').textContent=String(jobs.filter(job=>job.status==='running').length);
  $('#replaySubtitle').textContent=isLive()?'Broker publish attempts recorded by the local server (in-memory history).':'Illustrative sample jobs; no broker writes have been made.';
  $('#metricReplayRate').textContent=$('#jobSuccessRate').textContent.replace('%','')||'—'; $('#metricReplayFoot').textContent=jobs.length?(isLive()?'Local server job history':'Illustrative sample jobs'):'No replay jobs recorded';
  $('#metricReplayCount').textContent=$('#replayedTotal').textContent;
}
function saveRules() {
  const rules=$$('input[data-rule]').filter(input=>input.checked).map(input=>input.dataset.rule);
  localStorage.setItem('qd-mask-rules',JSON.stringify(rules)); $('.rule-count').textContent=`${rules.length} active`; renderRulePreview(true); toast('Masking rules saved in this browser.');
}
function renderRulePreview(syncInputs=false) {
  const saved=getRuleSet(); if(syncInputs)$$('input[data-rule]').forEach(input=>input.checked=saved.has(input.dataset.rule));
  const active=new Set($$('input[data-rule]').filter(input=>input.checked).map(input=>input.dataset.rule));
  const sample={orderId:'ord_7f42a',customerEmail:'maya.chen@example.com',customerName:'Maya Chen',phone:'+1 415 555 0184',authorization:'Bearer sample-token',access_token:'sample-token',amount:128.5};
  $('#maskPreviewCode').textContent=JSON.stringify(maskPayload(sample,false,active),null,2); $('.rule-count').textContent=`${active.size} active`;
}
function addMaskRule() {
  const key=prompt('Enter the exact JSON key to mask (for example: accountId):'); if(!key)return;
  const clean=key.trim().replace(/[<>"']/g,''); if(!clean)return;
  if(!customRules.includes(clean))customRules.push(clean);
  const rules=[...getRuleSet(),clean]; localStorage.setItem('qd-mask-rules',JSON.stringify([...new Set(rules)]));
  const row=document.createElement('div'); row.className='rule-row';
  row.innerHTML=`<span class="rule-grip">⠿</span><span class="rule-key"><code>${esc(clean)}</code><small>Exact key · JSON</small></span><span class="mask-preview">••••••••</span><label class="switch"><input type="checkbox" checked data-rule="${esc(clean)}"><span></span></label>`;
  $('.rule-list').append(row); renderRulePreview(); toast(`Masking rule “${clean}” added.`);
}
function importJson(file) {
  if(isLive()) { toast('JSON import is demo-only and cannot be replayed to a broker.','error'); return; }
  const reader=new FileReader(); reader.onload=()=>{
    try {
      const parsed=JSON.parse(reader.result); const incoming=Array.isArray(parsed)?parsed:parsed.messages;
      if(!Array.isArray(incoming))throw new Error('Expected an array of messages.'); let count=0;
      for(const [index,raw] of incoming.slice(0,500).entries()) {
        if(!raw||typeof raw!=='object')continue;
        const broker=['Kafka','RabbitMQ','Redis Streams'].includes(raw.broker)?raw.broker:'Kafka';
        messages.unshift({id:String(raw.id||raw.messageId||`import_${Date.now()}_${index}`).slice(0,100),topic:String(raw.topic||raw.queue||'imported.sample').slice(0,120),broker,cause:String(raw.cause||raw.error||'Imported sample').slice(0,120),attempts:Math.max(1,Number(raw.attempts)||1),firstSeen:String(raw.firstSeen||'Imported').slice(0,40),status:['blocked','replayed','retryable'].includes(raw.status)?raw.status:'retryable',partition:String(raw.partition||raw.queue||'imported'),key:String(raw.key||raw.id||'unknown'),trace:String(raw.trace||'not-provided'),payload:raw.payload&&typeof raw.payload==='object'?raw.payload:raw}); count++;
      }
      if(!count)throw new Error('No valid message objects were found.'); renderAll(); toast(`Imported ${count} messages into the local demo.`);
    } catch(error) { toast(`Import failed: ${error.message}`,'error'); }
  }; reader.readAsText(file);
}
function setConnectorStatus(elementId,check,label) {
  const element=$('#'+elementId); if(!element)return;
  const state=!healthSnapshot?'offline':!check?.configured?'demo':check.connected?'connected':'offline';
  element.className=`connector-status ${state==='connected'?'status-connected':state==='offline'?'status-offline':'status-demo'}`;
  const text=!healthSnapshot?'Server offline':!check?.configured?'Not configured':check.connected?`Connected · ${check.targets} source${check.targets===1?'':'s'}`:`Configured · unavailable`;
  element.innerHTML=`<i></i> ${esc(text)}`;
  const aliasId=label==='Kafka'?'kafkaAlias':label==='RabbitMQ'?'rabbitAlias':'redisAlias';
  const countId=label==='Kafka'?'kafkaTargetCount':label==='RabbitMQ'?'rabbitTargetCount':'redisTargetCount';
  $('#'+aliasId).textContent=check?.configured?(check.connected?'Local endpoint':'Configured'):'Not configured';
  $('#'+countId).textContent=`${Number(check?.targets)||0} ${label==='Kafka'?'topics':label==='RabbitMQ'?'queues':'streams'}`;
}
function renderStatus() {
  const modes={live:['Live · broker snapshot','live','Broker data loaded from connected adapters.'],partial:['Partial · broker snapshot','partial','Some configured adapters could not be read.'],demo:['Demo · sample data','demo','No broker is configured. Showing illustrative rows.'], 'configured-unavailable':['Configured · broker offline','offline','Broker settings exist, but none of the configured brokers responded.'],unavailable:['Broker data unavailable','offline','The server could not return a broker message snapshot.'],'offline-demo':['Server offline · sample data','offline','Local API unavailable; the visible rows are illustrative samples.']};
  const [label,pill,subtitle]=modes[dataMode]||modes.demo;
  $$('.saved-view').forEach(node=>node.hidden=isLive()||dataMode==='configured-unavailable'||dataMode==='unavailable');
  $('#modeText').textContent=label; $('#envPill').lastChild.textContent=` ${pill}`; $('#dashboardSubtitle').textContent=subtitle;
  $('#workspaceHealth').textContent=isLive()?'Broker-connected workspace':dataMode==='demo'?'Demo environment':dataMode==='offline-demo'?'Server unavailable':'Broker unavailable';
  const connected=(healthSnapshot?.brokers||[]).filter(broker=>broker.connected).length;
  $('#workspaceHealthDetail').textContent=isLive()?`${connected} broker adapter${connected===1?'':'s'} connected`:dataMode==='demo'?'No broker configured':'No connected broker';
  $('#healthPulse').className=`pulse-dot ${isLive()?'health-live':'health-offline'}`;
  $('#modeLabel').classList.toggle('mode-offline',dataMode==='offline-demo'||dataMode==='configured-unavailable'||dataMode==='unavailable');
  $('#footerMode').textContent=isLive()?'Broker snapshot':dataMode==='demo'||dataMode==='offline-demo'?'Demo data':'Broker unavailable';
  $('#footerStatus').textContent=isLive()?'Real broker rows · bounded snapshot':dataMode==='demo'?'Illustrative sample rows · no broker connected':dataMode==='offline-demo'?'Sample rows only · local API unavailable':'No broker snapshot available';
  $$('.footerModeMirror').forEach(node=>node.textContent=isLive()?'Broker snapshot':'Demo data');
  $$('.footerStatusMirror').forEach(node=>node.textContent=$('#footerStatus').textContent);
  $('#footerDot').className=`footer-dot ${isLive()?'health-live':'health-offline'}`;
  $('#attentionNotice').hidden=isLive()||dataMode!=='demo'; $('#chartBox').hidden=isLive()||dataMode==='configured-unavailable'||dataMode==='unavailable'; $('#chartLiveNote').hidden=!isLive()&&dataMode!=='configured-unavailable'&&dataMode!=='unavailable';
  $('#chartSubtitle').innerHTML=isLive()?'Current fetched snapshot · no historical telemetry <span class="chart-legend"><i></i> Snapshot <i class="legend-replayed"></i> No time series</span>':'Illustrative sample trend · not broker telemetry <span class="chart-legend"><i></i> Failed <i class="legend-replayed"></i> Replayed</span>';
  $('#chartFootNote').textContent=isLive()?'No time-series data is exposed by the adapters':dataMode==='demo'||dataMode==='offline-demo'?'Demo series · no live metrics':'Broker data unavailable';
  $('.chart-foot > span:first-child').hidden=isLive()||dataMode==='configured-unavailable'||dataMode==='unavailable'; $('.chart-foot-sep').hidden=isLive()||dataMode==='configured-unavailable'||dataMode==='unavailable';
  $('#messagePanelTitle').textContent=isLive()?'Broker-backed messages':dataMode==='demo'||dataMode==='offline-demo'?'Sample dead-letter messages':'Broker messages unavailable';
  $('#exploreFooter').textContent=isLive()?'Explore fetched messages':'Explore sample messages';
  $('#importBtn').disabled=isLive(); $('#importBtn').title=isLive()?'JSON import is available in demo mode only':'Import sample JSON for local demo use';
  const checks=new Map((healthSnapshot?.brokers||[]).map(check=>[check.broker,check]));
  setConnectorStatus('connectorKafkaStatus',checks.get('Kafka'),'Kafka');
  setConnectorStatus('connectorRabbitStatus',checks.get('RabbitMQ'),'RabbitMQ');
  setConnectorStatus('connectorRedisStatus',checks.get('Redis Streams'),'Redis Streams');
  updateSelection();
}
async function refreshBackend(silent=false) {
  const button=$('#refreshBtn'); if(button)button.disabled=true;
  try {
    const healthResponse=await fetch('/api/health',{headers:{accept:'application/json'}});
    if(!healthResponse.ok)throw new Error(`Health API HTTP ${healthResponse.status}`);
    healthSnapshot=await healthResponse.json();
    if(healthSnapshot.mode==='demo') {
      dataMode='demo'; messages=[...demoMessages]; jobs=[...demoJobs];
    } else if(healthSnapshot.mode==='configured-unavailable') {
      dataMode='configured-unavailable'; messages=[]; jobs=[];
    } else {
      try {
        const [messagesResponse,jobsResponse]=await Promise.all([fetch('/api/messages?limit=250'),fetch('/api/jobs')]);
        const messageBody=await messagesResponse.json().catch(()=>({}));
        if(!messagesResponse.ok) {
          dataMode='unavailable'; messages=[];
        } else {
          dataMode=messageBody.mode==='partial'||healthSnapshot.mode==='partial'?'partial':'live';
          messages=Array.isArray(messageBody.messages)?messageBody.messages:[];
        }
        if(jobsResponse.ok) { const jobBody=await jobsResponse.json().catch(()=>({})); jobs=Array.isArray(jobBody.jobs)?jobBody.jobs:[]; }
      } catch {
        dataMode='unavailable'; messages=[]; jobs=[];
      }
    }
  } catch {
    healthSnapshot=null; dataMode='offline-demo'; messages=[...demoMessages]; jobs=[...demoJobs];
  }
  selected.clear(); renderAll(); if(button)button.disabled=false;
  if(!silent&&dataMode==='offline-demo')toast('The local API is unreachable. Showing sample data only.','error');
  else if(!silent&&dataMode==='configured-unavailable')toast('Configured broker endpoints did not respond. Sample rows are hidden.','error');
  else if(!silent&&dataMode==='unavailable')toast('Broker snapshot could not be loaded; sample rows are hidden.','error');
  else if(!silent&&isLive())toast(`Loaded ${messages.length} broker-backed messages.`);
}
function bind() {
  $$('.nav-link').forEach(button=>button.addEventListener('click',()=>setPage(button.dataset.page)));
  $$('[data-page]:not(.nav-link)').forEach(button=>button.addEventListener('click',()=>setPage(button.dataset.page)));
  $('#searchInput').addEventListener('input',renderDashboardTable); $('#brokerFilter').addEventListener('change',renderDashboardTable); $('#statusFilter').addEventListener('change',renderDashboardTable);
  $('#explorerSearch').addEventListener('input',renderExplorer); $('#explorerBrokerFilter').addEventListener('change',renderExplorer); $('#explorerStatusFilter').addEventListener('change',renderExplorer); $('#jobFilter').addEventListener('change',renderJobs);
  document.addEventListener('click',event=>{
    const row=event.target.closest('.message-table tbody tr');
    if(row&&!event.target.closest('input')&&(!event.target.closest('button')||event.target.closest('.row-more')))openDrawer(row.dataset.id);
    const more=event.target.closest('.row-more'); if(more?.dataset.job)toast(`Replay job ${more.dataset.job} is listed in local server history.`);
    const cluster=event.target.closest('.cause-row'); if(cluster){setPage('explorer');$('#explorerSearch').value=cluster.dataset.cause;renderExplorer();}
  });
  document.addEventListener('change',event=>{
    if(event.target.matches('input[data-rule]'))renderRulePreview(false);
    if(event.target.matches('.row-check')){if(event.target.checked)selected.add(event.target.dataset.id);else selected.delete(event.target.dataset.id);updateSelection();}
    if(event.target.id==='selectAll'||event.target.id==='explorerSelectAll'){
      const list=filteredMessages(event.target.id==='explorerSelectAll'?'explorer':'').slice(0,event.target.id==='selectAll'?8:messages.length);
      list.forEach(message=>event.target.checked?selected.add(message.id):selected.delete(message.id)); renderTables();
    }
  });
  $('#replayTopBtn').addEventListener('click',()=>openReplayModal()); $('#explorerReplayBtn').addEventListener('click',()=>openReplayModal()); $('#confirmReplay').addEventListener('click',completeReplay);
  $$('[data-close-modal]').forEach(button=>button.addEventListener('click',closeModal)); $('#replayModal').addEventListener('click',event=>{if(event.target.id==='replayModal')closeModal();});
  $('#exportBtn').addEventListener('click',exportMessages); $('#explorerExport').addEventListener('click',exportMessages);
  $('#replayExport').addEventListener('click',()=>download('queue-doctor-replay-jobs.json',JSON.stringify(jobs,null,2)));
  $('#importBtn').addEventListener('click',()=>$('#jsonImport').click()); $('#jsonImport').addEventListener('change',event=>{if(event.target.files[0])importJson(event.target.files[0]);event.target.value='';});
  $('#closeDrawer').addEventListener('click',closeDrawer); $('#drawerBackdrop').addEventListener('click',closeDrawer); $('#saveRules').addEventListener('click',saveRules); $('#addRule').addEventListener('click',addMaskRule);
  $$('.connector-setup').forEach(button=>button.addEventListener('click',()=>toast(`Set ${button.dataset.connector} connection variables in .env, then restart the local server.`)));
  $('#addConnector').addEventListener('click',()=>toast('Copy .env.example to .env, configure adapter URLs and replay mappings, then restart the server.'));
  $$('[data-open-group]').forEach(button=>button.addEventListener('click',()=>{setPage('explorer');$('#explorerSearch').value='payments.retry';renderExplorer();}));
  $('.notice-dismiss').addEventListener('click',()=>{$('#attentionNotice').hidden=true;});
  $('#readmeLink').addEventListener('click',event=>{event.preventDefault();toast('See README.md for local setup, adapter mappings, and test commands.');});
  $('#refreshBtn').addEventListener('click',()=>refreshBackend());
  document.addEventListener('keydown',event=>{if((event.metaKey||event.ctrlKey)&&event.key.toLowerCase()==='k'){event.preventDefault();($('#view-explorer').classList.contains('active')?$('#explorerSearch'):$('#searchInput')).focus();}if(event.key==='Escape'){closeModal();closeDrawer();}});
}

bind(); renderAll(); renderRulePreview(true); refreshBackend(true);
