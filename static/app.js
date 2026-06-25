const state = { recent: [], latest: null, rpcId: 1, pending: new Map(), ws: null, streams: [], streamStatus: {}, active: 'BTC_USDT_15m' };

const $ = (id) => document.getElementById(id);
const fmtTime = (sec) => sec ? new Date(sec * 1000).toLocaleString() : '--';
const num = (v) => Number.parseFloat(v || '0');
const splitStream = (key) => { const i = key.lastIndexOf('_'); return { contract: key.slice(0, i), interval: key.slice(i + 1) }; };

function setStatus(text, ok=false) { const el = $('status'); el.textContent = text; el.className = `status ${ok ? 'connected' : 'disconnected'}`; }
function activeParts() { return splitStream(state.active); }
function isActive(row) { return row && row.stream_key === state.active; }

function renderStreams() {
  const select = $('stream-select');
  const keys = state.streams.map(s => s.stream_key);
  if (!keys.includes(state.active) && keys.length) state.active = keys[0];
  select.innerHTML = keys.map(k => `<option value="${k}" ${k===state.active?'selected':''}>${k}</option>`).join('');
  $('streams-count').textContent = keys.length;
  const totals = Object.values(state.streamStatus || {}).reduce((a,s) => ({updates:a.updates+(s.updates||0), finals:a.finals+(s.finals||0)}), {updates:0, finals:0});
  $('updates').textContent = totals.updates;
  $('finals').textContent = totals.finals;
}

function updateLatest(row) {
  if (!isActive(row)) return;
  state.latest = row;
  $('latest-price').textContent = row.close;
  $('latest-meta').textContent = `${row.stream_key} · ${fmtTime(row.kline_time)} · window_closed=${Boolean(row.window_closed)}`;
  $('latest-event').textContent = `event_id: ${row.event_id || '--'}`;
  $('o').textContent = row.open; $('h').textContent = row.high; $('l').textContent = row.low; $('v').textContent = row.volume ?? '--';
}

function upsertFinal(row) {
  if (!isActive(row)) return;
  const idx = state.recent.findIndex(x => x.kline_time === row.kline_time && x.stream_key === row.stream_key);
  if (idx >= 0) state.recent[idx] = row; else state.recent.push(row);
  state.recent.sort((a,b) => a.kline_time - b.kline_time);
  state.recent = state.recent.slice(-80);
  renderFinals();
}

function renderFinals() {
  $('final-table').innerHTML = state.recent.slice(-20).reverse().map(r => `
    <tr><td>${fmtTime(r.kline_time)}</td><td>${r.open}</td><td>${r.high}</td><td>${r.low}</td><td>${r.close}</td><td>${r.volume ?? '--'}</td><td>${r.finalized_by ?? '--'}</td><td class="event-id">${r.event_id ?? '--'}</td></tr>
  `).join('');
  drawChart();
}

function drawChart() {
  const canvas = $('chart'), ctx = canvas.getContext('2d'), w = canvas.width, h = canvas.height;
  ctx.clearRect(0,0,w,h); ctx.fillStyle = '#0b1020'; ctx.fillRect(0,0,w,h);
  const data = state.recent.slice(-60);
  if (!data.length) { ctx.fillStyle = '#8fa1d1'; ctx.fillText('等待最终 K 线...', 24, 32); return; }
  const maxP = Math.max(...data.map(r=>num(r.high))), minP = Math.min(...data.map(r=>num(r.low)));
  const pad=28, span=Math.max(maxP-minP,1), xStep=(w-pad*2)/Math.max(data.length,1), y=(p)=>h-pad-((p-minP)/span)*(h-pad*2);
  ctx.strokeStyle='rgba(255,255,255,.08)'; for(let i=0;i<5;i++){const yy=pad+i*(h-pad*2)/4;ctx.beginPath();ctx.moveTo(pad,yy);ctx.lineTo(w-pad,yy);ctx.stroke();}
  data.forEach((r,i)=>{const x=pad+i*xStep+xStep/2, o=num(r.open), c=num(r.close); ctx.strokeStyle=c>=o?'#39d98a':'#ff6b6b'; ctx.fillStyle=ctx.strokeStyle; ctx.beginPath();ctx.moveTo(x,y(num(r.high)));ctx.lineTo(x,y(num(r.low)));ctx.stroke(); const by=Math.min(y(o),y(c)), bh=Math.max(Math.abs(y(c)-y(o)),2); ctx.fillRect(x-Math.max(3,xStep*.25),by,Math.max(6,xStep*.5),bh);});
  ctx.fillStyle='#8fa1d1'; ctx.font='14px sans-serif'; ctx.fillText(`High ${maxP.toFixed(2)}`,pad,20); ctx.fillText(`Low ${minP.toFixed(2)}`,pad,h-8);
}

async function loadActiveData() {
  const {contract, interval} = activeParts();
  const [recent, latest] = await Promise.all([rpc('kline.recent', {contract, interval, limit:80}), rpc('kline.latest', {contract, interval})]);
  state.recent = recent || []; renderFinals(); updateLatest(latest);
}

function rpc(method, params={}) {
  const id = state.rpcId++;
  state.ws.send(JSON.stringify({jsonrpc:'2.0', id, method, params}));
  return new Promise((resolve, reject) => state.pending.set(id, {resolve, reject}));
}

function handleStatusPayload(p) { if (p.streams) state.streams = p.streams; if (p.stream_status) state.streamStatus = p.stream_status; renderStreams(); }

function connectWs() {
  const proto = location.protocol === 'https:' ? 'wss' : 'ws';
  const ws = new WebSocket(`${proto}://${location.host}/ws`); state.ws = ws;
  ws.onopen = () => setStatus('前端 WS 已连接', true);
  ws.onclose = () => { setStatus('连接断开，重连中...', false); setTimeout(connectWs, 1500); };
  ws.onerror = () => setStatus('WebSocket 错误', false);
  ws.onmessage = async (ev) => {
    const msg = JSON.parse(ev.data);
    if (msg.id && state.pending.has(msg.id)) { const p=state.pending.get(msg.id); state.pending.delete(msg.id); msg.error?p.reject(msg.error):p.resolve(msg.result); return; }
    if (msg.method === 'server.hello') { handleStatusPayload(msg.params); state.recent = (msg.params.recent||[]).filter(isActive); updateLatest(msg.params.latest); renderFinals(); }
    else if (msg.method === 'stream.status') { await rpc('server.status').then(handleStatusPayload).catch(()=>{}); }
    else if (msg.method === 'gate.status') { await rpc('server.status').then(handleStatusPayload).catch(()=>{}); }
    else if (msg.method === 'kline.update') updateLatest(msg.params);
    else if (msg.method === 'kline.final') upsertFinal(msg.params);
  };
}

$('stream-select').addEventListener('change', async (e)=>{ state.active=e.target.value; state.recent=[]; renderFinals(); await loadActiveData(); });
$('reload-btn').addEventListener('click', loadActiveData);
connectWs();
