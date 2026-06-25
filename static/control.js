const state = { rpcId: 1, pending: new Map(), ws: null, streams: [], status: {} };
const $ = (id) => document.getElementById(id);

function setStatus(text, ok=false) { const el=$('status'); el.textContent=text; el.className=`status ${ok?'connected':'disconnected'}`; }
function log(obj) { $('result').textContent = typeof obj === 'string' ? obj : JSON.stringify(obj, null, 2); }

function rpc(method, params={}) {
  const id = state.rpcId++;
  state.ws.send(JSON.stringify({jsonrpc:'2.0', id, method, params}));
  return new Promise((resolve, reject) => state.pending.set(id, {resolve, reject}));
}

function renderStreams() {
  $('streams-table').innerHTML = state.streams.map(s => {
    const st = state.status[s.stream_key] || {};
    return `<tr>
      <td>${s.stream_key}</td><td>${s.contract}</td><td>${s.interval}</td>
      <td>${st.connected ? 'yes' : 'no'}</td><td>${st.updates ?? 0}</td><td>${st.finals ?? 0}</td><td>${st.last_error ?? ''}</td>
    </tr>`;
  }).join('');
}

async function refresh() {
  const res = await rpc('stream.list');
  state.streams = res.streams || [];
  state.status = res.status || {};
  renderStreams();
}

function connectWs() {
  const proto = location.protocol === 'https:' ? 'wss' : 'ws';
  const ws = new WebSocket(`${proto}://${location.host}/ws`); state.ws=ws;
  ws.onopen = async () => { setStatus('前端 WS 已连接', true); await refresh(); };
  ws.onclose = () => { setStatus('连接断开，重连中...', false); setTimeout(connectWs, 1500); };
  ws.onerror = () => setStatus('WebSocket 错误', false);
  ws.onmessage = async (ev) => {
    const msg = JSON.parse(ev.data);
    if (msg.id && state.pending.has(msg.id)) { const p=state.pending.get(msg.id); state.pending.delete(msg.id); msg.error?p.reject(msg.error):p.resolve(msg.result); return; }
    if (['server.hello','stream.status','gate.status'].includes(msg.method)) await refresh().catch(()=>{});
  };
}

$('add-stream').addEventListener('click', async () => {
  const contract = $('contract').value.trim().toUpperCase();
  const interval = $('interval').value.trim();
  if (!contract || !interval) return log('contract 和 interval 必填');
  try {
    const res = await rpc('stream.add', {contract, interval});
    log(res);
    await refresh();
  } catch (e) { log(e); }
});

connectWs();
