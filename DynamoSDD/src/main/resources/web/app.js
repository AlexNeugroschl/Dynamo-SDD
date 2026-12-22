'use strict';

const $ = (id) => document.getElementById(id);
let context = null;
let loadedKey = null;
let busy = false;

function notify(message, error = false) {
  const notice = $('notice');
  notice.textContent = message;
  notice.className = error ? 'error' : 'success';
  notice.hidden = false;
}

async function request(path, options = {}) {
  const response = await fetch(path, { ...options, headers: { 'Content-Type': 'application/json', ...options.headers }, signal: AbortSignal.timeout(10000) });
  const text = await response.text();
  let result;
  try { result = text ? JSON.parse(text) : {}; } catch { throw new Error(`Unexpected response (${response.status})`); }
  if (!response.ok) {
    const error = new Error(result.error || `Request failed (${response.status})`);
    error.status = response.status;
    throw error;
  }
  return result;
}

async function action(fn) {
  if (busy) return;
  busy = true;
  document.querySelectorAll('button, input, textarea, select').forEach((control) => { control.disabled = true; });
  $('notice').hidden = true;
  try { await fn(); }
  catch (error) { notify(error.message || 'Unable to contact this node.', true); }
  finally {
    busy = false;
    document.querySelectorAll('button, input, textarea, select').forEach((control) => { control.disabled = false; });
  }
}

function setContext(value, key) {
  context = value || null;
  loadedKey = key;
  $('context-value').textContent = context || 'No context for this key.';
  $('context-status').textContent = context ? 'Using causal context from the last successful operation.' : 'New causal root. Read first to update an existing value.';
}

function toBase64(text) {
  const bytes = new TextEncoder().encode(text);
  const chunks = [];
  for (let offset = 0; offset < bytes.length; offset += 8192) chunks.push(String.fromCharCode(...bytes.subarray(offset, offset + 8192)));
  return btoa(chunks.join(''));
}

function decodeValue(base64) {
  const bytes = Uint8Array.from(atob(base64), (char) => char.charCodeAt(0));
  try { return { text: new TextDecoder('utf-8', { fatal: true }).decode(bytes), binary: false, size: bytes.length }; }
  catch { return { text: '(Binary value — use Base64 to inspect or edit these bytes.)', binary: true, size: bytes.length }; }
}

function renderVersions(versions) {
  $('versions').replaceChildren();
  $('version-count').textContent = `${versions.length} ${versions.length === 1 ? 'version' : 'versions'}`;
  if (!versions.length) {
    const empty = document.createElement('p'); empty.className = 'empty'; empty.textContent = 'No stored versions returned.'; $('versions').append(empty);
  }
  versions.forEach((version, index) => {
    const decoded = decodeValue(version.value);
    const article = document.createElement('article'); article.className = 'version';
    const top = document.createElement('div'); top.className = 'version-title';
    const title = document.createElement('strong'); title.textContent = `Version ${index + 1}`;
    const meta = document.createElement('span'); meta.className = 'muted'; meta.textContent = `${decoded.size.toLocaleString()} bytes · ${version.writer || 'unknown writer'}`;
    top.append(title, meta);
    const data = document.createElement('pre'); data.textContent = decoded.text;
    const tools = document.createElement('div'); tools.className = 'version-tools';
    const use = document.createElement('button'); use.type = 'button'; use.className = 'subtle'; use.textContent = 'Use as merge starting point';
    use.addEventListener('click', () => { $('encoding').value = decoded.binary ? 'base64' : 'text'; $('value').value = decoded.binary ? version.value : decoded.text; $('value').focus(); });
    const show = document.createElement('button'); show.type = 'button'; show.className = 'subtle'; show.textContent = 'Show Base64';
    let base64Visible = false;
    show.addEventListener('click', () => { base64Visible = !base64Visible; data.textContent = base64Visible ? version.value : decoded.text; show.textContent = base64Visible ? 'Show UTF-8' : 'Show Base64'; });
    tools.append(use, show);
    const details = document.createElement('details');
    const summary = document.createElement('summary'); summary.textContent = 'Vector clock';
    const clock = document.createElement('pre'); clock.textContent = JSON.stringify(version.clock, null, 2); details.append(summary, clock);
    article.append(top, data, tools, details); $('versions').append(article);
  });
}

async function readObject(announce = true) {
  const key = $('key').value;
  if (!key.trim()) throw new Error('Enter a nonblank key.');
  try {
    const result = await request(`/v1/kv?key=${encodeURIComponent(key)}`);
    setContext(result.context, key); renderVersions(result.versions || []);
    if (announce) notify(result.versions.length > 1 ? 'Concurrent versions found. Merge their values and write with this context.' : 'Object read successfully.');
  } catch (error) {
    if (error.status === 404) { setContext(null, key); renderVersions([]); }
    throw error;
  }
}

$('key').addEventListener('input', () => {
  if ($('key').value !== loadedKey) { setContext(null, null); $('version-count').textContent = 'No key loaded'; $('versions').replaceChildren(); }
});
$('read').addEventListener('click', () => action(readObject));
$('reset-context').addEventListener('click', () => setContext(null, $('key').value));
$('object-form').addEventListener('submit', (event) => {
  event.preventDefault();
  action(async () => {
    const key = $('key').value;
    if (!key.trim()) throw new Error('Enter a nonblank key.');
    const value = $('encoding').value === 'base64' ? $('value').value.trim() : toBase64($('value').value);
    let size;
    try { size = atob(value).length; } catch { throw new Error('Value is not valid Base64.'); }
    if (size >= 1048576) throw new Error('Values must be smaller than 1,048,576 bytes.');
    const result = await request('/v1/kv', { method: 'PUT', body: JSON.stringify({ key, value, context: loadedKey === key ? context : null }) });
    setContext(result.context, key);
    notify(`Write acknowledged (${size.toLocaleString()} bytes). Read the key to inspect its current versions.`);
  });
});

async function refreshCluster() {
  const cluster = await request('/admin/cluster');
  const active = cluster.active || [];
  const assignments = cluster.assignments || {};
  const failures = cluster.localFailures || {};
  $('cluster-summary').textContent = `${active.length} active members · ${Object.keys(assignments).length} fixed partitions · responding node: ${typeof cluster.node === 'string' ? cluster.node : cluster.node?.id || 'unknown'}`;
  $('connection').textContent = 'Node connected'; $('connection').className = 'pill connected';
  $('members').replaceChildren();
  active.forEach((member) => {
    const row = document.createElement('tr');
    const owned = Object.values(assignments).filter((id) => id === member.id).length;
    const failed = Array.isArray(failures) ? failures.includes(member.id) : Boolean(failures[member.id]);
    [member.id, member.url, String(owned), failed ? 'Locally unreachable' : 'No local failure'].forEach((value) => { const cell = document.createElement('td'); cell.textContent = value; row.append(cell); });
    const cell = document.createElement('td'); const remove = document.createElement('button'); remove.type = 'button'; remove.className = 'subtle danger'; remove.textContent = 'Remove';
    remove.addEventListener('click', () => {
      if (!window.confirm(`Remove ${member.id} from membership? Its process and retained data will remain.`)) return;
      action(async () => { await request('/admin/remove', { method: 'POST', body: JSON.stringify({ id: member.id }) }); await refreshCluster(); notify(`Removed ${member.id} from membership.`); });
    });
    cell.append(remove); row.append(cell); $('members').append(row);
  });
  $('history').textContent = JSON.stringify(cluster.events || cluster.history || [], null, 2);
}

$('refresh-cluster').addEventListener('click', () => action(refreshCluster));
$('join-form').addEventListener('submit', (event) => {
  event.preventDefault();
  action(async () => { const id = $('join-id').value.trim(); await request('/admin/join', { method: 'POST', body: JSON.stringify({ id, url: $('join-url').value.trim().replace(/\/$/, '') }) }); await refreshCluster(); notify(`Joined ${id}. Partition transfer proceeds in the background.`); });
});

async function initialize() {
  try { await refreshCluster(); } catch (error) { $('connection').textContent = 'Node unavailable'; notify(error.message, true); }
  try {
    const settings = await request('/admin/settings');
    const url = new URL(settings.grafanaUrl);
    if (url.protocol === 'http:' || url.protocol === 'https:') { $('grafana-link').href = url.href; $('grafana-link').hidden = false; }
  } catch { $('observability').append(document.createTextNode('Grafana link is unavailable. Check the node configuration.')); }
}
initialize();
