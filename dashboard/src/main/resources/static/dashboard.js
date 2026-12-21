'use strict';
// Three parts: diagram (SVG), state (what we know about the architecture) and player (event queue).
// All text coming from the server goes in through textContent, never as HTML.

const $ = id => document.getElementById(id);
const SVG = 'http://www.w3.org/2000/svg';
const T1 = 'outbox.event.Person', T2 = 'legacy.public.tb_pes';

function svg(tag, attrs, parent, text) {
  const el = document.createElementNS(SVG, tag);
  for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, v);
  if (text !== undefined) el.textContent = text;
  parent?.append(el);
  return el;
}
function html(tag, className, text) {
  const el = document.createElement(tag);
  if (className) el.className = className;
  if (text !== undefined) el.textContent = text;
  return el;
}

// ---------------------------------------------------------------- Diagram

const diagram = $('diagram');
const defs = svg('defs', {}, diagram);
const tip = svg('marker', { id: 'tip', viewBox: '0 0 10 10', refX: 9, refY: 5, markerWidth: 7, markerHeight: 7, orient: 'auto' }, defs);
svg('path', { d: 'M0 0L10 5L0 10z', style: 'fill:var(--text-2)' }, tip);

svg('rect', { class: 'group', x: 700, y: 36, width: 240, height: 500, rx: 10 }, diagram);
svg('text', { class: 'label', x: 712, y: 26 }, diagram, 'Kafka');
svg('text', { class: 'label', x: 20, y: 60 }, diagram, 'Phase 1: outbox CDC');
svg('text', { class: 'label', x: 20, y: 270 }, diagram, 'Phase 2: table CDC');

// services: containers that, if they go down, take the node down.
const NODES = {
  api:        { x: 20,   y: 76,  w: 170, h: 120, name: 'person-service', services: ['person-service'] },
  personDb:   { x: 250,  y: 76,  w: 170, h: 120, name: 'person_db', services: ['postgres'] },
  legacyApp:  { x: 20,   y: 286, w: 170, h: 120, name: 'legacy system', services: [] },
  legacyDb:   { x: 250,  y: 286, w: 170, h: 120, name: 'legacy_db', services: ['postgres'] },
  connect:    { x: 480,  y: 76,  w: 170, h: 330, name: 'Debezium', services: ['connect'] },
  t1:         { x: 715,  y: 76,  w: 210, h: 120, name: T1, services: ['kafka'] },
  t2:         { x: 715,  y: 286, w: 210, h: 120, name: T2, services: ['kafka'] },
  dlt:        { x: 715,  y: 436, w: 210, h: 84,  name: 'Dead letter topics', services: ['kafka'] },
  consumer:   { x: 990,  y: 76,  w: 170, h: 330, name: 'registry-consumer', services: ['registry-consumer'] },
  registryDb: { x: 1215, y: 166, w: 170, h: 150, name: 'registry_db', services: ['postgres'] },
};
const ARROWS = {
  write1: 'M190 136H250', wal1: 'M420 136H480', pub1: 'M650 136H715', cons1: 'M925 136H990',
  write2: 'M190 346H250', wal2: 'M420 346H480', pub2: 'M650 346H715', cons2: 'M925 346H990',
  apply: 'M1160 241H1215', dlt: 'M1075 406V478H925',
};
const ARROW_CENTER = { write1: [220, 122], wal1: [450, 122], pub1: [682, 122], cons1: [958, 122], write2: [220, 332],
  wal2: [450, 332], pub2: [682, 332], cons2: [958, 332], apply: [1187, 227], dlt: [1010, 468] };

const arrows = {}, bursts = {};
for (const [id, d] of Object.entries(ARROWS)) {
  arrows[id] = svg('path', { class: id.startsWith('wal') ? 'arrow wal' : 'arrow', d, 'marker-end': 'url(#tip)' }, diagram);
  bursts[id] = svg('text', { class: 'burst', x: ARROW_CENTER[id][0], y: ARROW_CENTER[id][1] }, diagram, '');
}
svg('text', { class: 'label', x: 450, y: 160, 'text-anchor': 'middle' }, diagram, 'WAL');
svg('text', { class: 'label', x: 450, y: 370, 'text-anchor': 'middle' }, diagram, 'WAL');

for (const node of Object.values(NODES)) {
  node.g = svg('g', { class: 'node' }, diagram);
  svg('rect', { x: node.x, y: node.y, width: node.w, height: node.h, rx: 8 }, node.g);
  svg('text', { class: 'name', x: node.x + 12, y: node.y + 25 }, node.g, node.name);
  node.lines = [];
}
/** Text lines of a node; each item is text or [text, relative y]. */
function write(node, lines) {
  lines.forEach((item, i) => {
    const [text, y] = Array.isArray(item) ? item : [item, 48 + i * 20];
    node.lines[i] ??= svg('text', { x: node.x + 12 }, node.g);
    node.lines[i].setAttribute('y', node.y + y);
    node.lines[i].classList.toggle('state', /^[✕◐⚠]/.test(text));
    if (node.lines[i].textContent !== text) node.lines[i].textContent = text;
  });
  node.lines.splice(lines.length).forEach(l => l.remove());
}
const dotLayer = svg('g', {}, diagram);

// ---------------------------------------------------------------- State

let state;
function initialState() {
  return { metrics: {}, containers: {}, messages: new Map(), byPosition: new Map(), steps: [],
    scenario: null, step: '', run: 0 };
}
state = initialState();

const OUTCOMES = {
  transit: ['•', 'in transit'], processed: ['✓', 'processed'], duplicate: ['=', 'duplicate'],
  ignored: ['=', 'tombstone ignored'], retry: ['↻', 'failed'], dlt: ['!', 'in DLT'], rollback: ['✕', 'rollback'],
};
const classOf = o => (o === 'ignored' ? 'duplicate' : o);

function message(id) {
  let m = state.messages.get(id);
  if (!m) {
    m = { id, path: [], outcome: 'transit', stage: Promise.resolve() };
    state.messages.set(id, m);
  }
  m.run = state.run;
  // Move to the end of the Map: the table shows the most recently touched last.
  state.messages.delete(id);
  state.messages.set(id, m);
  return m;
}

/** Applies an event to the state. With animate=false it only updates (history, replay start, hidden tab). */
function apply(ev, animate) {
  const d = ev.data;
  const note = (m, text) => m.path.push([ev.ts, text]);
  const move = (m, ...args) => { if (animate) m.stage = m.stage.then(() => travel(m, ...args)); };

  switch (ev.type) {
    case 'metrics': Object.assign(state.metrics, d); break;
    case 'container': state.containers[d.service] = d.state; break;

    case 'step':
      if (d.level === 'scenario') {
        Object.assign(state, { scenario: d.text, steps: [], step: 'Starting', run: ev.seq, result: undefined });
        if (animate) clearBursts();
      } else if (d.level === 'end') {
        state.result = d.text === '0' ? 'ok' : 'fail';
        state.step = d.text === '0' ? '✓ Scenario finished' : '✕ Scenario ended with an error';
      } else {
        state.steps.push(d);
        if (d.level === 'title') state.step = d.text;
      }
      break;

    case 'commit':
    case 'rollback': {
      const m = message(d.eventId);
      Object.assign(m, { eventType: d.eventType, key: d.key });
      if (ev.type === 'commit') {
        note(m, 'Commit: person and outbox written together');
        move(m, 'write1', 'transit');
      } else {
        m.outcome = 'rollback';
        note(m, 'Rollback: neither person nor outbox were kept');
        move(m, 'write1', 'transit');
        move(m, 'write1', 'rollback', { back: true });
      }
      break;
    }

    case 'kafka': {
      const legacy = d.topic === T2;
      const m = message(d.eventId ?? d.position);
      m.eventType ??= d.eventType ?? (legacy ? cdcOperation(d.payload) : '(no type)');
      Object.assign(m, { key: d.key, position: d.position, headers: d.headers, payload: d.payload, legacy });
      state.byPosition.set(d.position, m);
      const n = legacy ? 2 : 1;
      // Only Debezium messages carry these headers; scenario 5's console-producer does not add them.
      const fromDebezium = legacy || Object.keys(d.headers ?? {}).some(h => h.startsWith('__debezium'));
      note(m, fromDebezium ? `Published by Debezium at ${d.position}` : `Published straight to the topic, bypassing the outbox, at ${d.position}`);
      if (fromDebezium) {
        move(m, 'wal' + n, 'transit');
        move(m, 'pub' + n, 'transit');
      }
      if (animate) m.stage = m.stage.then(() => flash(NODES['t' + n]));
      break;
    }

    case 'consumer': {
      const m = state.byPosition.get(d.position) ?? message(d.position);
      if (!m.position) {
        m.position = d.position;   // published before the dashboard started
        m.legacy = d.position.startsWith(T2);
        state.byPosition.set(d.position, m);
      }
      message(m.id);
      m.eventType ??= d.eventType;
      m.key ??= d.key;
      const reason = d.reason ? `: ${d.reason}` : '';
      switch (d.outcome) {
        case 'RECEIVED':
          note(m, 'Received by the consumer');
          move(m, m.legacy ? 'cons2' : 'cons1', 'transit');
          break;
        case 'PROCESSED':
          m.outcome = 'processed';
          note(m, 'Processed: participant and processed_events written together');
          move(m, 'apply', 'processed');
          break;
        case 'DUPLICATE':
          m.outcome = 'duplicate';
          note(m, 'Duplicate: event_id already existed, nothing was written');
          move(m, null, 'duplicate', { node: 'consumer' });
          break;
        case 'TOMBSTONE':
          m.outcome = 'ignored';
          note(m, 'Tombstone ignored');
          move(m, null, 'duplicate', { node: 'consumer' });
          break;
        case 'FAILED':
          m.outcome = 'retry';
          note(m, `Failed on attempt ${d.attempt}${reason}`);
          move(m, null, 'retry', { node: 'consumer' });
          break;
        case 'DLT':
          m.outcome = 'dlt';
          note(m, `Sent to the DLT${reason}`);
          move(m, 'dlt', 'dlt');
          break;
      }
      break;
    }
  }
  requestDraw();
}

function cdcOperation(payload) {
  if (payload == null) return 'tombstone';
  try {
    return 'CDC ' + ({ c: 'insert', u: 'update', d: 'delete', r: 'snapshot' }[JSON.parse(payload).op] ?? '?');
  } catch { return '(no type)'; }
}

// ---------------------------------------------------------------- Animation

const MAX_DOTS = 25;
const reducedMotion = matchMedia('(prefers-reduced-motion: reduce)');
let speed = 1, activeDots = 0, generation = 0;
const burstTotal = {};

function clearBursts() {
  for (const id in bursts) { burstTotal[id] = 0; bursts[id].textContent = ''; }
}
function flash(node) {
  node.g.classList.remove('flash');
  void node.g.getBoundingClientRect();   // restarts the CSS animation
  node.g.classList.add('flash');
}

/** Moves a dot along an arrow (or shows it resting on a node). Resolves when done. */
function travel(m, arrow, look, { back = false, node = null } = {}) {
  // Too many at once is noise: past the limit, only a counter on the arrow.
  if (activeDots >= MAX_DOTS || document.hidden || reducedMotion.matches) {
    if (arrow && !back) {
      burstTotal[arrow] = (burstTotal[arrow] ?? 0) + 1;
      bursts[arrow].textContent = '×' + burstTotal[arrow];
    }
    return Promise.resolve();
  }
  const myGeneration = generation;
  const [icon] = OUTCOMES[look];
  const g = svg('g', { class: `dot ${look}` }, dotLayer);
  svg('circle', { r: 11 }, g);
  svg('text', {}, g, icon);
  g.addEventListener('click', () => select(m));
  activeDots++;

  const path = arrow && arrows[arrow];
  const length = path?.getTotalLength();
  const duration = (node ? 700 : arrow === 'dlt' ? 700 : 450) / speed;
  // Spread vertically by key so people do not overlap. Not on the DLT arrow.
  const offset = arrow === 'dlt' ? 0 : (hash(m.key ?? m.id) % 5 - 2) * 9;
  let elapsed = 0, before = performance.now();

  return new Promise(resolve => {
    function frame(now) {
      if (!paused) elapsed += now - before;
      before = now;
      const p = Math.min(elapsed / duration, 1);
      const pt = path ? path.getPointAtLength((back ? 1 - p : p) * length)
        : { x: NODES[node].x + NODES[node].w / 2, y: (m.legacy ? 346 : 136) };
      g.setAttribute('transform', `translate(${pt.x} ${pt.y + offset})`);
      if (p < 1 && myGeneration === generation && !document.hidden) return requestAnimationFrame(frame);
      g.remove();
      activeDots--;
      resolve();
    }
    // rAF does not run in a hidden tab: without this the message would be stuck until the tab returns.
    requestAnimationFrame(frame);
  });
}
function hash(s) {
  let h = 0;
  for (const c of s) h = (h * 31 + c.charCodeAt(0)) >>> 0;
  return h;
}

// ---------------------------------------------------------------- Drawing

let drawRequested = false, selected = null;
function requestDraw() {
  if (drawRequested) return;
  drawRequested = true;
  setTimeout(() => { drawRequested = false; draw(); }, 50);
}

const n = v => (v === undefined ? '–' : v.toLocaleString('en-US'));
const bytes = v => (v === undefined ? '–' : v < 1048576 ? Math.round(v / 1024) + ' kB' : (v / 1048576).toFixed(1) + ' MB');
const clock = ts => new Date(ts).toLocaleTimeString('en-GB', { hour12: false }) + '.' + String(ts % 1000).padStart(3, '0');
const short = s => (s && s.length > 14 ? s.slice(0, 8) + '…' : s ?? '–');

function draw() {
  const m = state.metrics;
  const health = node => {
    const bad = node.services.map(s => state.containers[s]).filter(e => e && e !== 'up');
    if (bad.length === 0) return null;
    return bad[0] === 'starting' ? 'starting' : 'down';
  };
  for (const node of Object.values(NODES)) {
    node.health = health(node);
    node.g.classList.toggle('down', node.health === 'down');
    node.g.classList.toggle('starting', node.health === 'starting');
  }
  const st = node => (node.health === 'down' ? '✕ STOPPED' : node.health === 'starting' ? '◐ starting' : 'up');
  const slot = name => (m['slot.' + name] === undefined ? 'not registered' : m['slot.' + name] ? 'slot active' : '⚠ slot inactive');
  const partitions = t => [0, 1, 2].map(p => `P${p}: ${n(m[`partition.${t}.${p}`])}`).join('  ');

  write(NODES.api, [st(NODES.api)]);
  write(NODES.personDb, [st(NODES.personDb), `person: ${n(m.person)}`, `outbox: ${n(m.outbox)}`]);
  write(NODES.legacyApp, ['outside our control', '(SQL from the scripts)']);
  write(NODES.legacyDb, [st(NODES.legacyDb), `tb_pes: ${n(m.tbPes)}`]);
  write(NODES.connect, [st(NODES.connect), ['outbox-connector', 92], [slot('outbox_slot'), 112], [`WAL retained: ${bytes(m['wal.outbox_slot'])}`, 132],
    ['legacy-connector', 252], [slot('legacy_slot'), 272], [`WAL retained: ${bytes(m['wal.legacy_slot'])}`, 292]]);
  write(NODES.t1, [st(NODES.t1), partitions(T1), `total: ${n(m['total.' + T1])}`]);
  write(NODES.t2, [st(NODES.t2), partitions(T2), `total: ${n(m['total.' + T2])}`]);
  write(NODES.dlt, [`Person: ${n(m[`total.${T1}.DLT`])}`, `tb_pes: ${n(m[`total.${T2}.DLT`])}`]);
  write(NODES.consumer, [st(NODES.consumer), [`lag Person: ${n(m['lag.' + T1])}`, 112], [`lag tb_pes: ${n(m['lag.' + T2])}`, 292]]);
  const cut = m.registryAccess === false;
  write(NODES.registryDb, [cut ? '✕ ACCESS CUT' : st(NODES.registryDb), `participant: ${n(m.participant)}`, 'processed_events:', n(m.processedEvents)]);
  arrows.apply.classList.toggle('cut', cut);

  $('scenario').textContent = state.scenario ?? 'Waiting for a scenario';
  if (state.scenario) $('step').textContent = state.step;

  $('steps').replaceChildren(...state.steps.map(p =>
    html('li', p.level, (p.level === 'ok' ? '✅ ' : p.level === 'fail' ? '❌ ' : '') + p.text)));
  $('steps').parentElement.scrollTop = 1e9;

  const ofRun = [...state.messages.values()].filter(x => x.run === state.run);
  $('count').textContent = `${ofRun.length} in this run` + (ofRun.length > 60 ? ', latest 60 below' : '');
  $('messages').replaceChildren(...ofRun.slice(-60).reverse().map(tableRow));
  drawDetail();
  drawMode();
}

function tableRow(m) {
  const tr = html('tr', m === selected ? 'current' : '');
  const [icon, name] = OUTCOMES[m.outcome];
  const td = html('td');
  const button = html('button');
  button.append(html('i', `ball ${classOf(m.outcome)}`, icon), ' ' + name);
  td.append(button);
  tr.append(td, html('td', '', m.eventType ?? '–'), html('td', '', short(m.key)), html('td', '', m.position ?? 'database only'));
  tr.addEventListener('click', () => select(m));
  return tr;
}
function select(m) { selected = m; draw(); }

let detailDrawn = '';
function drawDetail() {
  const m = selected;
  if (!m) return;
  // Only redraw if it changed, so text selection and scrolling are not lost.
  const version = m.id + ':' + m.path.length;
  if (version === detailDrawn) return;
  detailDrawn = version;
  const ol = html('ol');
  for (const [ts, text] of m.path.slice(-40)) ol.append(html('li', '', `${clock(ts)} ${text}`));
  const parts = [html('code', '', `${m.eventType ?? ''} ${m.id}`), html('h3', '', 'Path'), ol];
  if (m.headers) parts.push(html('h3', '', 'Headers'), html('pre', '', Object.entries(m.headers).map(([k, v]) => `${k}: ${v}`).join('\n')));
  if (m.position && m.headers) parts.push(html('h3', '', 'Body'), html('pre', '', format(m.payload)));
  $('detail').replaceChildren(...parts);
}
function format(payload) {
  if (payload == null) return '(null)';
  try { return JSON.stringify(JSON.parse(payload), null, 2); } catch { return payload; }
}

// ---------------------------------------------------------------- Player

let all = [];            // everything the server sent, in order
let cursor = 0;          // next event to play
let replayEnd = null;    // index where the replay ends; null = live
let paused = false;
let lastTs = 0, lastInstant = 0;
const sleep = ms => new Promise(r => setTimeout(r, ms));

async function play() {
  for (;;) {
    const limit = replayEnd ?? all.length;
    if (paused || cursor >= limit) { await sleep(40); continue; }
    const ev = all[cursor];
    const mine = generation;
    // Keeps the original pace, but shortens long silences (scenario 8's 40s, for example).
    const interval = Math.min(Math.max(ev.ts - lastTs, 0), 400) / speed;
    const minimum = speed < 1 && ev.type !== 'metrics' ? 120 / speed : 0;
    const wait = Math.max(interval, minimum) - (performance.now() - lastInstant);
    if (wait > 0 && !document.hidden) await sleep(wait);
    if (mine !== generation || paused) continue;   // mode changed during the wait
    cursor++;
    lastTs = ev.ts;
    lastInstant = performance.now();
    apply(ev, !document.hidden);
  }
}

/** Rebuilds the state up to an index, without animating. */
function jumpTo(index) {
  generation++;          // ends the dots in flight
  state = initialState();
  selected = null;
  detailDrawn = '';
  $('detail').replaceChildren(html('p', 'empty', 'Click a message to see its path, headers and body.'));
  clearBursts();
  for (let i = 0; i < index; i++) apply(all[i], false);
  cursor = index;
  lastTs = all[index - 1]?.ts ?? 0;
  requestDraw();
}
function goLive() {
  replayEnd = null;
  setPaused(false);
  $('replay').value = '';
  jumpTo(all.length);
}
function setPaused(value) {
  paused = value;
  $('pause').textContent = paused ? 'Resume' : 'Pause';
  drawMode();
}

function drawMode() {
  const behind = (replayEnd ?? all.length) - cursor;
  $('mode').textContent = !connected ? '✕ no connection to the dashboard'
    : replayEnd !== null ? (behind ? `▶ replay, ${behind} left` : '■ end of replay')
    : paused ? `❚❚ paused, ${behind} queued`
    : behind > 3 ? `● live, ${behind} queued` : '● live';
}

function listRuns() {
  const select = $('replay'), current = select.value;
  const options = all.filter(e => e.type === 'step' && e.data.level === 'scenario').reverse();
  if (select.options.length === options.length + 1) return;
  select.replaceChildren(new Option('Pick a run', ''),
    ...options.map(e => new Option(`${clock(e.ts).slice(0, 8)} ${e.data.text}`, e.seq)));
  select.value = current;
}

$('pause').onclick = () => setPaused(!paused);
$('live').onclick = goLive;
$('speed').onchange = e => { speed = Number(e.target.value); };
$('replay').onchange = e => {
  if (!e.target.value) return goLive();
  const start = all.findIndex(x => x.seq === Number(e.target.value));
  // The replay runs until the scenario's "end"; if it is still running or was interrupted, until the next one or whatever there is.
  let end = all.findIndex((x, i) => i > start && x.type === 'step' && (x.data.level === 'end' || x.data.level === 'scenario'));
  if (end < 0) end = all.length; else if (all[end].data.level === 'end') end++;
  jumpTo(start);
  replayEnd = end;
  setPaused(false);
};

// ---------------------------------------------------------------- Connection

let serverRun = null, connected = false;

function receive(events) {
  const last = all.at(-1)?.seq ?? 0;
  for (const e of events) if (e.seq > last) all.push(e);
  listRuns();
  drawMode();
}

let loading = null;   // events arriving while the history is being fetched
const source = new EventSource('api/events');
source.onopen = async () => {
  loading = [];
  try {
    const h = await (await fetch('api/history')).json();
    const fresh = h.run !== serverRun;
    if (fresh) { all = []; serverRun = h.run; }
    connected = true;
    receive(h.events);
    receive(loading);
    if (fresh) goLive();   // first load, or the dashboard restarted: show the current state directly
  } finally {
    loading = null;
  }
};
source.onmessage = e => {
  const ev = JSON.parse(e.data);
  if (loading) loading.push(ev); else receive([ev]);
};
source.onerror = () => { connected = false; drawMode(); };

draw();
play();
