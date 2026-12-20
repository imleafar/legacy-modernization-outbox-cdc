'use strict';
// Três partes: diagrama (SVG), estado (o que sabemos da arquitetura) e reprodutor (fila de eventos).
// Todo texto vindo do servidor entra por textContent, nunca como HTML.

const $ = id => document.getElementById(id);
const SVG = 'http://www.w3.org/2000/svg';
const T1 = 'outbox.event.Pessoa', T2 = 'legado.public.tb_pes';

function svg(tag, attrs, pai, texto) {
  const el = document.createElementNS(SVG, tag);
  for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, v);
  if (texto !== undefined) el.textContent = texto;
  pai?.append(el);
  return el;
}
function html(tag, classe, texto) {
  const el = document.createElement(tag);
  if (classe) el.className = classe;
  if (texto !== undefined) el.textContent = texto;
  return el;
}

// ---------------------------------------------------------------- Diagrama

const diagrama = $('diagrama');
const defs = svg('defs', {}, diagrama);
const ponta = svg('marker', { id: 'ponta', viewBox: '0 0 10 10', refX: 9, refY: 5, markerWidth: 7, markerHeight: 7, orient: 'auto' }, defs);
svg('path', { d: 'M0 0L10 5L0 10z', style: 'fill:var(--texto-2)' }, ponta);

svg('rect', { class: 'grupo', x: 700, y: 36, width: 240, height: 500, rx: 10 }, diagrama);
svg('text', { class: 'rotulo', x: 712, y: 26 }, diagrama, 'Kafka');
svg('text', { class: 'rotulo', x: 20, y: 60 }, diagrama, 'Fase 1: CDC de outbox');
svg('text', { class: 'rotulo', x: 20, y: 270 }, diagrama, 'Fase 2: CDC de tabela');

// servicos: containers que, se caírem, derrubam o nó.
const NOS = {
  api:      { x: 20,   y: 76,  w: 170, h: 120, nome: 'pessoa-service', servicos: ['pessoa-service'] },
  pessoaDb: { x: 250,  y: 76,  w: 170, h: 120, nome: 'pessoa_db', servicos: ['postgres'] },
  legadoApp:{ x: 20,   y: 286, w: 170, h: 120, nome: 'sistema legado', servicos: [] },
  legadoDb: { x: 250,  y: 286, w: 170, h: 120, nome: 'legado_db', servicos: ['postgres'] },
  connect:  { x: 480,  y: 76,  w: 170, h: 330, nome: 'Debezium', servicos: ['connect'] },
  t1:       { x: 715,  y: 76,  w: 210, h: 120, nome: T1, servicos: ['kafka'] },
  t2:       { x: 715,  y: 286, w: 210, h: 120, nome: T2, servicos: ['kafka'] },
  dlt:      { x: 715,  y: 436, w: 210, h: 84,  nome: 'Dead letter topics', servicos: ['kafka'] },
  consumer: { x: 990,  y: 76,  w: 170, h: 330, nome: 'cadastro-consumer', servicos: ['cadastro-consumer'] },
  cadastroDb: { x: 1215, y: 166, w: 170, h: 150, nome: 'cadastro_db', servicos: ['postgres'] },
};
const SETAS = {
  grava1: 'M190 136H250', wal1: 'M420 136H480', pub1: 'M650 136H715', cons1: 'M925 136H990',
  grava2: 'M190 346H250', wal2: 'M420 346H480', pub2: 'M650 346H715', cons2: 'M925 346H990',
  aplica: 'M1160 241H1215', dlt: 'M1075 406V478H925',
};
const CENTRO_SETA = { grava1: [220, 122], wal1: [450, 122], pub1: [682, 122], cons1: [958, 122], grava2: [220, 332],
  wal2: [450, 332], pub2: [682, 332], cons2: [958, 332], aplica: [1187, 227], dlt: [1010, 468] };

const setas = {}, rajadas = {};
for (const [id, d] of Object.entries(SETAS)) {
  setas[id] = svg('path', { class: id.startsWith('wal') ? 'seta wal' : 'seta', d, 'marker-end': 'url(#ponta)' }, diagrama);
  rajadas[id] = svg('text', { class: 'rajada', x: CENTRO_SETA[id][0], y: CENTRO_SETA[id][1] }, diagrama, '');
}
svg('text', { class: 'rotulo', x: 450, y: 160, 'text-anchor': 'middle' }, diagrama, 'WAL');
svg('text', { class: 'rotulo', x: 450, y: 370, 'text-anchor': 'middle' }, diagrama, 'WAL');

for (const no of Object.values(NOS)) {
  no.g = svg('g', { class: 'no' }, diagrama);
  svg('rect', { x: no.x, y: no.y, width: no.w, height: no.h, rx: 8 }, no.g);
  svg('text', { class: 'nome', x: no.x + 12, y: no.y + 25 }, no.g, no.nome);
  no.linhas = [];
}
/** Linhas de texto do nó; cada item é texto ou [texto, y relativo]. */
function escrever(no, linhas) {
  linhas.forEach((item, i) => {
    const [texto, y] = Array.isArray(item) ? item : [item, 48 + i * 20];
    no.linhas[i] ??= svg('text', { x: no.x + 12 }, no.g);
    no.linhas[i].setAttribute('y', no.y + y);
    no.linhas[i].classList.toggle('estado', /^[✕◐⚠]/.test(texto));
    if (no.linhas[i].textContent !== texto) no.linhas[i].textContent = texto;
  });
  no.linhas.splice(linhas.length).forEach(l => l.remove());
}
const camadaPontos = svg('g', {}, diagrama);

// ---------------------------------------------------------------- Estado

let estado;
function estadoInicial() {
  return { metricas: {}, containers: {}, mensagens: new Map(), porPosicao: new Map(), passos: [],
    cenario: null, passo: '', execucao: 0 };
}
estado = estadoInicial();

const DESFECHOS = {
  transito: ['•', 'em trânsito'], processada: ['✓', 'processada'], duplicada: ['=', 'duplicada'],
  ignorada: ['=', 'tombstone ignorada'], retry: ['↻', 'falhou'], dlt: ['!', 'na DLT'], rollback: ['✕', 'rollback'],
};
const classeDe = d => (d === 'ignorada' ? 'duplicada' : d);

function mensagem(id) {
  let m = estado.mensagens.get(id);
  if (!m) {
    m = { id, caminho: [], desfecho: 'transito', etapa: Promise.resolve() };
    estado.mensagens.set(id, m);
  }
  m.execucao = estado.execucao;
  // Vai para o fim do Map: a tabela mostra as mexidas por último.
  estado.mensagens.delete(id);
  estado.mensagens.set(id, m);
  return m;
}

/** Aplica um evento ao estado. Com animar=false só atualiza (histórico, início de replay, aba oculta). */
function aplicar(ev, animar) {
  const d = ev.dados;
  const anotar = (m, texto) => m.caminho.push([ev.ts, texto]);
  const mover = (m, ...args) => { if (animar) m.etapa = m.etapa.then(() => percorrer(m, ...args)); };

  switch (ev.tipo) {
    case 'metricas': Object.assign(estado.metricas, d); break;
    case 'container': estado.containers[d.servico] = d.estado; break;

    case 'passo':
      if (d.nivel === 'cenario') {
        Object.assign(estado, { cenario: d.texto, passos: [], passo: 'Iniciando', execucao: ev.seq, resultado: undefined });
        if (animar) limparRajadas();
      } else if (d.nivel === 'fim') {
        estado.resultado = d.texto === '0' ? 'ok' : 'falha';
        estado.passo = d.texto === '0' ? '✓ Cenário concluído' : '✕ Cenário terminou com erro';
      } else {
        estado.passos.push(d);
        if (d.nivel === 'titulo') estado.passo = d.texto;
      }
      break;

    case 'commit':
    case 'rollback': {
      const m = mensagem(d.eventoId);
      Object.assign(m, { tipoEvento: d.tipoEvento, chave: d.chave });
      if (ev.tipo === 'commit') {
        anotar(m, 'Commit: pessoa e outbox gravadas juntas');
        mover(m, 'grava1', 'transito');
      } else {
        m.desfecho = 'rollback';
        anotar(m, 'Rollback: nem pessoa nem outbox ficaram gravadas');
        mover(m, 'grava1', 'transito');
        mover(m, 'grava1', 'rollback', { volta: true });
      }
      break;
    }

    case 'kafka': {
      const legado = d.topico === T2;
      const m = mensagem(d.eventoId ?? d.posicao);
      m.tipoEvento ??= d.tipoEvento ?? (legado ? operacaoCdc(d.payload) : '(sem tipo)');
      Object.assign(m, { chave: d.chave, posicao: d.posicao, headers: d.headers, payload: d.payload, legado });
      estado.porPosicao.set(d.posicao, m);
      const n = legado ? 2 : 1;
      // Só mensagens do Debezium têm estes headers; o console-producer do cenário 5 não os põe.
      const doDebezium = legado || Object.keys(d.headers ?? {}).some(h => h.startsWith('__debezium'));
      anotar(m, doDebezium ? `Publicada pelo Debezium em ${d.posicao}` : `Publicada direto no tópico, sem passar pela outbox, em ${d.posicao}`);
      if (doDebezium) {
        mover(m, 'wal' + n, 'transito');
        mover(m, 'pub' + n, 'transito');
      }
      if (animar) m.etapa = m.etapa.then(() => piscar(NOS['t' + n]));
      break;
    }

    case 'consumidor': {
      const m = estado.porPosicao.get(d.posicao) ?? mensagem(d.posicao);
      if (!m.posicao) {
        m.posicao = d.posicao;   // publicada antes de o painel subir
        m.legado = d.posicao.startsWith(T2);
        estado.porPosicao.set(d.posicao, m);
      }
      mensagem(m.id);
      m.tipoEvento ??= d.tipoEvento;
      m.chave ??= d.chave;
      const motivo = d.motivo ? `: ${d.motivo}` : '';
      switch (d.desfecho) {
        case 'RECEBIDA':
          anotar(m, 'Recebida pelo consumidor');
          mover(m, m.legado ? 'cons2' : 'cons1', 'transito');
          break;
        case 'PROCESSADA':
          m.desfecho = 'processada';
          anotar(m, 'Processada: participante e eventos_processados gravados juntos');
          mover(m, 'aplica', 'processada');
          break;
        case 'DUPLICADA':
          m.desfecho = 'duplicada';
          anotar(m, 'Duplicada: event_id já existia, nada foi gravado');
          mover(m, null, 'duplicada', { no: 'consumer' });
          break;
        case 'TOMBSTONE':
          m.desfecho = 'ignorada';
          anotar(m, 'Tombstone ignorado');
          mover(m, null, 'duplicada', { no: 'consumer' });
          break;
        case 'FALHA':
          m.desfecho = 'retry';
          anotar(m, `Falha na tentativa ${d.tentativa}${motivo}`);
          mover(m, null, 'retry', { no: 'consumer' });
          break;
        case 'DLT':
          m.desfecho = 'dlt';
          anotar(m, `Enviada para a DLT${motivo}`);
          mover(m, 'dlt', 'dlt');
          break;
      }
      break;
    }
  }
  pedirDesenho();
}

function operacaoCdc(payload) {
  if (payload == null) return 'tombstone';
  try {
    return 'CDC ' + ({ c: 'insert', u: 'update', d: 'delete', r: 'snapshot' }[JSON.parse(payload).op] ?? '?');
  } catch { return '(sem tipo)'; }
}

// ---------------------------------------------------------------- Animação

const MAX_PONTOS = 25;
const semMovimento = matchMedia('(prefers-reduced-motion: reduce)');
let velocidade = 1, pontosAtivos = 0, geracao = 0;
const totalRajada = {};

function limparRajadas() {
  for (const id in rajadas) { totalRajada[id] = 0; rajadas[id].textContent = ''; }
}
function piscar(no) {
  no.g.classList.remove('pisca');
  void no.g.getBoundingClientRect();   // reinicia a animação CSS
  no.g.classList.add('pisca');
}

/** Move uma bolinha por uma seta (ou a mostra parada em um nó). Resolve quando termina. */
function percorrer(m, seta, aparencia, { volta = false, no = null } = {}) {
  // Muitas ao mesmo tempo viram ruído: a partir do limite, só um contador na seta.
  if (pontosAtivos >= MAX_PONTOS || document.hidden || semMovimento.matches) {
    if (seta && !volta) {
      totalRajada[seta] = (totalRajada[seta] ?? 0) + 1;
      rajadas[seta].textContent = '×' + totalRajada[seta];
    }
    return Promise.resolve();
  }
  const minhaGeracao = geracao;
  const [icone] = DESFECHOS[aparencia];
  const g = svg('g', { class: `ponto ${aparencia}` }, camadaPontos);
  svg('circle', { r: 11 }, g);
  svg('text', {}, g, icone);
  g.addEventListener('click', () => selecionar(m));
  pontosAtivos++;

  const caminho = seta && setas[seta];
  const tamanho = caminho?.getTotalLength();
  const duracao = (no ? 700 : seta === 'dlt' ? 700 : 450) / velocidade;
  // Espalha na vertical conforme a chave, para as pessoas não se sobreporem. Na seta da DLT, não.
  const desvio = seta === 'dlt' ? 0 : (hash(m.chave ?? m.id) % 5 - 2) * 9;
  let andado = 0, antes = performance.now();

  return new Promise(resolve => {
    function quadro(agora) {
      if (!pausado) andado += agora - antes;
      antes = agora;
      const p = Math.min(andado / duracao, 1);
      const pt = caminho ? caminho.getPointAtLength((volta ? 1 - p : p) * tamanho)
        : { x: NOS[no].x + NOS[no].w / 2, y: (m.legado ? 346 : 136) };
      g.setAttribute('transform', `translate(${pt.x} ${pt.y + desvio})`);
      if (p < 1 && minhaGeracao === geracao && !document.hidden) return requestAnimationFrame(quadro);
      g.remove();
      pontosAtivos--;
      resolve();
    }
    // rAF não roda em aba oculta: sem isto a mensagem ficaria presa até a aba voltar.
    requestAnimationFrame(quadro);
  });
}
function hash(s) {
  let h = 0;
  for (const c of s) h = (h * 31 + c.charCodeAt(0)) >>> 0;
  return h;
}

// ---------------------------------------------------------------- Desenho

let desenhoPedido = false, selecionada = null;
function pedirDesenho() {
  if (desenhoPedido) return;
  desenhoPedido = true;
  setTimeout(() => { desenhoPedido = false; desenhar(); }, 50);
}

const n = v => (v === undefined ? '–' : v.toLocaleString('pt-BR'));
const bytes = v => (v === undefined ? '–' : v < 1048576 ? Math.round(v / 1024) + ' kB' : (v / 1048576).toFixed(1) + ' MB');
const hora = ts => new Date(ts).toLocaleTimeString('pt-BR', { hour12: false }) + '.' + String(ts % 1000).padStart(3, '0');
const curto = s => (s && s.length > 14 ? s.slice(0, 8) + '…' : s ?? '–');

function desenhar() {
  const m = estado.metricas;
  const situacao = no => {
    const ruins = no.servicos.map(s => estado.containers[s]).filter(e => e && e !== 'no ar');
    if (ruins.length === 0) return null;
    return ruins[0] === 'subindo' ? 'subindo' : 'fora';
  };
  for (const no of Object.values(NOS)) {
    no.situacao = situacao(no);
    no.g.classList.toggle('fora', no.situacao === 'fora');
    no.g.classList.toggle('subindo', no.situacao === 'subindo');
  }
  const st = no => (no.situacao === 'fora' ? '✕ PARADO' : no.situacao === 'subindo' ? '◐ subindo' : 'no ar');
  const slot = nome => (m['slot.' + nome] === undefined ? 'não registrado' : m['slot.' + nome] ? 'slot ativo' : '⚠ slot inativo');
  const particoes = t => [0, 1, 2].map(p => `P${p}: ${n(m[`particao.${t}.${p}`])}`).join('  ');

  escrever(NOS.api, [st(NOS.api)]);
  escrever(NOS.pessoaDb, [st(NOS.pessoaDb), `pessoa: ${n(m.pessoa)}`, `outbox: ${n(m.outbox)}`]);
  escrever(NOS.legadoApp, ['fora do nosso controle', '(SQL dos scripts)']);
  escrever(NOS.legadoDb, [st(NOS.legadoDb), `tb_pes: ${n(m.tbPes)}`]);
  escrever(NOS.connect, [st(NOS.connect), ['outbox-connector', 92], [slot('outbox_slot'), 112], [`WAL retido: ${bytes(m['wal.outbox_slot'])}`, 132],
    ['legado-connector', 252], [slot('legado_slot'), 272], [`WAL retido: ${bytes(m['wal.legado_slot'])}`, 292]]);
  escrever(NOS.t1, [st(NOS.t1), particoes(T1), `total: ${n(m['total.' + T1])}`]);
  escrever(NOS.t2, [st(NOS.t2), particoes(T2), `total: ${n(m['total.' + T2])}`]);
  escrever(NOS.dlt, [`Pessoa: ${n(m[`total.${T1}.DLT`])}`, `tb_pes: ${n(m[`total.${T2}.DLT`])}`]);
  escrever(NOS.consumer, [st(NOS.consumer), [`lag Pessoa: ${n(m['lag.' + T1])}`, 112], [`lag tb_pes: ${n(m['lag.' + T2])}`, 292]]);
  const cortado = m.acessoCadastro === false;
  escrever(NOS.cadastroDb, [cortado ? '✕ ACESSO CORTADO' : st(NOS.cadastroDb), `participante: ${n(m.participante)}`, 'eventos_processados:', n(m.eventosProcessados)]);
  setas.aplica.classList.toggle('cortada', cortado);

  $('cenario').textContent = estado.cenario ?? 'Aguardando um cenário';
  if (estado.cenario) $('passo').textContent = estado.passo;

  $('passos').replaceChildren(...estado.passos.map(p =>
    html('li', p.nivel, (p.nivel === 'ok' ? '✅ ' : p.nivel === 'falha' ? '❌ ' : '') + p.texto)));
  $('passos').parentElement.scrollTop = 1e9;

  const daExecucao = [...estado.mensagens.values()].filter(x => x.execucao === estado.execucao);
  $('contagem').textContent = `${daExecucao.length} nesta execução` + (daExecucao.length > 60 ? ', últimas 60 abaixo' : '');
  $('mensagens').replaceChildren(...daExecucao.slice(-60).reverse().map(linhaDaTabela));
  desenharDetalhe();
  desenharModo();
}

function linhaDaTabela(m) {
  const tr = html('tr', m === selecionada ? 'atual' : '');
  const [icone, nome] = DESFECHOS[m.desfecho];
  const td = html('td');
  const botao = html('button');
  botao.append(html('i', `bola ${classeDe(m.desfecho)}`, icone), ' ' + nome);
  td.append(botao);
  tr.append(td, html('td', '', m.tipoEvento ?? '–'), html('td', '', curto(m.chave)), html('td', '', m.posicao ?? 'só no banco'));
  tr.addEventListener('click', () => selecionar(m));
  return tr;
}
function selecionar(m) { selecionada = m; desenhar(); }

let detalheDesenhado = '';
function desenharDetalhe() {
  const m = selecionada;
  if (!m) return;
  // Só redesenha se mudou, para não perder seleção de texto nem rolagem.
  const versao = m.id + ':' + m.caminho.length;
  if (versao === detalheDesenhado) return;
  detalheDesenhado = versao;
  const ol = html('ol');
  for (const [ts, texto] of m.caminho.slice(-40)) ol.append(html('li', '', `${hora(ts)} ${texto}`));
  const partes = [html('code', '', `${m.tipoEvento ?? ''} ${m.id}`), html('h3', '', 'Caminho'), ol];
  if (m.headers) partes.push(html('h3', '', 'Headers'), html('pre', '', Object.entries(m.headers).map(([k, v]) => `${k}: ${v}`).join('\n')));
  if (m.posicao && m.headers) partes.push(html('h3', '', 'Corpo'), html('pre', '', formatar(m.payload)));
  $('detalhe').replaceChildren(...partes);
}
function formatar(payload) {
  if (payload == null) return '(nulo)';
  try { return JSON.stringify(JSON.parse(payload), null, 2); } catch { return payload; }
}

// ---------------------------------------------------------------- Reprodutor

let todos = [];          // tudo o que o servidor mandou, em ordem
let cursor = 0;          // próximo evento a reproduzir
let fimReplay = null;    // índice onde o replay termina; null = ao vivo
let pausado = false;
let ultimoTs = 0, ultimoInstante = 0;
const dormir = ms => new Promise(r => setTimeout(r, ms));

async function reproduzir() {
  for (;;) {
    const limite = fimReplay ?? todos.length;
    if (pausado || cursor >= limite) { await dormir(40); continue; }
    const ev = todos[cursor];
    const minha = geracao;
    // Respeita o ritmo original, mas encurta silêncios longos (os 40s do cenário 8, por exemplo).
    const intervalo = Math.min(Math.max(ev.ts - ultimoTs, 0), 400) / velocidade;
    const minimo = velocidade < 1 && ev.tipo !== 'metricas' ? 120 / velocidade : 0;
    const espera = Math.max(intervalo, minimo) - (performance.now() - ultimoInstante);
    if (espera > 0 && !document.hidden) await dormir(espera);
    if (minha !== geracao || pausado) continue;   // trocaram de modo durante a espera
    cursor++;
    ultimoTs = ev.ts;
    ultimoInstante = performance.now();
    aplicar(ev, !document.hidden);
  }
}

/** Reconstrói o estado até um índice, sem animar. */
function saltarPara(indice) {
  geracao++;             // encerra as bolinhas em andamento
  estado = estadoInicial();
  selecionada = null;
  detalheDesenhado = '';
  $('detalhe').replaceChildren(html('p', 'vazio', 'Clique em uma mensagem para ver o caminho, os headers e o corpo.'));
  limparRajadas();
  for (let i = 0; i < indice; i++) aplicar(todos[i], false);
  cursor = indice;
  ultimoTs = todos[indice - 1]?.ts ?? 0;
  pedirDesenho();
}
function aoVivo() {
  fimReplay = null;
  definirPausa(false);
  $('replay').value = '';
  saltarPara(todos.length);
}
function definirPausa(valor) {
  pausado = valor;
  $('pausar').textContent = pausado ? 'Continuar' : 'Pausar';
  desenharModo();
}

function desenharModo() {
  const atraso = (fimReplay ?? todos.length) - cursor;
  $('modo').textContent = !conectado ? '✕ sem conexão com o painel'
    : fimReplay !== null ? (atraso ? `▶ replay, faltam ${atraso}` : '■ fim do replay')
    : pausado ? `❚❚ pausado, ${atraso} na fila`
    : atraso > 3 ? `● ao vivo, ${atraso} na fila` : '● ao vivo';
}

function listarExecucoes() {
  const select = $('replay'), atual = select.value;
  const opcoes = todos.filter(e => e.tipo === 'passo' && e.dados.nivel === 'cenario').reverse();
  if (select.options.length === opcoes.length + 1) return;
  select.replaceChildren(new Option('Escolha uma execução', ''),
    ...opcoes.map(e => new Option(`${hora(e.ts).slice(0, 8)} ${e.dados.texto}`, e.seq)));
  select.value = atual;
}

$('pausar').onclick = () => definirPausa(!pausado);
$('aovivo').onclick = aoVivo;
$('velocidade').onchange = e => { velocidade = Number(e.target.value); };
$('replay').onchange = e => {
  if (!e.target.value) return aoVivo();
  const inicio = todos.findIndex(x => x.seq === Number(e.target.value));
  // O replay vai até o "fim" do cenário; se ele ainda roda ou foi interrompido, até o próximo ou o que houver.
  let fim = todos.findIndex((x, i) => i > inicio && x.tipo === 'passo' && (x.dados.nivel === 'fim' || x.dados.nivel === 'cenario'));
  if (fim < 0) fim = todos.length; else if (todos[fim].dados.nivel === 'fim') fim++;
  saltarPara(inicio);
  fimReplay = fim;
  definirPausa(false);
};

// ---------------------------------------------------------------- Conexão

let execucaoServidor = null, conectado = false;

function receber(eventos) {
  const ultimo = todos.at(-1)?.seq ?? 0;
  for (const e of eventos) if (e.seq > ultimo) todos.push(e);
  listarExecucoes();
  desenharModo();
}

let carregando = null;   // eventos que chegam enquanto o histórico é buscado
const fonte = new EventSource('api/eventos');
fonte.onopen = async () => {
  carregando = [];
  try {
    const h = await (await fetch('api/historico')).json();
    const novo = h.execucao !== execucaoServidor;
    if (novo) { todos = []; execucaoServidor = h.execucao; }
    conectado = true;
    receber(h.eventos);
    receber(carregando);
    if (novo) aoVivo();   // primeira carga, ou o painel reiniciou: mostra o estado atual direto
  } finally {
    carregando = null;
  }
};
fonte.onmessage = e => {
  const ev = JSON.parse(e.data);
  if (carregando) carregando.push(ev); else receber([ev]);
};
fonte.onerror = () => { conectado = false; desenharModo(); };

desenhar();
reproduzir();
