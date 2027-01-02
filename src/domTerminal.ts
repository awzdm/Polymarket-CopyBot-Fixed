/**
 * «Терминал Polymarket» v5 (+ бумажная торговля, финрез, графики Chainlink/Binance): живой стакан + лента + пузыри сделок, как в TigerTrade / cScalp, но по рынкам Polymarket.
 * Отдельный сервер — НИЧЕГО не покупает и не трогает торгового бота.
 *
 * Запуск вместо бота (Railway → Settings → Deploy → Custom Start Command):   npx tsx src/domTerminal.ts
 * Вернуть бота: поставить прежнюю команду запуска (в package.json она называется "start").
 *
 * Переменные (необязательно):
 *   PORT       — порт (Railway задаёт сам)
 *   DOM_TOKEN  — если задать, страница открывается только по ссылке  https://<домен>/?t=<DOM_TOKEN>
 *   DOM_MOCK=1 — тестовый режим с выдуманными данными (для проверки внешнего вида без Polymarket)
 *
 * Что нового по сравнению с v1:
 *   • Стакан теперь живой: держим его в памяти по WebSocket Polymarket (book + price_change), а не дёргаем REST раз в секунду.
 *   • В браузер всё летит потоком (SSE) каждые 100 мс, а не опросом раз в секунду.
 *   • Рисуем на 60 fps с плавной анимацией: объёмы в стакане съедаются плавно, лестница цен плавно едет за ценой (автоцентр).
 *   • Пузыри летят со скоростью ленты (чем больше сделок в секунду — тем быстрее летят), размер = сколько акций съели.
 *   • Сделки одной цены и стороны, прилетевшие подряд, склеиваются в один пузырь (так видно реальный объём, а не россыпь).
 *   • Колонка профиля объёма по ценам (сколько куплено/продано на каждом уровне за окно).
 *   • Колесо мыши — листать цены, пробел или двойной клик — вернуть центр.
 */
import http from "node:http";
import fs from "node:fs";
import diag from "node:diagnostics_channel";
import WebSocket from "ws";
import { discoverCryptoUpDownMarkets, type CryptoUpDownMarket, type TimeframeSpec } from "./cryptoMarketDiscovery.js";

const PORT = Number(process.env.PORT ?? 3000);
const TOKEN = process.env.DOM_TOKEN ?? "";
const MOCK = process.env.DOM_MOCK === "1";
const PROD_CLOB = "https://clob.polymarket.com";
// Прод уже на NEX по тем же адресам. Для песочницы задай NEX_CLOB_URL и NEX_WS_URL (без /ws/...).
const CLOB_HOST = process.env.NEX_CLOB_URL ?? process.env.CLOB_HOST ?? PROD_CLOB;
const IS_PROD = CLOB_HOST.replace(/\/+$/, "") === PROD_CLOB;
const WS_BASE = (process.env.NEX_WS_URL ?? "wss://ws-subscriptions-clob.polymarket.com").replace(/\/+$/, "");
const DATA_V2 = "https://data-api.polymarket.com/v2";
const WS_URL = WS_BASE + "/ws/market";
const USER_WS_URL = WS_BASE + "/ws/user";
const BINANCE_HOSTS = ["https://data-api.binance.vision", "https://api.binance.com"];
const TFS: TimeframeSpec[] = [
  { suffixes: ["up-or-down-5m"], minutes: 5 },
  { suffixes: ["up-or-down-15m"], minutes: 15 },
];
const COINS: Array<{ short: string; name: string; sym: string }> = [
  { short: "BTC", name: "Bitcoin", sym: "BTCUSDT" },
  { short: "ETH", name: "Ethereum", sym: "ETHUSDT" },
  { short: "SOL", name: "Solana", sym: "SOLUSDT" },
  { short: "XRP", name: "XRP", sym: "XRPUSDT" },
  { short: "DOGE", name: "Dogecoin", sym: "DOGEUSDT" },
];
const STREAM_MS = 100;
const flushers = new Set<() => void>();
let kicked = false, lastFlush = 0;
function kick(): void {
  if (kicked) return;
  kicked = true;
  setTimeout(() => { kicked = false; lastFlush = Date.now(); for (const f of flushers) f(); }, Math.max(2, 40 - (Date.now() - lastFlush)));
} // как часто шлём данные в браузер
const TRADE_CAP = 5000; // сколько сделок помним по токену

// ───────────────────────── рынки ─────────────────────────
interface Mkt { key: string; short: string; w: number; m: CryptoUpDownMarket; openMs: number }
let markets = new Map<string, Mkt>(); // ТЕКУЩЕЕ (идущее) окно по каждому ключу
const mktAll = new Map<string, Mkt>(); // slug → рынок: прошедшие (15 мин), текущие и ближайшие будущие
let mktLists = new Map<string, Mkt[]>(); // ключ → окна по порядку закрытия
const PAST_KEEP_MS = 15 * 60_000, NEXT_KEEP = 3, GRACE_MS = 120_000;
function rebuildLists(found: Mkt[]): void {
  const now = Date.now();
  for (const m of found) mktAll.set(m.m.eventSlug, m);
  for (const [slug, m] of [...mktAll]) if (m.m.closeTimeMs < now - PAST_KEEP_MS) mktAll.delete(slug);
  const lists = new Map<string, Mkt[]>();
  for (const m of mktAll.values()) { const a = lists.get(m.key) ?? []; a.push(m); lists.set(m.key, a); }
  const live = new Map<string, Mkt>();
  for (const [k, a] of lists) {
    a.sort((x, y) => x.m.closeTimeMs - y.m.closeTimeMs);
    let li = a.findIndex((m) => m.m.closeTimeMs > now);
    if (li < 0) li = a.length - 1;
    const keep = a.filter((m, i) => i <= li + NEXT_KEEP);
    lists.set(k, keep);
    for (const m of keep) mktAll.set(m.m.eventSlug, m);
    for (const m of a) if (!keep.includes(m)) mktAll.delete(m.m.eventSlug);
    live.set(k, a[li]);
  }
  mktLists = lists;
  if (live.size > 0) markets = live;
}
function mkOf(key: string, slug?: string): Mkt | undefined { return (slug ? mktAll.get(slug) : undefined) ?? markets.get(key); }

function keyOf(short: string, w: number): string { return `${short}|${w}`; }

async function refreshMarkets(): Promise<void> {
  if (MOCK) {
    const now = Date.now();
    const found: Mkt[] = [];
    for (const c of COINS) for (const w of [5, 15]) {
      const step = w * 60 * 1000;
      const base = Math.floor(now / step) * step;
      for (let q = -1; q <= 3; q++) {
        const openMs = base + q * step;
        const m: CryptoUpDownMarket = { coin: c.name, eventSlug: `mock-${c.short}-${w}-${openMs}`, title: `${c.name} Up or Down (тест) ${new Date(openMs).toISOString().slice(11, 16)} UTC`, windowMinutes: w, closeTimeMs: openMs + step, upTokenId: `mock-${c.short}-${w}-${openMs}-up`, downTokenId: `mock-${c.short}-${w}-${openMs}-down` };
        found.push({ key: keyOf(c.short, w), short: c.short, w, m, openMs });
      }
    }
    rebuildLists(found);
    return;
  }
  try {
    const all = await discoverCryptoUpDownMarkets(TFS);
    const now = Date.now();
    const found: Mkt[] = [];
    for (const m of all) {
      const c = COINS.find((x) => x.name === m.coin);
      if (!c || (m.windowMinutes !== 5 && m.windowMinutes !== 15)) continue;
      if (m.closeTimeMs < now - PAST_KEEP_MS) continue;
      found.push({ key: keyOf(c.short, m.windowMinutes), short: c.short, w: m.windowMinutes, m, openMs: m.closeTimeMs - m.windowMinutes * 60_000 });
    }
    if (found.length > 0) rebuildLists(found);
  } catch (e) {
    console.log("[dom] не удалось обновить рынки:", (e as Error).message);
  }
}

// ───────────────────────── живой стакан ─────────────────────────
// Цены храним в «милли» (0.523 → 523), чтобы не ловить ошибки float. Для браузера схлопываем в центы.
type Lvl = [number, number];
interface LiveBook { bids: Map<number, number>; asks: Map<number, number>; seeded: boolean; snap: boolean; ev: number; seedAt: number; wsBook: boolean; resync: boolean; epoch: string; seq: number }
let pmPing: number | null = MOCK ? 8 : null; // задержка до Polymarket, мс
setInterval(() => {
  if (MOCK) return;
  const t = Date.now();
  fetch(CLOB_HOST + "/time", { signal: AbortSignal.timeout(3000) }).then(() => { pmPing = Date.now() - t; }).catch(() => { pmPing = null; });
}, 5000);
const books = new Map<string, LiveBook>();
const seeding = new Set<string>();

function getBook(tok: string): LiveBook {
  let b = books.get(tok);
  if (!b) { b = { bids: new Map(), asks: new Map(), seeded: false, snap: false, ev: 0, seedAt: 0, wsBook: false, resync: false, epoch: "", seq: 0 }; books.set(tok, b); }
  return b;
}
const mills = (p: number): number => Math.round(p * 1000);

function setSide(m: Map<number, number>, arr: any[] | undefined): void {
  m.clear();
  for (const o of arr ?? []) {
    const px = Number(o.price), sz = Number(o.size);
    if (px > 0 && px < 1 && sz > 0) m.set(mills(px), sz);
  }
}

/** Первичная загрузка / редкая сверка стакана через REST (основной источник — WebSocket). */
async function seedBook(tok: string): Promise<void> {
  if (seeding.has(tok)) return;
  seeding.add(tok);
  const lb = getBook(tok);
  const ev0 = lb.ev;
  try {
    const r = await fetch(`${CLOB_HOST}/book?token_id=${tok}`, { signal: AbortSignal.timeout(4000) });
    if (!r.ok) throw new Error("http " + r.status);
    const ob: any = await r.json();
    if (lb.snap && lb.ev !== ev0) { lb.seedAt = Date.now(); return; } // пока ждали, WebSocket принёс свежее — не затираем
    setSide(lb.bids, ob.bids);
    setSide(lb.asks, ob.asks);
    lb.seeded = true; lb.snap = true; lb.seedAt = Date.now();
  } catch {
    lb.seedAt = Date.now() - 15_000; // повторим через ~5с
  } finally {
    seeding.delete(tok);
  }
}

function touchToken(tok: string): void {
  if (MOCK) return;
  const lb = getBook(tok);
  if (seeding.has(tok)) return;
  if (!lb.seeded || Date.now() - lb.seedAt > 20_000) void seedBook(tok);
}

/** Стакан для браузера: схлопнут в центы. Бид округляем вниз, аск вверх — чтобы они никогда не слипались от округления. */
function aggBook(tok: string): { b: Lvl[]; a: Lvl[] } | null {
  const lb = books.get(tok);
  if (!lb || (lb.bids.size === 0 && lb.asks.size === 0)) return null;
  const agg = (m: Map<number, number>, bid: boolean): Lvl[] => {
    const o = new Map<number, number>();
    for (const [k, v] of m) {
      const c = Math.min(99, Math.max(1, bid ? Math.floor(k / 10) : Math.ceil(k / 10)));
      o.set(c, (o.get(c) ?? 0) + v);
    }
    return [...o].map(([c, s]) => [c, Math.round(s)] as Lvl).sort((x, y) => (bid ? y[0] - x[0] : x[0] - y[0]));
  };
  const b = agg(lb.bids, true), a = agg(lb.asks, false);
  if (b.length && a.length && b[0][0] >= a[0][0] && Date.now() - ((lb as any).xAt ?? 0) > 1000) { (lb as any).xAt = Date.now(); resyncN++; lb.snap = false; lb.seedAt = 0; } // стакан «перекрещен» = пропустили дельту, пересобираем
  return { b, a };
}

// ───────────────────────── лента сделок + стакан (WebSocket Polymarket) ─────────────────────────
interface Trade { seq: number; t: number; px: number; sz: number; side: "BUY" | "SELL"; tokenId: string }
const trades = new Map<string, Trade[]>();
let seqCounter = 0;
let ws: WebSocket | null = null;
let wsOpen = false;
let wsLastEvent = 0;
let wsTimer: NodeJS.Timeout | null = null;
let wsPing: NodeJS.Timeout | null = null;

function pushTrade(tr: { t?: number; px: number; sz: number; side: "BUY" | "SELL"; tokenId: string }): void {
  const full: Trade = { seq: ++seqCounter, t: tr.t ?? Date.now(), px: tr.px, sz: tr.sz, side: tr.side, tokenId: tr.tokenId };
  let a = trades.get(full.tokenId);
  if (!a) { a = []; trades.set(full.tokenId, a); }
  a.push(full);
  if (a.length > TRADE_CAP) a.splice(0, a.length - TRADE_CAP);
}

// ───── замер пауз по каждому стакану (только диагностика, на торговлю и отрисовку не влияет) ─────
const STALL_MS = 250;
interface Stall { id: number; ms: number; exMs: number | null; other: number; srv: number }
interface Watch { at: number; ts: number; total: number; list: Stall[] }
const watches = new Map<string, Watch>();
let stallSeq = 0, msgTotal = 0;
/** at — когда пришло обновление стакана, ts — время этого обновления по часам биржи. */
function watchBook(tok: string, ts: number): void {
  const at = Date.now();
  let w = watches.get(tok);
  if (!w) { w = { at: 0, ts: 0, total: 0, list: [] }; watches.set(tok, w); }
  if (w.at && at - w.at >= STALL_MS && at - wsSince > 3000) {
    w.list.push({
      id: ++stallSeq, ms: at - w.at,
      exMs: ts > 1e11 && w.ts > 1e11 ? ts - w.ts : null, // сколько прошло между двумя сообщениями по часам биржи
      other: Math.max(0, msgTotal - w.total - 1),        // сколько сообщений по другим стаканам пришло за паузу
      srv: Math.max(loopLag, loopMax),                   // не тормозил ли сам сервер
    });
    if (w.list.length > 10) w.list.shift();
  }
  w.at = at; w.ts = ts; w.total = msgTotal;
}

let resyncN = 0; // сколько раз стакан сбрасывали (для лога в браузере)
// Применяем ВСЁ, что пришло, по порядку прихода. Отсев по номерам (seq) убран: из-за него стакан застревал при живой ленте.
function applyBook(ev: any): boolean {
  const lb = getBook(String(ev.asset_id));
  setSide(lb.bids, ev.bids);
  setSide(lb.asks, ev.asks);
  lb.seeded = true; lb.snap = true; lb.seedAt = Date.now(); lb.ev++;
  return true;
}

function applyChange(c: any): boolean {
  const px = Number(c.price), sz = Number(c.size);
  if (!(px > 0 && px < 1) || !Number.isFinite(sz)) return false;
  const lb = getBook(String(c.asset_id));
  const side = String(c.side).toUpperCase() === "BUY" ? lb.bids : lb.asks;
  if (sz > 0) side.set(mills(px), sz); else side.delete(mills(px));
  lb.ev++;
  return true;
}

// ───── «чёрный ящик»: стакан разошёлся с лентой — записываем, что говорит каждый источник (на торговлю не влияет) ─────
interface Probe { trade?: { px: number; at: number }; said?: { bb: number; ba: number; at: number }; bookAt?: number; chAt?: number; since: number; last: number }
const probes = new Map<string, Probe>();
const mismatches: Array<{ id: number; tok: string; text: string }> = [];
let mmSeq = 0;
function probe(tok: string): Probe { let p = probes.get(tok); if (!p) { p = { since: 0, last: 0 }; probes.set(tok, p); } return p; }
const cents = (v: number | null | undefined): string => (v === null || v === undefined || !Number.isFinite(v) ? "?" : String(Math.round(v * 1000) / 10));
function checkMismatch(tok: string): void {
  const p = probes.get(tok), now = Date.now();
  if (!p?.trade || MOCK) return;
  const s = snapOf(tok);
  const off = !!s && now - p.trade.at < 3000 && ((s.ask !== null && p.trade.px > s.ask + 0.025) || (s.bid !== null && p.trade.px < s.bid - 0.025));
  if (!off) { p.since = 0; return; }
  if (!p.since) p.since = now;
  if (now - p.since < 700 || now - p.last < 5000) return;
  p.last = now;
  const ago = (t?: number): string => (t ? String(now - t) : "никогда");
  const head = `лента ${cents(p.trade.px)}¢ | стакан сервера ${cents(s!.bid)}/${cents(s!.ask)} (изменения ${ago(p.chAt)} мс назад, полный снимок ${ago(p.bookAt)} мс назад) | биржа в изменениях пишет ${cents(p.said?.bb)}/${cents(p.said?.ba)} (${ago(p.said?.at)} мс назад)`;
  void (async () => {
    let rest = "не ответил";
    try {
      const r = await fetch(`${CLOB_HOST}/book?token_id=${tok}`, { signal: AbortSignal.timeout(4000) });
      const ob: any = await r.json();
      const b = (ob.bids ?? []).map((o: any) => Number(o.price)), a = (ob.asks ?? []).map((o: any) => Number(o.price));
      rest = `${cents(b.length ? Math.max(...b) : null)}/${cents(a.length ? Math.min(...a) : null)}`;
    } catch { /* */ }
    mismatches.push({ id: ++mmSeq, tok, text: `${head} | REST-запрос ${rest}` });
    if (mismatches.length > 20) mismatches.shift();
  })();
}

function handleWsMessage(raw: string): void {
  if (raw === "PONG") return;
  msgN++; msgTotal++;
  { const t = Date.now(); if (lastRaw && t - lastRaw > 500 && t - wsSince > 3000) pmGap = { at: t, ms: t - lastRaw }; lastRaw = t; }
  let j: any;
  try { j = JSON.parse(raw); } catch { return; }
  const arr = Array.isArray(j) ? j : [j];
  for (const ev of arr) {
    const et = ev?.event_type;
    if (et === "book" && ev.asset_id) {
      probe(String(ev.asset_id)).bookAt = Date.now();
      if (applyBook(ev)) watchBook(String(ev.asset_id), Number(ev.timestamp));
      wsLastEvent = Date.now();
    } else if (et === "price_change") {
      const list: any[] = Array.isArray(ev.price_changes) ? ev.price_changes : [];
      const touched = new Set<string>();
      for (const c of list) if (c?.asset_id && applyChange(c)) touched.add(String(c.asset_id));
      for (const c of list) {
        if (!c?.asset_id) continue;
        const p = probe(String(c.asset_id));
        p.chAt = Date.now();
        if (c.best_bid !== undefined) p.said = { bb: Number(c.best_bid), ba: Number(c.best_ask), at: Date.now() };
      }
      for (const id of touched) watchBook(id, Number(ev.timestamp));
      wsLastEvent = Date.now();
    } else if (et === "last_trade_price") {
      const px = Number(ev.price), sz = Number(ev.size);
      if (!(px > 0) || !(sz > 0) || !ev.asset_id) continue;
      let t = Number(ev.timestamp);
      if (!(t > 1e11)) t = Date.now(); // секунды/пусто → сейчас
      wsLastEvent = Date.now();
      probe(String(ev.asset_id)).trade = { px, at: Date.now() };
      pushTrade({ t, px, sz, side: String(ev.side).toUpperCase() === "SELL" ? "SELL" : "BUY", tokenId: String(ev.asset_id) });
    }
  }
  checkTriggers();
  checkChases();
  kick();
}

const viewed = new Map<string, number>(); // slug → когда последний раз показывали
let subbed = new Set<string>(), wsSince = 0, msgN = 0, msgRate = 0, loopLag = 0, loopMax = 0, loopAt = Date.now(), lastRaw = 0, pmGap = { at: 0, ms: 0 };
function connectWs(): void {
  if (MOCK) return;
  const now = Date.now(), need = new Set<string>(), extra = new Set<string>();
  const add = (set: Set<string>, m?: Mkt): void => { if (m) { set.add(m.m.upTokenId); set.add(m.m.downTokenId); } };
  for (const [slug, t] of viewed) {
    const mk = mktAll.get(slug);
    if (!mk || now - t > 30_000) { viewed.delete(slug); continue; }
    add(need, mk);
    const L = mktLists.get(mk.key) ?? [], k = L.findIndex((m) => m.m.eventSlug === slug);
    for (const m of L.slice(k + 1, k + 3)) add(extra, m);
  }
  for (const o of lOrders) need.add(o.tokenId);
  for (const id of lTrig.keys()) need.add(id);
  for (const o of lPend) need.add(o.tokenId);
  for (const id of chases.keys()) need.add(id);
  if (need.size === 0) return;
  if (ws && ws.readyState <= 1 && [...need].every((t) => subbed.has(t))) return;
  const toks = [...new Set([...need, ...extra])];
  for (const id of subbed) if (!toks.includes(id)) books.delete(id);
  subbed = new Set(toks); wsSince = now;
  books.clear(); // новое подключение: стаканы и курсоры заново
  watches.clear(); // после переподключения паузы считаем заново
  try { ws?.removeAllListeners(); ws?.close(); } catch { /* */ }
  if (wsPing) clearInterval(wsPing);
  wsOpen = false;
  const sock = new WebSocket(WS_URL);
  ws = sock;
  sock.on("open", () => {
    wsOpen = true;
    sock.send(JSON.stringify({ type: "market", assets_ids: toks }));
    wsPing = setInterval(() => { try { sock.send("PING"); } catch { /* */ } }, 10_000);
    console.log(`[dom] лента+стакан Polymarket подключены (${toks.length} токенов)`);
  });
  sock.on("message", (d) => handleWsMessage(d.toString()));
  const retry = (): void => {
    wsOpen = false;
    if (wsPing) clearInterval(wsPing);
    if (ws !== sock) return; // уже заменён новым подключением
    subbed.clear(); // заставит connectWs переподключиться
    if (wsTimer) clearTimeout(wsTimer);
    wsTimer = setTimeout(connectWs, 2000);
  };
  sock.on("close", retry);
  sock.on("error", () => { try { sock.close(); } catch { /* */ } });
}

setInterval(connectWs, 500);
setInterval(() => {
  const now = Date.now();
  if (!MOCK && ws && wsOpen && now - Math.max(wsLastEvent, wsSince) > 4000) { console.log("[dom] поток стакана замолчал — переподключаюсь"); try { ws.terminate(); } catch { /* */ } }
}, 1000);
setInterval(() => { const now = Date.now(); loopMax = Math.max(loopMax, now - loopAt - 100); loopAt = now; }, 100);
setInterval(() => { msgRate = msgN; msgN = 0; loopLag = loopMax; loopMax = 0; }, 1000);
function prune(): void {
  const live = new Set<string>();
  for (const mk of mktAll.values()) { live.add(mk.m.upTokenId); live.add(mk.m.downTokenId); }
  for (const k of [...books.keys()]) if (!live.has(k)) books.delete(k);
  for (const k of [...trades.keys()]) if (!live.has(k)) trades.delete(k);
}

// ───────────────────────── Binance (цена и открытие свечи) ─────────────────────────
const binPx = new Map<string, { px: number; at: number }>();
const binOpen = new Map<string, { t: number; o: number; at: number }>();
async function binGet(path: string): Promise<any | null> {
  for (const h of BINANCE_HOSTS) {
    try {
      const r = await fetch(h + path, { signal: AbortSignal.timeout(4000) });
      if (r.ok) return await r.json();
    } catch { /* следующий */ }
  }
  return null;
}
async function binanceFor(short: string, w: number, openMs: number): Promise<{ px: number | null; open: number | null }> {
  const c = COINS.find((x) => x.short === short);
  if (!c) return { px: null, open: null };
  if (MOCK) return { px: 50000 + (Date.now() % 1000), open: 50000 };
  let p = binPx.get(short);
  if (!p || Date.now() - p.at > 1000) {
    const j = await binGet(`/api/v3/ticker/price?symbol=${c.sym}`);
    if (j?.price) { p = { px: Number(j.price), at: Date.now() }; binPx.set(short, p); }
  }
  const ok = `${short}|${w}`;
  let o = binOpen.get(ok);
  if (!o || o.t !== openMs || (Date.now() - o.at > 15_000 && !(o.o > 0))) {
    const j = await binGet(`/api/v3/klines?symbol=${c.sym}&interval=${w}m&startTime=${openMs}&limit=1`);
    const row = j?.[0];
    if (row && Number(row[0]) === openMs) { o = { t: openMs, o: Number(row[1]), at: Date.now() }; binOpen.set(ok, o); }
  }
  return { px: p?.px ?? null, open: o && o.t === openMs ? o.o : null };
}
// Binance опрашиваем в фоне, а поток в браузер читает готовое из кэша — чтобы медленный Binance не тормозил стакан.
const binSnap = new Map<string, { px: number | null; open: number | null; openMs: number }>();
const binKick = new Map<string, number>();
function kickBinance(mk: Mkt): void {
  const last = binKick.get(mk.key) ?? 0;
  if (Date.now() - last < 900) return;
  binKick.set(mk.key, Date.now());
  void binanceFor(mk.short, mk.w, mk.openMs).then((r) => { binSnap.set(mk.key, { ...r, openMs: mk.openMs }); }).catch(() => { /* */ });
}

// ───────────────────────── тестовый режим ─────────────────────────
// Симулятор: у стакана есть лучший бид bb, аск = bb+1. Рыночные заявки едят уровни, цена двигается, когда уровень съеден.
interface MockSt { bb: number; sizes: number[]; base: number[]; heat: number; bias: number }
const mockSt = new Map<string, MockSt>();
function mockInit(): MockSt {
  const base: number[] = [], sizes: number[] = [];
  for (let c = 0; c <= 100; c++) {
    const b = 40 + Math.random() * 260 * (c % 10 === 0 ? 2.5 : 1) * (Math.random() < 0.06 ? 3 : 1);
    base.push(b); sizes.push(b);
  }
  return { bb: 35 + Math.floor(Math.random() * 30), sizes, base, heat: 0.4, bias: 0 };
}
function mockStep(): void {
  const now = Date.now();
  for (const mk of mktAll.values()) {
    const id = mk.m.eventSlug;
    let s = mockSt.get(id);
    if (!s) { s = mockInit(); mockSt.set(id, s); }
    s.heat = Math.min(1, Math.max(0.05, s.heat + (Math.random() - 0.5) * 0.08));
    s.bias = s.bias * 0.97 + (Math.random() - 0.5) * 0.12;
    for (let c = 1; c <= 99; c++) s.sizes[c] = Math.max(2, s.sizes[c] + (s.base[c] - s.sizes[c]) * 0.04 + (Math.random() - 0.5) * 14);
    if (Math.random() < 0.03) s.bb = Math.min(96, Math.max(3, s.bb + (Math.random() < 0.5 ? -1 : 1)));
    const nT = Math.random() < s.heat * 0.7 ? 1 + (Math.random() < 0.3 ? Math.floor(Math.random() * 4) : 0) : 0;
    for (let i = 0; i < nT; i++) {
      const buy = Math.random() < 0.5 + Math.max(-0.35, Math.min(0.35, s.bias));
      let rem = Math.round(3 + Math.pow(Math.random(), 3) * (Math.random() < 0.08 ? 1500 : 300));
      let c = buy ? s.bb + 1 : s.bb;
      let lastEmptied = -1;
      while (rem > 0 && c >= 2 && c <= 98) {
        if (s.sizes[c] < 1) { lastEmptied = c; c += buy ? 1 : -1; continue; }
        const take = Math.min(rem, s.sizes[c]);
        const sz = Math.max(1, Math.round(take));
        if (Math.random() < 0.5) pushTrade({ px: c / 100, side: buy ? "BUY" : "SELL", sz, tokenId: mk.m.upTokenId });
        else pushTrade({ px: (100 - c) / 100, side: buy ? "SELL" : "BUY", sz, tokenId: mk.m.downTokenId });
        s.sizes[c] -= take; rem -= take;
        if (s.sizes[c] <= 0.5) { s.sizes[c] = 0; lastEmptied = c; c += buy ? 1 : -1; } else break;
      }
      if (lastEmptied >= 0) {
        if (buy) { s.bb = Math.min(96, lastEmptied); s.sizes[s.bb] = 30 + Math.random() * 200; }
        else { s.bb = Math.max(3, lastEmptied - 1); s.sizes[s.bb + 1] = 30 + Math.random() * 200; }
      }
    }
    // выкладываем в «живые» стаканы. Down — зеркало Up (как и на настоящей Polymarket)
    const U = getBook(mk.m.upTokenId), D = getBook(mk.m.downTokenId);
    U.bids.clear(); U.asks.clear(); D.bids.clear(); D.asks.clear();
    for (let c = Math.max(1, s.bb - 40); c <= s.bb; c++) if (s.sizes[c] >= 1) { U.bids.set(c * 10, s.sizes[c]); D.asks.set((100 - c) * 10, s.sizes[c]); }
    for (let c = s.bb + 1; c <= Math.min(99, s.bb + 41); c++) if (s.sizes[c] >= 1) { U.asks.set(c * 10, s.sizes[c]); D.bids.set((100 - c) * 10, s.sizes[c]); }
    U.seeded = D.seeded = U.snap = D.snap = true;
    U.seedAt = D.seedAt = now;
  }
}

// ───────────────────────── Chainlink: цены, по которым Polymarket считает итог ─────────────────────────
// 5-минутные up/down на Polymarket считаются по Chainlink (TWAP 60с). Откуда берём цены:
//  1) PolyBolt  wss://ws-live-v2.polymarket.com/ws — нужны CLOB API-ключи: PM_API_KEY, PM_API_SECRET, PM_API_PASSPHRASE
//     (подойдут и POLY_API_KEY/SECRET/PASSPHRASE или POLYMARKET_API_KEY/SECRET/PASSPHRASE — те же, что у торгового бота)
//  2) старый RTDS wss://ws-live-data.polymarket.com — без ключей, но Polymarket его отключает
const BOLT_URL = "wss://ws-live-v2.polymarket.com/ws";
const RTDS_URL = "wss://ws-live-data.polymarket.com";
let PM_KEY = process.env.PM_API_KEY ?? process.env.POLY_API_KEY ?? process.env.POLYMARKET_API_KEY ?? process.env.CLOB_API_KEY ?? "";
let PM_SECRET = process.env.PM_API_SECRET ?? process.env.POLY_API_SECRET ?? process.env.POLYMARKET_API_SECRET ?? process.env.CLOB_SECRET ?? process.env.CLOB_API_SECRET ?? "";
let PM_PASS = process.env.PM_API_PASSPHRASE ?? process.env.POLY_API_PASSPHRASE ?? process.env.POLYMARKET_API_PASSPHRASE ?? process.env.CLOB_PASS_PHRASE ?? process.env.CLOB_API_PASSPHRASE ?? "";
const CL_TF = 300_000; // свечи 5 минут
const MOCK_BASE: Record<string, number> = { BTC: 50000, ETH: 3000, SOL: 150, XRP: 2.4, DOGE: 0.2 };
const CLS = COINS.map((c) => ({ short: c.short, bolt: c.short.toLowerCase() + "usd", rtds: c.short.toLowerCase() + "/usd" }));
const BOLT_MAP = new Map(CLS.map((c) => [c.bolt, c.short] as [string, string]));
const RTDS_MAP = new Map(CLS.map((c) => [c.rtds, c.short] as [string, string]));

interface Cndl { t: number; o: number; h: number; l: number; c: number }
interface ClSt { candles: Cndl[]; ticks: Array<[number, number]>; tw: Array<[number, number]>; twRealAt: number; px: number | null; ts: number; at: number; ver: number }
const clSt = new Map<string, ClSt>();
function clS(short: string): ClSt {
  let s = clSt.get(short);
  if (!s) { s = { candles: [], ticks: [], tw: [], twRealAt: 0, px: null, ts: 0, at: 0, ver: 0 }; clSt.set(short, s); }
  return s;
}
let clMode = MOCK ? "mock" : "";
let clOpen = false, clTickAt = 0, clErr = "", clForceRtds = false;
let clSock: WebSocket | null = null, clPing: NodeJS.Timeout | null = null, clRetry: NodeJS.Timeout | null = null;

function pushTw(s: ClSt, t: number, v: number): void {
  const lt = s.tw[s.tw.length - 1];
  if (lt && t <= lt[0]) return;
  s.tw.push([t, v]);
  while (s.tw.length > 2000) s.tw.shift();
}
/** Свой TWAP по тикам (если настоящий поток TWAP недоступен): среднее по времени за последние 60с. */
function localTwap(s: ClSt, now: number): number | null {
  const t0 = now - 60_000;
  let area = 0, cov = 0;
  for (let i = 0; i < s.ticks.length; i++) {
    const a = Math.max(s.ticks[i][0], t0);
    const b = i + 1 < s.ticks.length ? s.ticks[i + 1][0] : now;
    if (b > a) { area += s.ticks[i][1] * (b - a); cov += b - a; }
  }
  return cov > 0 ? area / cov : null;
}
function clTick(short: string, px: number, tms: number): void {
  if (!(px > 0)) return;
  if (!(tms > 1e11)) tms = Date.now();
  const s = clS(short);
  const bt = Math.floor(tms / CL_TF) * CL_TF;
  const a = s.candles;
  const last = a[a.length - 1];
  if (!last || bt > last.t) {
    // Цена старта окна у Polymarket = последняя цена Chainlink на границе окна, а не первый тик после неё.
    // Поэтому открытие новой свечи = закрытие предыдущей (если нет тика ровно на границе) — иначе цвет свечи расходится с итогом.
    let o = px;
    if (last && last.t === bt - CL_TF && tms !== bt) o = last.c;
    a.push({ t: bt, o, h: Math.max(o, px), l: Math.min(o, px), c: px }); if (a.length > 900) a.shift();
  }
  else if (bt === last.t) { if (px > last.h) last.h = px; if (px < last.l) last.l = px; last.c = px; }
  else {
    for (let i = a.length - 2; i >= 0; i--) {
      if (a[i].t === bt) { if (px > a[i].h) a[i].h = px; if (px < a[i].l) a[i].l = px; break; }
      if (a[i].t < bt) break;
    }
    return;
  }
  const lt = s.ticks[s.ticks.length - 1];
  if (!lt || tms >= lt[0]) s.ticks.push([tms, px]);
  while (s.ticks.length > 2 && s.ticks[0][0] < tms - 90_000) s.ticks.shift();
  s.px = px; s.ts = tms; s.at = Date.now(); clTickAt = s.at; clErr = "";
  if (Date.now() - s.twRealAt > 5000) {
    const tw = localTwap(s, tms);
    if (tw !== null) pushTw(s, tms, tw);
  }
  s.ver++;
}
function clTw(short: string, v: number, tms: number): void {
  if (!(v > 0)) return;
  if (v > 1e15) v /= 1e18; // старый формат TWAP: целое с 18 знаками
  if (!(tms > 1e11)) tms = Date.now();
  const s = clS(short);
  s.twRealAt = Date.now();
  pushTw(s, tms, v);
  s.ver++;
}
let pmAt = 0, cbAt = 0, cbSock: WebSocket | null = null;
const CB_MAP = new Map(COINS.map((c) => [c.short + "-USD", c.short] as [string, string]));
const pmBy = new Map<string, number>(), cbPx = new Map<string, number>(), cbOff = new Map<string, number>();
function clTickPm(short: string, px: number, tms: number): void {
  pmAt = Date.now(); pmBy.set(short, pmAt);
  const cb = cbPx.get(short);
  if (cb && px > 0 && Date.now() - cbAt < 3000) cbOff.set(short, px - cb); // разница Chainlink − Coinbase
  clTick(short, px, tms);
}
/** Запасной источник цен: если Polymarket не отдаёт Chainlink (нужны API-ключи / поток отключён), берём Coinbase USD — он очень близок к Chainlink. */
function connectCb(): void {
  if (MOCK) return;
  const sock = new WebSocket("wss://ws-feed.exchange.coinbase.com");
  cbSock = sock;
  let ping: NodeJS.Timeout | null = null;
  sock.on("open", () => {
    sock.send(JSON.stringify({ type: "subscribe", product_ids: [...CB_MAP.keys()], channels: ["ticker"] }));
    console.log("[dom] Coinbase (запасная цена для графика): подключено");
  });
  sock.on("message", (d) => {
    try {
      const j = JSON.parse(d.toString());
      if (j.type !== "ticker") return;
      const short = CB_MAP.get(String(j.product_id));
      if (!short) return;
      cbAt = Date.now();
      cbPx.set(short, Number(j.price));
      if (Date.now() - (pmBy.get(short) ?? 0) < 5_000) return; // Polymarket жив — он главнее
      clTick(short, Number(j.price) + (cbOff.get(short) ?? 0), Date.parse(j.time));
    } catch { /* */ }
  });
  const retry = (): void => { if (ping) clearInterval(ping); if (cbSock === sock) setTimeout(connectCb, 3000); };
  ping = setInterval(() => { if (Date.now() - cbAt > 30_000) { try { sock.close(); } catch { /* */ } } }, 10_000);
  sock.on("close", retry);
  sock.on("error", () => { try { sock.close(); } catch { /* */ } });
}
function feedPts(short: string, p: any, fn: (s: string, v: number, t: number) => void): void {
  if (Array.isArray(p.data)) {
    const d = [...p.data].sort((x: any, y: any) => Number(x.timestamp) - Number(y.timestamp));
    for (const x of d) fn(short, Number(x.full_accuracy_value ?? x.value), Number(x.timestamp));
  } else {
    fn(short, Number(p.full_accuracy_value ?? p.value ?? p.price), Number(p.timestamp));
  }
}
function handleCl(raw: string, sock: WebSocket, bolt: boolean): void {
  if (!raw || raw === "PONG") return;
  let j: any;
  try { j = JSON.parse(raw); } catch { return; }
  for (const m of Array.isArray(j) ? j : [j]) {
    if (bolt) {
      if (m.op === "authed") {
        sock.send(JSON.stringify({
          op: "subscribe", rid: "s1",
          subscriptions: CLS.flatMap((c) => [
            { channel: "price.crypto", filter: { symbol: c.bolt } },
            { channel: "price.crypto.twap", filter: { symbol: c.bolt, window_seconds: 60 } },
          ]),
        }));
        continue;
      }
      if (m.op === "error") {
        clErr = `PolyBolt: ${m.code}${m.channel ? " (" + m.channel + ")" : ""}`;
        if (m.code === "auth_invalid" || m.code === "auth_required") { clForceRtds = true; try { sock.close(); } catch { /* */ } }
        continue;
      }
      if (m.op) continue;
      const p = m.payload;
      if (!p || Array.isArray(p)) continue;
      const short = BOLT_MAP.get(String(p.symbol ?? "").toLowerCase());
      if (!short) continue;
      if (m.channel === "price.crypto") feedPts(short, p, clTickPm);
      else if (m.channel === "price.crypto.twap") feedPts(short, p, clTw);
    } else {
      const p = m.payload;
      if (!p) continue;
      const short = RTDS_MAP.get(String(p.symbol ?? "").toLowerCase());
      if (!short) continue;
      if (m.topic === "crypto_prices_chainlink") feedPts(short, p, clTickPm);
      else if (m.topic === "crypto_prices_twap_sixty") feedPts(short, p, clTw);
    }
  }
}
function connectCl(): void {
  if (MOCK) return;
  if (clRetry) { clearTimeout(clRetry); clRetry = null; }
  const haveKeys = !!(PM_KEY && PM_SECRET && PM_PASS);
  const bolt = haveKeys && !clForceRtds;
  clMode = bolt ? "polybolt" : "rtds";
  const sock = new WebSocket(bolt ? BOLT_URL : RTDS_URL);
  clSock = sock;
  sock.on("open", () => {
    clOpen = true;
    if (bolt) {
      sock.send(JSON.stringify({ op: "auth", rid: "a1", auth: { apiKey: PM_KEY, secret: PM_SECRET, passphrase: PM_PASS } }));
    } else {
      sock.send(JSON.stringify({
        action: "subscribe",
        subscriptions: CLS.flatMap((c) => [
          { topic: "crypto_prices_chainlink", type: "*", filters: JSON.stringify({ symbol: c.rtds }) },
          { topic: "crypto_prices_twap_sixty", type: "*", filters: JSON.stringify({ symbol: c.rtds }) },
        ]),
      }));
      clPing = setInterval(() => { try { sock.send("PING"); } catch { /* */ } }, 5000);
    }
    console.log(`[dom] Chainlink: подключено (${clMode})`);
  });
  sock.on("message", (d) => { try { handleCl(d.toString(), sock, bolt); } catch { /* */ } });
  const retry = (): void => {
    clOpen = false;
    if (clPing) clearInterval(clPing);
    if (clSock !== sock) return;
    if (!clTickAt || Date.now() - clTickAt > 15_000) {
      if (!clErr) clErr = bolt ? "PolyBolt не отдаёт цены" : (haveKeys ? "RTDS не отвечает" : "RTDS не отдаёт цены (Polymarket его отключает). Задай CLOB API-ключи: PM_API_KEY, PM_API_SECRET, PM_API_PASSPHRASE");
      if (!bolt && haveKeys) clForceRtds = false; // пробуем снова PolyBolt
    }
    clRetry = setTimeout(connectCl, 2500);
  };
  sock.on("close", retry);
  sock.on("error", () => { try { sock.close(); } catch { /* */ } });
}
// если поток завис (подключен, но тишина) — переподключаемся
setInterval(() => {
  if (!MOCK && clOpen && clTickAt && Date.now() - clTickAt > 20_000) { try { clSock?.close(); } catch { /* */ } }
}, 5000);

function clStatus(short: string): any {
  const s = clS(short);
  const fresh = MOCK || (s.at > 0 && Date.now() - s.at < 8000);
  const viaCb = !MOCK && Date.now() - (pmBy.get(short) ?? 0) > 5_000 && Date.now() - cbAt < 10_000;
  return { mode: viaCb ? "Coinbase USD (замена Chainlink)" : (clMode || "—"), ok: fresh, err: fresh ? "" : (clErr || "ждём данные от Polymarket…"), twReal: Date.now() - s.twRealAt < 8000, lag: s.at && s.ts ? Math.max(0, s.at - s.ts) : null };
}

function mockCl(): void {
  const now = Date.now();
  for (const c of COINS) {
    const s = clS(c.short);
    const base = MOCK_BASE[c.short] ?? 100;
    if (s.candles.length === 0) {
      let q = base;
      const t0 = Math.floor(now / CL_TF) * CL_TF;
      for (let i = 90; i >= 1; i--) {
        const o = q, cc = o * (1 + (Math.random() - 0.5) * 0.004);
        s.candles.push({ t: t0 - i * CL_TF, o, h: Math.max(o, cc) * (1 + Math.random() * 0.0015), l: Math.min(o, cc) * (1 - Math.random() * 0.0015), c: cc });
        q = cc;
      }
      s.px = q;
    }
    clTick(c.short, (s.px ?? base) * (1 + (Math.random() - 0.5) * 0.0005), now);
  }
}

interface PxClient { res: http.ServerResponse; short: string; ver: number; twT: number; lastSt: number }
const pxClients = new Set<PxClient>();
// каждые 40 мс отдаём всем открытым графикам то, что изменилось (свеча, цена, новые точки TWAP)
setInterval(() => {
  const now = Date.now();
  for (const c of pxClients) {
    try {
      const s = clS(c.short);
      if (c.res.writableNeedDrain) continue;
      const msg: any = {};
      let any = false;
      if (s.ver !== c.ver) {
        c.ver = s.ver; any = true;
        msg.cur = s.candles[s.candles.length - 1];
        msg.prev = s.candles.length > 1 ? s.candles[s.candles.length - 2] : null;
        msg.px = s.px; msg.ts = s.ts;
        const nt: Array<[number, number]> = [];
        for (let i = s.tw.length - 1; i >= 0 && s.tw[i][0] > c.twT; i--) nt.unshift(s.tw[i]);
        if (nt.length) { msg.tw = nt; c.twT = nt[nt.length - 1][0]; }
      }
      if (now - c.lastSt > 1000) { c.lastSt = now; msg.st = clStatus(c.short); any = true; }
      if (any) c.res.write("data: " + JSON.stringify(msg) + "\n\n");
    } catch { pxClients.delete(c); }
  }
}, 15);

// ───────────────────────── поток в браузер (SSE) ─────────────────────────
interface Stream { key: string; pin: string; slug: string; lastSeq: number; sig: string; tick: number; lastErr: number; res: http.ServerResponse; prev?: Map<string, Map<number, number>>; sk?: number; stall?: number; mm?: number }

function profile(tok: string, openMs: number): Array<[number, number, number]> {
  const m = new Map<number, [number, number]>();
  for (const t of trades.get(tok) ?? []) {
    if (t.t < openMs - 5000) continue;
    const c = Math.round(t.px * 100);
    const e = m.get(c) ?? [0, 0];
    if (t.side === "BUY") e[0] += t.sz; else e[1] += t.sz;
    m.set(c, e);
  }
  return [...m].map(([c, e]) => [c, Math.round(e[0]), Math.round(e[1])] as [number, number, number]);
}

function pickMk(st: Stream): { mk: Mkt | undefined; nav: any } {
  const L = mktLists.get(st.key) ?? [];
  const now = Date.now();
  if (!L.length) return { mk: undefined, nav: null };
  let li = L.findIndex((m) => m.m.closeTimeMs > now);
  if (li < 0) li = L.length - 1;
  let idx = li;
  const pinned = st.pin ? L.findIndex((m) => m.m.eventSlug === st.pin) : -1;
  if (pinned >= 0) idx = pinned;
  else if (li > 0 && L[li - 1].m.closeTimeMs <= now && now - L[li - 1].m.closeTimeMs < GRACE_MS) idx = li - 1; // окно закончилось — показываем его, пока не придёт резолв
  const mk = L[idx];
  const state = mk.m.closeTimeMs <= now ? "closed" : (mk.openMs > now ? "future" : "live");
  return { mk, nav: { prev: idx > 0 ? L[idx - 1].m.eventSlug : null, next: idx + 1 < L.length ? L[idx + 1].m.eventSlug : null, rel: idx - li, state, pinned: pinned >= 0 } };
}
function streamTick(st: Stream): void {
  const pk = pickMk(st);
  const mk = pk.mk;
  if (mk) { if (!warmSeen.has(mk.m.eventSlug) && clobSvc && !MOCK) void Promise.resolve(clobSvc.warmMeta?.([mk.m.upTokenId, mk.m.downTokenId])).catch(() => undefined); warmSeen.set(mk.m.eventSlug, Date.now()); lastLivePoll = Date.now(); }
  const nx = pk.nav?.next ? mktAll.get(pk.nav.next) : undefined;
  if (mk) viewed.set(mk.m.eventSlug, Date.now());
  if (nx) viewed.set(nx.m.eventSlug, Date.now());
  if (nx && clobSvc && !MOCK && !warmSeen.has(nx.m.eventSlug)) { warmSeen.set(nx.m.eventSlug, Date.now()); void Promise.resolve(clobSvc.warmMeta?.([nx.m.upTokenId, nx.m.downTokenId])).catch(() => undefined); }
  if (!mk) {
    if (Date.now() - st.lastErr > 1000) {
      st.lastErr = Date.now();
      st.res.write("data: " + JSON.stringify({ err: "рынок не найден (ещё грузится или такого окна сейчас нет)" }) + "\n\n");
    }
    return;
  }
  const reset = st.slug !== mk.m.eventSlug;
  if (reset) { st.slug = mk.m.eventSlug; st.lastSeq = 0; st.sig = ""; st.tick = 0; st.stall = stallSeq; }
  const up = mk.m.upTokenId, dn = mk.m.downTokenId;
  touchToken(up); touchToken(dn);
  kickBinance(mk);

  const bs = binSnap.get(mk.key);
  const msg: any = {
    now: Date.now(), slug: mk.m.eventSlug, open: mk.openMs, close: mk.m.closeTimeMs, title: mk.m.title, coin: mk.short, w: mk.w,
    feed: { ws: MOCK ? true : wsOpen, last: wsLastEvent ? Math.round((Date.now() - wsLastEvent) / 1000) : null, ping: pmPing, mps: msgRate, lag: loopLag, gap: pmGap, rs: resyncN },
    nav: pk.nav,
    bin: bs ? { px: bs.px, open: bs.openMs === mk.openMs ? bs.open : null } : null,
  };
  if (reset) msg.reset = true;
  checkMismatch(up);
  const mm = mismatches.filter((x) => x.tok === up && x.id > (st.mm ?? 0));
  if (mm.length) { msg.mm = mm.map((x) => x.text); st.mm = mm[mm.length - 1].id; }
  msg.ids = [up, dn]; // чтобы браузер мог сам взять картинку стакана у Polymarket
  if (st.sk) { msg.sk = st.sk; st.sk = 0; }
  // паузы именно этого стакана (Down зеркален Up, поэтому хватает одного)
  const stalls = watches.get(up)?.list.filter((x) => x.id > (st.stall ?? 0));
  if (stalls?.length) { msg.stalls = stalls; st.stall = stalls[stalls.length - 1].id; }

  const bu = aggBook(up), bd = aggBook(dn);
  const sig = JSON.stringify([bu, bd]);
  if (sig !== st.sig) {
    st.sig = sig;
    st.prev ??= new Map();
    if (reset) st.prev.clear();
    const diff = (name: string, cur: Lvl[]): Lvl[] => {
      const old = st.prev!.get(name) ?? new Map<number, number>(), now = new Map<number, number>(cur), out: Lvl[] = [];
      for (const [c, v] of now) if (old.get(c) !== v) out.push([c, v]);
      for (const c of old.keys()) if (!now.has(c)) out.push([c, 0]);
      st.prev!.set(name, now);
      return out;
    };
    msg.du = { b: diff("ub", bu?.b ?? []), a: diff("ua", bu?.a ?? []) };
    msg.dd = { b: diff("db", bd?.b ?? []), a: diff("da", bd?.a ?? []) };
  }

  const fresh: any[] = [];
  const take = (tok: string, idx: number): void => {
    const a = trades.get(tok);
    if (!a) return;
    for (let i = a.length - 1; i >= 0 && a[i].seq > st.lastSeq; i--) {
      const t = a[i];
      if (t.t >= mk.openMs - 5000) fresh.push([t.seq, t.t, idx, t.side === "BUY" ? 1 : 0, t.px, t.sz]);
    }
  };
  take(up, 0); take(dn, 1);
  st.lastSeq = seqCounter;
  fresh.sort((x, y) => x[0] - y[0]);
  if (fresh.length) msg.tr = reset ? fresh.slice(-300) : fresh;
  if (reset) msg.hist = true;

  if (reset || st.tick % 16 === 0) msg.prof = { up: profile(up, mk.openMs), down: profile(dn, mk.openMs) };
  st.tick++;
  st.res.write("data: " + JSON.stringify(msg) + "\n\n");
}

// ───────────────────────── страница ─────────────────────────
const PAGE = String.raw`<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Терминал Polymarket</title>
<style>
:root{--bg:#0b1016;--panel:#10161d;--line:#1d2733;--tx:#d6dde6;--mut:#6f7c8b;--y:#e0b341;--acc:#3f8fe8;--buy:rgb(74,150,220);--sell:rgb(226,70,80);--upc:#24c87d;--dnc:#e0a13a;--pos:#24c87d;--neg:#f05064}
:root.light{--bg:#eef1f5;--panel:#fff;--line:#d9e0e8;--tx:#1b2430;--mut:#7a8794;--y:#a87800;--acc:#1a6fd0;--upc:#0d8a52;--dnc:#b87a10;--pos:#0d8a52;--neg:#c0283f}
*{box-sizing:border-box}html,body{margin:0;background:var(--bg);color:var(--tx);font:12px/1.35 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
html,body{height:100%}body{padding:8px 12px;display:flex;flex-direction:column;overflow:hidden}
body.real{box-shadow:inset 0 0 0 3px #e0314b}
#realBar{display:none;margin-bottom:6px;padding:4px 10px;background:#e0314b;color:#fff;border-radius:6px;font-weight:700}body.real #realBar{display:block}
.btn.realb{border-color:#e0314b;color:#e0314b}.btn.realb.on{background:#e0314b;color:#fff}
.top{display:flex;flex-wrap:wrap;gap:6px 8px;align-items:center;margin-bottom:6px}
.btn{background:var(--panel);border:1px solid var(--line);color:var(--tx);padding:4px 9px;border-radius:5px;cursor:pointer;font:inherit}
.btn.on{background:var(--acc);border-color:var(--acc);color:#fff}
.sp{flex:1}.mut{color:var(--mut)}.upl{color:var(--upc)}.dnl{color:var(--dnc)}.pos{color:var(--pos)}.neg{color:var(--neg)}
.head{display:flex;flex-wrap:wrap;gap:4px 18px;align-items:baseline;margin-bottom:6px;padding:6px 10px;background:var(--panel);border:1px solid var(--line);border-radius:6px}
.head b{font-size:14px}
.grid{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:8px;align-items:start}
@media (max-width:760px){body:not(.embed) .grid{grid-template-columns:minmax(0,1fr)}}
.box{background:var(--panel);border:1px solid var(--line);border-radius:6px;overflow:hidden}
.box h3{margin:0;padding:5px 10px;font-size:12px;border-bottom:1px solid var(--line);display:flex;justify-content:space-between;gap:8px}
canvas{display:block;width:100%}
.tapebox{height:calc(100vh - 150px);min-height:300px;overflow:auto}
.tr{position:relative;display:flex;gap:6px;align-items:center;padding:2px 8px;border-bottom:1px solid var(--line);overflow:hidden}
.tr>span{position:relative;z-index:1}
.tr .bar{position:absolute;left:0;top:0;bottom:0;z-index:0}
.tr .t{color:var(--mut);width:58px}.tr .px{width:46px;text-align:right}.tr .sz{width:62px;text-align:right}.tr .usd{width:58px;text-align:right}
.tr small{color:var(--mut);margin-left:3px;font-size:10px}
.chip{display:inline-block;border-radius:8px;font-size:10px;width:38px;text-align:center}
.chip.Up{background:rgba(36,200,125,.18);color:var(--upc)}.chip.Down{background:rgba(224,161,58,.2);color:var(--dnc)}
.buy{color:var(--buy)}.sell{color:var(--sell)}
.big1{box-shadow:inset 3px 0 0 var(--y)}.big2{box-shadow:inset 4px 0 0 #b53df0;font-weight:700}
.note{padding:6px 10px;color:var(--mut);font-size:11px}
.seg{display:inline-flex;gap:4px;align-items:center}
.btn.sm{padding:2px 7px;font-size:11px}
.foot{border-top:1px solid var(--line);padding:5px 8px;font-size:11px;min-height:76px}
.frow{display:flex;flex-wrap:wrap;gap:4px 6px;align-items:center;margin:2px 0}
.foot input{width:64px;background:var(--bg);color:var(--tx);border:1px solid var(--line);border-radius:4px;padding:2px 5px;font:inherit}
.chp{cursor:pointer;border:1px solid var(--line);border-radius:4px;padding:1px 7px;background:var(--bg)}
.chp.on{background:var(--acc);border-color:var(--acc);color:#fff}
.toast{position:fixed;left:50%;bottom:18px;transform:translateX(-50%);background:rgba(15,20,25,.94);color:#fff;border:1px solid #3a4756;border-radius:8px;padding:7px 14px;z-index:9;opacity:0;pointer-events:none;transition:opacity .15s}
.toast.show{opacity:1}
canvas{user-select:none;-webkit-user-select:none}
.tabs{display:inline-flex;gap:4px}
.fin{display:flex;flex-wrap:wrap;gap:4px 16px;align-items:baseline;margin-bottom:6px;padding:6px 10px;background:var(--panel);border:1px solid var(--line);border-radius:6px}
.finbig{font-size:16px}
.info{display:flex;flex-wrap:wrap;gap:6px;margin-bottom:6px}.info>div{flex:1 1 auto;margin:0!important;padding:4px 10px!important}
#help{display:none;position:fixed;left:12px;right:12px;bottom:12px;max-height:55vh;overflow:auto;z-index:8;background:var(--panel);border:1px solid var(--acc);border-radius:8px;box-shadow:0 8px 30px rgba(0,0,0,.5)}#help.show{display:block}
.main{flex:1;min-height:0;display:grid;grid-template-columns:minmax(0,var(--la,6fr)) 8px minmax(0,var(--ra,4fr));grid-template-rows:minmax(0,1fr)}
.grid{min-height:0;height:100%;align-items:stretch!important;display:grid;grid-template-columns:minmax(0,var(--ba,1fr)) 8px minmax(0,var(--bb,1fr));grid-template-rows:minmax(0,1fr);gap:0}
.grid .box{display:flex;flex-direction:column;min-height:0}.grid .box canvas{flex:none}
.charts{min-height:0;display:flex;flex-direction:column}
.charts .box{display:flex;flex-direction:column;min-height:0}
#cb1{flex:var(--c1,5) 1 0}#cb2{flex:var(--c2,5) 1 0}
.charts canvas{flex:1 1 0;min-height:0;width:100%;height:0}
.vsp{cursor:col-resize;position:relative}.vsp:hover,.vsp.drag{background:var(--acc);opacity:.5}
.rsz{flex:none;height:8px;cursor:row-resize;position:relative}.rsz:hover,.rsz.drag{background:var(--acc);opacity:.5}
@media (max-width:900px){body:not(.embed){height:auto;overflow:auto}body:not(.embed) .main{display:block}body:not(.embed) .grid{height:85vh}body:not(.embed) .charts{height:90vh;margin-top:8px}body:not(.embed) .vsp{display:none}}
/* чтобы меняющийся текст не двигал страницу */
#stat{order:99;flex:0 0 100%;height:16px;line-height:16px}
#stat,.box h3,#fin,#head,#posUp,#posDown{white-space:nowrap;overflow:hidden;text-overflow:ellipsis;min-width:0;font-variant-numeric:tabular-nums}
.box h3{flex:none;height:28px}
#fin,#head{flex-wrap:nowrap}
.info>div{flex:1 1 0!important}
.foot{height:100px;flex:none;overflow:hidden}
#posUp,#posDown{display:block;height:18px}
.foot .frow:last-child{flex-wrap:nowrap;overflow:hidden;white-space:nowrap}
/* финрез и кнопки всегда видны, обрезается только длинный текст */
#fin{flex:0 1 62%!important}#fStat{order:99}
/* режим двух монет */
body.embed{padding:3px 6px}body.embed .top{gap:3px 4px;margin-bottom:2px}body.embed .btn{padding:1px 6px;font-size:11px}
body.embed #realBar,body.embed #stat{display:none}body.embed .info{margin-bottom:3px}body.embed .info>div{padding:2px 8px!important}
body.embed .foot{height:74px;padding:2px 6px}body.embed .frow{margin:1px 0}
body.embed #bMode,body.embed #bPal,body.embed #bProf,body.embed #bDens,body.embed #bMinus,body.embed #bPlus,body.embed #bZm,body.embed #bZp{display:none}
body.embed .seg:has(#bMinus),body.embed .seg:has(#bZm){display:none}
body.embed .info{flex-direction:column;flex-wrap:nowrap;gap:2px}body.embed .info>div{flex:none!important;height:24px}body.embed #fin{align-items:center}
body.embed .grid{gap:0}body.embed .grid .vsp{width:4px}body.embed .grid{grid-template-columns:minmax(0,var(--ba,1fr)) 4px minmax(0,var(--bb,1fr))}
body.embed .foot .chp{padding:1px 3px}body.embed .foot input{width:44px}
body.embed #theme,body.embed .top>b.mut[title="версия файла"]{display:none}
body.embed .foot{height:84px}body.embed .foot .frow:first-child{flex-wrap:nowrap;overflow:hidden;gap:3px}body.embed .foot .frow:first-child .mut{display:none}
body.embed #bHelp,body.embed .top .seg .mut{display:none}
body.emb2 #fin{visibility:hidden}body.emb2 #bReal,body.emb2 #bal,body.emb2 #theme,body.emb2 #bDual,body.emb2 #bDir{display:none}
/* чистый вид */
:root{--bg:#090d13;--panel:#10161f;--line:#1c2533;--mut:#74829a}
body{font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;padding:8px}
#bar{display:flex;align-items:center;gap:10px;margin-bottom:8px;padding:6px 10px;background:var(--panel);border:1px solid var(--line);border-radius:12px;height:52px;flex:none;white-space:nowrap}
#bar .btn,#menu .btn{border-radius:8px;background:transparent}#bar .btn:hover,#menu .btn:hover{border-color:var(--acc)}
#bar .btn.on{background:var(--acc)}#bar .btn.realb.on{background:#e0314b}
#coins,#wins{display:flex;gap:2px}#coins .btn:not(.on),#wins .btn:not(.on){border-color:transparent;color:var(--mut)}
#kpi{flex:1;display:flex;justify-content:center;gap:32px;font-family:system-ui,-apple-system,Segoe UI,sans-serif}
.kpi{display:flex;flex-direction:column;align-items:center;line-height:1.15;min-width:74px}
.kpi small{font-size:10px;color:var(--mut);text-transform:uppercase;letter-spacing:.08em}
.kpi b{font-size:19px;font-variant-numeric:tabular-nums;color:inherit}#kFin b.pos{color:var(--pos)}#kFin b.neg,#tmr.neg{color:var(--neg)}
#acts{display:flex;gap:4px}
#menu{display:none;position:fixed;top:66px;right:8px;z-index:11;width:min(440px,94vw);max-height:80vh;overflow:auto;padding:10px;gap:6px;flex-wrap:wrap;align-items:center;background:var(--panel);border:1px solid var(--acc);border-radius:12px;box-shadow:0 12px 40px rgba(0,0,0,.6)}
#menu.show{display:flex}#menu #stat,body.embed #menu #stat{display:block;order:98;height:auto;white-space:normal}
#menu #fin,#menu #head{display:flex;flex-wrap:wrap!important;white-space:normal;width:100%;flex:none!important;margin:0;border:0;padding:0;order:99;visibility:visible;height:auto}
#menu #fLbl,#menu .sp{display:none}
.box{border-radius:12px}.box h3{font-weight:600}
.foot .mut[id^=hint]{display:none}
#realBar,body.real #realBar{display:none}
body.embed #menu #bMode,body.embed #menu #bPal,body.embed #menu #bProf,body.embed #menu #bDens,body.embed #menu #bMinus,body.embed #menu #bPlus,body.embed #menu #bZm,body.embed #menu #bZp{display:inline-block}
body.embed #menu .seg,body.embed #menu .seg:has(#bMinus),body.embed #menu .seg:has(#bZm){display:inline-flex}
body.embed #menu #bHelp,body.embed #menu .seg .mut,body.embed #menu #theme{display:inline-block}
body.embed #bar{gap:6px;padding:4px 6px}body.embed #kpi{gap:14px}body.embed #bar .btn{padding:3px 6px}
body.emb2 #kFin,body.emb2 #kDep,body.emb2 #bReal{display:none}
.chase{display:flex;align-items:center;gap:3px;padding:0 6px;border:1px solid var(--line);border-radius:8px;cursor:pointer}
.chase:has(#chk:checked){border-color:var(--acc);color:var(--acc)}
.chase:has(#atk:checked){border-color:var(--acc);color:var(--acc)}.chase input[type=number]{width:34px;background:var(--bg);color:inherit;border:0;font:inherit}
body.embed #kpi{gap:8px}body.embed .kpi{min-width:56px}
</style></head><body>
<div class="top">
  <span id="coins"></span><span id="wins"></span>
  <button class="btn" id="bAuto">⌖ автоцентр</button>
  <button class="btn" id="bMode">скорость: лента</button>
  <button class="btn" id="bPal">палитра</button>
  <button class="btn" id="bProf">кластеры</button>
  <button class="btn" id="bDens">плотность ×4</button>
  <span class="seg"><button class="btn" id="bMinus">−</button><button class="btn" id="bPlus">+</button><span class="mut">шарики</span></span>
  <span class="seg"><button class="btn" id="bRm">−</button><button class="btn" id="bRp">+</button><span class="mut">строки</span></span>
  <span class="seg"><button class="btn" id="bZm">−</button><button class="btn" id="bZp">+</button><span class="mut">зона</span></span>
  <span class="sp"></span><span class="mut" id="stat"></span>
  <button class="btn" id="bPrev" title="предыдущее окно">◀ окно</button><button class="btn" id="bNext" title="следующее окно">окно ▶</button><button class="btn" id="bDirect" title="брать картинку стакана напрямую у Polymarket"></button><button class="btn" id="bLive" title="вернуться к идущему окну и дальше переключаться само">авто</button><button class="btn" id="bSnd" title="звук входа/выхода">🔊</button><b id="bal" class="mut" title="свободные деньги на счёте Polymarket"></b><button class="btn realb" id="bReal">РЕАЛ: выкл</button><button class="btn" id="bHelp">? справка</button><b class="mut" title="версия файла">v17</b><button class="btn" id="theme">☾/☀</button><button class="btn" id="bDual">BTC+ETH</button><button class="btn" id="bDir">⇆</button>
</div>
<div class="info"><div class="fin" id="fin"><span class="mut" id="fLbl">ФИНРЕЗ</span><b class="finbig" id="fTot"></b><span id="fReal"></span><span id="fUn"></span><span class="mut" id="fStat"></span><button class="btn sm" id="finReset">обнулить</button><button class="btn sm" id="bStats">📈 статистика</button><button class="btn sm" id="bLog">📋 копировать логи</button></div>
<div class="head" id="head">Загрузка…</div></div>
<div id="realBar">🔴 РЕАЛ ВКЛЮЧЁН — ордера уходят на биржу настоящими деньгами</div>
<div class="main" id="main">
<div class="grid">
  <div class="box"><h3><span class="upl">▲ UP</span><span class="mut" id="upsum"></span></h3><canvas id="cUp"></canvas><div class="foot"><div class="frow" id="chUp"></div><div class="frow" id="posUp"></div><div class="frow"><button class="btn sm" id="exitUp">Выйти (Д)</button><button class="btn sm" id="cancelUp">Снять лимитки (пробел)</button><span class="mut" id="hintUp"></span></div></div></div>
  <div class="vsp" id="vsp2" title="тяни — ширина стаканов"></div>
  <div class="box"><h3><span class="dnl">▼ DOWN</span><span class="mut" id="dnsum"></span></h3><canvas id="cDn"></canvas><div class="foot"><div class="frow" id="chDown"></div><div class="frow" id="posDown"></div><div class="frow"><button class="btn sm" id="exitDown">Выйти (Д)</button><button class="btn sm" id="cancelDown">Снять лимитки (пробел)</button><span class="mut" id="hintDown"></span></div></div></div>
  <div hidden><span id="tabT"></span><span id="tabJ"></span><span id="tapesum"></span><div id="tape"></div></div>
</div>
<div class="vsp" id="vsp" title="тяни — ширина стаканов/графиков"></div>
<div class="charts" id="charts">
  <div class="box" id="cb1"><h3><span id="clT">Chainlink</span><span><span id="clS" class="mut"></span> <button class="btn sm" id="lnCl" title="свечи или линия">линия</button> <button class="btn sm" id="rsCl" title="вернуть авто-масштаб">авто</button></span></h3><canvas id="cCl"></canvas></div>
<div class="rsz" id="rsz" title="тяни — высота графиков"></div>
  <div class="box" id="cb2"><h3><span id="bnT">Binance</span><span><span id="bnS" class="mut"></span> <button class="btn sm" id="lnBn" title="свечи или линия">линия</button> <button class="btn sm" id="rsBn" title="вернуть авто-масштаб">авто</button></span></h3><canvas id="cBn"></canvas></div>
</div>
</div>
<div id="stats" style="display:none;position:fixed;inset:6% 8%;z-index:10;flex-direction:column;gap:8px;padding:12px;background:var(--panel);border:1px solid var(--acc);border-radius:8px;box-shadow:0 10px 40px rgba(0,0,0,.6)">
<div class="frow"><button class="btn" id="stR">реал</button><button class="btn" id="stP">бумага</button><span class="sp"></span><button class="btn" id="stX">✕</button></div>
<div id="stInfo" class="frow" style="gap:6px 18px"></div><canvas id="stC" style="flex:1;min-height:0;height:0"></canvas></div>
<div class="toast" id="toast"></div>
<div class="note" id="help">Левый Shift — вернуть центр обоих стаканов. <b>V + ЛКМ</b> по цене — отложенная покупка: когда ask дойдёт до этой цены (упадёт или вырастет), мгновенно купит по рынку выбранный объём; повторный V+ЛКМ на той же цене или Пробел — снять.  <b>ТВХ:</b> если часть позиции закрыта в плюс, зелёная зона и линия входа сдвигаются вниз на зафиксированную прибыль (точка безубытка по остатку).  Цифры <b>1–5</b> — готовые объёмы (двойной клик по кнопке объёма — поменять число). <b>Shift+Д</b> — выйти из «пыли»: если остаток меньше минимума биржи, докупит до минимума и продаст всё. <b>C + ЛКМ</b> по цене в стакане — тейк-профит (выше текущей цены) или стоп-лосс (ниже текущей, можно в плюс), повторный C+ЛКМ на той же цене снимает. Кнопки «◀ окно / окно ▶» листают окна (в т.ч. закрытое до резолва и будущие), «авто» — вернуться к идущему. Перегородка между стаканами меняет их ширину. 🔊 — звук входа/выхода. <b>Графики:</b> колесо по графику — ширина свечей; колесо по шкале цен справа — масштаб цены; тяни шкалу цен справа вверх/вниз — масштаб цены; тяни шкалу времени внизу влево/вправо — ширина свечей; тяни сам график — двигаешь по времени и цене; двойной клик или кнопка «авто» — вернуть как было. Перегородка между стаканами и графиками — ширина, полоска между двумя графиками — высота (двойной клик — сброс). Как в Tiger: красная зона — заявки на продажу, синяя — на покупку, светлые строки — лучшие цены, серая ячейка — последняя сделка. Оранжевая полоска — объём уровня; яркая оранжевая — плотность, фиолетовая — крупная плотность (пунктир через весь график + сколько она стоит). Слева летят пузыри сделок со скоростью ленты, размер = сколько съели; свежая сделка — квадрат, потом круг; пунктирная цепочка — путь цены. Панель слева сверху: проданный/купленный объём за окно и дельта. Колесо мыши — листать, C или двойной клик по графику — вернуть центр. <b>Бумажная торговля:</b> ЛКМ по бидам — лимитка на покупку, ПКМ по аскам — лимитка на продажу (в лонге выше входа это тейк-профит), ЛКМ по аскам — купить по рынку, ПКМ по бидам — продать по рынку, средняя кнопка или клик по метке заявки справа — снять заявку, Пробел — снять лимитки, Д — выйти из позы (для стакана под мышью, если мышь не на стакане — для обоих). Зелёная/красная полоса справа растягивается от цены входа до текущей цены. Объём сделки выбирается под стаканом. Кнопки «зона −/+» меняют яркость заливки прибыли/убытка. Внизу два свечных графика 5м: Chainlink (по нему Polymarket считает итог; жёлтая линия — TWAP 60с, оранжевая пунктирная — цена-цель) и Binance. Колесо мыши на графике — масштаб по времени.</div>
<script>
var COINS=["BTC","ETH","SOL","XRP","DOGE"];
var coin="BTC",win=5,auto=true,mode="tape",bscale=1,RH=14,pal="tiger",showProf=true,dmult=4,zoneA=0.3;
var PRW=62,VOLW=118,PROWF=64,OW=72,DMULTS=[2.5,4,6,10];
var qs=new URLSearchParams(location.search),tk=qs.get("t")||"";
try{var sv=JSON.parse(localStorage.getItem("domSel")||"{}");if(sv.coin)coin=sv.coin;if(sv.win)win=sv.win;if(sv.light)document.documentElement.classList.add("light");if(sv.mode)mode=sv.mode;if(sv.bscale)bscale=sv.bscale;if(sv.pal)pal=sv.pal;if(sv.rowh)RH=sv.rowh;if(sv.prof===false)showProf=false;if(sv.dmult)dmult=sv.dmult;if(sv.zone)zoneA=sv.zone}catch(e){}
var EMB=Number(qs.get("embed"))||0;
if(EMB){coin=qs.get("coin")||coin;document.body.classList.add("embed","emb"+EMB);PRW=40;VOLW=82;PROWF=38;OW=50;document.addEventListener("mouseenter",function(){window.focus()});document.documentElement.addEventListener("mouseenter",function(){window.focus()})}

var sv0="BTC";try{sv0=JSON.parse(localStorage.getItem("domSel")||"{}").coin||"BTC"}catch(e){}
var PC={};
function palette(){
  var light=document.documentElement.classList.contains("light"),tg=(pal==="tiger"),cs=(pal==="cs"),key=(light?"L":"D")+pal;
  if(PC[key])return PC[key];
  var C={};
  C.buy=tg?(light?"40,110,190":"74,150,220"):(light?"13,138,82":"36,200,125");
  C.sell=light?"192,40,63":"226,70,80";
  if(!light){
    C.bg="#0f1419";C.grid="rgba(255,255,255,.05)";C.grid2="rgba(255,255,255,.12)";C.tx="#dfe6ee";C.mut="#7d8a99";C.sizeT="#f1f4f8";C.priceT="#ece3c4";
    C.askBand="#5a1d20";C.askBest="#b3272c";C.bidBand=tg?"#2a4764":"#16402e";C.bidBest=tg?"#5f93c4":"#27a06b";C.spr="#161d25";
    C.lab="255,255,255";C.ltBg="#9aa4ad";C.ltTx="#14181d";C.sp="#e0b341";
  }else{
    C.bg="#ffffff";C.grid="rgba(0,0,0,.07)";C.grid2="rgba(0,0,0,.16)";C.tx="#1b2430";C.mut="#7a8794";C.sizeT="#1b2430";C.priceT="#3b3216";
    C.askBand="#f2c4c4";C.askBest="#e58f8f";C.bidBand=tg?"#c4d6ea":"#bfe7d2";C.bidBest=tg?"#8fb4da":"#8ed2b0";C.spr="#f1f3f6";
    C.lab="27,36,48";C.ltBg="#555c63";C.ltTx="#ffffff";C.sp="#a87800";
  }
  C.bar="#b9692a";C.bar1="#ff9a2e";C.bar2="#b53df0";C.cyan="#19d3e6";C.rose="#ff9db0";C.hov=light?"rgba(0,0,0,.08)":"rgba(255,255,255,.10)";
  if(cs){ // палитра «как на скрине»: цвета сняты пикселями со скриншота
    C.bg="#fffeff";C.grid="rgba(0,0,0,.07)";C.grid2="rgba(0,0,0,.16)";C.tx="#241010";C.mut="#7a8794";
    C.askBand="#fee1e3";C.askBest="#f6aebf";C.bidBand="#9fff9b";C.bidBest="#95c094";C.spr="#fffeff";
    C.buy="101,186,96";C.sell="231,76,101";C.bar="#eaa933";
    C.zt=["#24100f","#002a00"];C.sizeT="#24100f";C.priceT="#24100f";
    C.bst=["#4fa34c","#dd2653"];C.btx=["#003000","#450000"];
    C.lab="27,36,48";C.ltBg="#9aa4ad";C.ltTx="#14181d";C.sp="#a87800";C.hov="rgba(0,0,0,.08)";
  }
  C.pbuy="rgba("+C.buy+",.6)";C.psell="rgba("+C.sell+",.6)";
  PC[key]=C;return C;
}
function applyPal(){var C=palette(),r=document.documentElement.style;r.setProperty("--buy","rgb("+C.buy+")");r.setProperty("--sell","rgb("+C.sell+")")}

function mkView(id){return{c:document.getElementById(id),have:false,cen:50,tgt:50,bb:0,ba:100,bid:{},ask:{},dbid:{},dask:{},maxS:30,maxP:10,med:1,t1:60,t2:132,dsince:{}}}
var V={Up:mkView("cUp"),Down:mkView("cDn")};
var B,PR,FL,LT,tape,arr,M=null,BIN=null,FEED=null,skew=0,P=0,spd=60,rateG=0,tapeDirty=false;
function clearAll(){
  B={Up:[],Down:[]};PR={Up:{},Down:{}};FL={Up:{},Down:{}};LT={Up:null,Down:null};tape=[];arr=[];tapeDirty=true;
  ["Up","Down"].forEach(function(t){var v=V[t];v.have=false;v.bid={};v.ask={};v.dbid={};v.dask={};v.maxS=30;v.maxP=10;v.dsince={}})
}
clearAll();

function esc(s){return String(s).replace(/[&<>]/g,function(c){return{"&":"&amp;","<":"&lt;",">":"&gt;"}[c]})}
function el(id){return document.getElementById(id)}
function pad(n){return String(n).padStart(2,"0")}
function save(){try{localStorage.setItem("domSel",JSON.stringify({coin:EMB?sv0:coin,win:win,mode:mode,bscale:bscale,pal:pal,rowh:RH,prof:showProf,dmult:dmult,zone:zoneA,light:document.documentElement.classList.contains("light")}))}catch(e){}}
function btn(label,on,fn){var b=document.createElement("button");b.className="btn"+(on?" on":"");b.textContent=label;b.onclick=fn;return b}
function fmt(n,d){return Number(n).toFixed(d)}
function k(n){n=Number(n);return n>=1000?(n/1000).toFixed(1)+"K":n.toFixed(n<10?1:0)}
function hms(t){var d=new Date(t);return pad(d.getHours())+":"+pad(d.getMinutes())+":"+pad(d.getSeconds())}
function rrect(ctx,x,y,w,h,r){ctx.moveTo(x+r,y);ctx.arcTo(x+w,y,x+w,y+h,r);ctx.arcTo(x+w,y+h,x,y+h,r);ctx.arcTo(x,y+h,x,y,r);ctx.arcTo(x,y,x+w,y,r);ctx.closePath()}
function ageTxt(ms){var s=Math.max(0,Math.round(ms/1000));return s<60?s+"с":Math.floor(s/60)+":"+pad(s%60)}

function drawBtns(){
  var c=el("coins");c.innerHTML="";COINS.forEach(function(x){c.appendChild(btn(x,x===coin,function(){coin=x;PIN="";save();drawBtns();connect();connectCl();connectBn()}))});
  var w=el("wins");w.innerHTML="";[5,15].forEach(function(x){w.appendChild(btn(x+"м",x===win,function(){allW(function(w){w.setWin(x)})}))});
  updBtns();
}
function updBtns(){
  el("bAuto").className="btn"+(auto?" on":"");el("bAuto").textContent="⌖ автоцентр: "+(auto?"вкл":"выкл");
  el("bMode").textContent="скорость: "+(mode==="tape"?"лента":"время");
  el("bPal").textContent="палитра: "+(pal==="tiger"?"синий/красный":(pal==="cs"?"как на скрине":"зелёный/красный"));
  el("bProf").className="btn"+(showProf?" on":"");el("bProf").textContent="кластеры: "+(showProf?"вкл":"выкл");
  el("bDens").textContent="плотность ×"+dmult;
}
function booksH(){var cv=el("cUp"),bx=cv.parentNode,h3=bx.querySelector("h3"),ft=bx.querySelector(".foot");return Math.max(150,Math.floor(bx.clientHeight-(h3?h3.offsetHeight:28)-(ft?ft.offsetHeight:80)-2))}
el("bDual").textContent=EMB?"1 монета":"BTC+ETH";el("bDir").style.display=EMB?"":"none";
el("bDual").onclick=function(){top.location.href=(EMB?"/":"/dual")+"?t="+encodeURIComponent(tk)};
el("bDir").onclick=function(){var b=parent.document.body,d=b.style.flexDirection==="row"?"column":"row";b.style.flexDirection=d;try{localStorage.setItem("dualDir2",d)}catch(e){}};
el("bHelp").onclick=function(){el("help").classList.toggle("show")};
function allW(f){f(window);if(EMB)try{for(var i=0;i<parent.frames.length;i++)if(parent.frames[i]!==window)f(parent.frames[i])}catch(e){}}
function navWin(a){if(a==="live"){PIN="";connect()}else if(NAV&&NAV[a]){PIN=NAV[a];connect()}}
function setWin(x){win=x;PIN="";save();drawBtns();connect()}
el("bPrev").onclick=function(){allW(function(w){w.navWin("prev")})};
el("bNext").onclick=function(){allW(function(w){w.navWin("next")})};
el("bLive").onclick=function(){allW(function(w){w.navWin("live")})};
function recenter(){auto=true;["Up","Down"].forEach(function(t){var v=V[t];if(v.have)v.tgt=(v.bb+v.ba)/2});updBtns()}
el("theme").onclick=function(){document.documentElement.classList.toggle("light");applyPal();save();tapeDirty=true};
el("bAuto").onclick=function(){if(auto){auto=false;updBtns()}else recenter()};
el("bMode").onclick=function(){mode=mode==="tape"?"time":"tape";save();updBtns()};
el("bPal").onclick=function(){pal=pal==="tiger"?"green":(pal==="green"?"cs":"tiger");applyPal();save();updBtns();tapeDirty=true};
el("bProf").onclick=function(){showProf=!showProf;save();updBtns()};
el("bDens").onclick=function(){var i=DMULTS.indexOf(dmult);dmult=DMULTS[(i+1)%DMULTS.length];["Up","Down"].forEach(function(t){dens(V[t])});save();updBtns()};
el("bPlus").onclick=function(){bscale=Math.min(3,bscale*1.2);save()};
el("bMinus").onclick=function(){bscale=Math.max(0.4,bscale/1.2);save()};
el("bRp").onclick=function(){RH=Math.min(28,RH+2);save()};
el("bRm").onclick=function(){RH=Math.max(10,RH-2);save()};
el("bZp").onclick=function(){zoneA=Math.min(0.9,zoneA*1.25);save()};
el("bZm").onclick=function(){zoneA=Math.max(0.08,zoneA/1.25);save()};
["Up","Down"].forEach(function(t){
  var c=V[t].c;
  c.addEventListener("wheel",function(e){e.preventDefault();auto=false;var d=e.deltaY>0?-2:2;["Up","Down"].forEach(function(x){V[x].cen+=d;V[x].tgt=V[x].cen});updBtns()},{passive:false});
  c.addEventListener("dblclick",function(e){if(e.offsetX<V[t].vx0)recenter()});
  c.addEventListener("contextmenu",function(e){e.preventDefault()});
  c.addEventListener("mousedown",function(e){e.preventDefault();onClickBook(t,e)});
  c.addEventListener("mousemove",function(e){var vv=V[t];HOV=t;vv.hq=Math.max(1,Math.min(99,Math.round(vv.cen+(vv.Hc/2-e.offsetY)/RH)));vv.hx=e.offsetX});
  c.addEventListener("mouseleave",function(){if(HOV===t)HOV=null;V[t].hq=null});
});

// ───── бумажная торговля ─────
var PAPER={size:50,real:0,nid:1,log:[],keys:{}},HOV=null,tabJ=false,jDirty=true;
try{var pj=JSON.parse(localStorage.getItem("paperV1"+(EMB===2?"_2":""))||"null");if(pj&&pj.keys){PAPER=pj;PAPER.log=PAPER.log||[];PAPER.size=PAPER.size||50;PAPER.real=PAPER.real||0;PAPER.nid=PAPER.nid||1}}catch(e){}
function psave(){try{localStorage.setItem("paperV1"+(EMB===2?"_2":""),JSON.stringify(PAPER))}catch(e){}}
function ensureS(){
  var kk=coin+"|"+win,S=PAPER.keys[kk];
  if(!S)S=PAPER.keys[kk]={slug:"",tpsl:{Up:{tp:null,sl:null},Down:{tp:null,sl:null}},pos:{Up:{n:0,avg:0},Down:{n:0,avg:0}},rl:{Up:0,Down:0},orders:[],lastBin:null,mid:{Up:50,Down:50}};
  if(!S.pend)S.pend=[];if(!S.tpsl)S.tpsl={Up:{tp:null,sl:null},Down:{tp:null,sl:null}};if(!S.mid)S.mid={Up:50,Down:50};if(!S.rl)S.rl={Up:0,Down:0};if(!S.orders)S.orders=[];
  return S;
}
var SENT=[],EQ0=null,SK=null,LAG=0,lastRe=0;try{var q0=localStorage.getItem("eq0");if(q0!==null)EQ0=Number(q0)}catch(e){}
var SND=true,AC=null,quiet=false,cHeld=false,PIN="",NAV=null,PING_C=null,lastEv=-1;
try{SND=localStorage.getItem("snd")!=="0"}catch(e){}
function beep(kind){
  if(!SND)return;
  try{
    AC=AC||new (window.AudioContext||window.webkitAudioContext)();if(AC.state==="suspended")AC.resume();
    var t=AC.currentTime;
    var tone=function(f,d,off,v){var o=AC.createOscillator(),g=AC.createGain();o.type="sine";o.frequency.value=f;g.gain.setValueAtTime(0.0001,t+off);g.gain.exponentialRampToValueAtTime(v||0.25,t+off+0.01);g.gain.exponentialRampToValueAtTime(0.0001,t+off+d);o.connect(g);g.connect(AC.destination);o.start(t+off);o.stop(t+off+d+0.03)};
    if(kind==="in"){tone(660,0.09,0);tone(990,0.13,0.08)}
    else if(kind==="out"){tone(990,0.09,0);tone(560,0.15,0.08)}
    else if(kind==="tp"){tone(880,0.09,0);tone(1175,0.09,0.08);tone(1480,0.18,0.16)}
    else if(kind==="sl"){tone(330,0.18,0);tone(220,0.28,0.16)}
    else if(kind==="err"){tone(180,0.25,0)}
  }catch(e){}
}
function updSnd(){el("bSnd").textContent=SND?"🔊":"🔇"}
el("bSnd").onclick=function(){SND=!SND;try{localStorage.setItem("snd",SND?"1":"0")}catch(e){}updSnd();beep("in")};updSnd();
var vHeld=false,userOff=false,REAL=false,LIVE={pend:[],on:false,tpsl:{Up:{tp:null,sl:null},Down:{tp:null,sl:null}},armed:false,maxUsd:10,err:"",real:0,slug:"",pos:{Up:{n:0,avg:0},Down:{n:0,avg:0}},rl:{Up:0,Down:0},orders:[],lastBin:null,mid:{Up:50,Down:50}},rLast=0,armConf=0;
function PSP(){return PAPER.keys[coin+"|"+win]||null}
function PS(){return REAL?LIVE:PSP()}
function rpost(p,b,cb){
  fetch(p+"?t="+encodeURIComponent(tk),{method:"POST",headers:{"content-type":"application/json"},body:JSON.stringify(b)})
    .then(function(r){return r.json()}).then(cb).catch(function(){cb({ok:false,err:"нет связи с сервером"})});
}
function applyLive(j){
    LIVE.ordMs=j.ordMs;LIVE.mktMs=j.mktMs;LIVE.limMs=j.limMs;
    if(j.tpsl)LIVE.tpsl=j.tpsl;
    LIVE.pend=j.pend||[];
    LIVE.eq=j.eq;if(EQ0===null&&typeof j.eq==="number"){EQ0=j.eq;try{localStorage.setItem("eq0",EQ0)}catch(e){}}
    if(typeof j.evMax==="number"){
      if(lastEv<0)lastEv=j.evMax;
      else{(j.events||[]).forEach(function(e){if(e.id>lastEv&&EMB!==2){toast(e.msg);beep(e.kind)}});lastEv=Math.max(lastEv,j.evMax)}
    }
    LIVE.on=!!j.on;LIVE.armed=!!j.armed;var bl=el("bal");if(bl)bl.textContent=(j.bal===null||j.bal===undefined)?"":"$"+Number(j.bal).toFixed(2);LIVE.maxUsd=j.maxUsd;LIVE.err=j.err||"";LIVE.real=realSince();
    if(j.pos){["Up","Down"].forEach(function(t){if(j.pos[t]&&Math.abs(j.pos[t].n)<0.01)j.pos[t]={n:0,avg:0,rlp:0}});LIVE.pos=j.pos}if(j.rl)LIVE.rl=j.rl;
    LIVE.orders=(j.orders||[]).map(function(o){return{id:o.id,tok:o.tok,side:o.side,q:o.q,sz:o.sz,rem:o.rem,ahead:0}}).concat(SENT);
    if(REAL&&!LIVE.armed&&!userOff&&!(Date.now()-Number(localStorage.getItem("offAt"))<5000)){toast("⚠ РЕАЛ выключился сам: сервер перезапускался или не слышал страницу. Включи кнопкой РЕАЛ снова.");beep("err")}
    if(!LIVE.armed)userOff=false;REAL=LIVE.armed;updReal();
}
var liveES=null,liveId="",sseAt=0;
function liveQS(){return "?key="+encodeURIComponent(coin+"|"+win)+"&slug="+encodeURIComponent(M?M.slug:"")+"&since="+Math.max(0,lastEv)+"&t="+encodeURIComponent(tk)}
function liveConnect(){
  var id=coin+"|"+win+"|"+(M?M.slug:"");if(id===liveId)return;liveId=id;
  if(liveES)liveES.close();
  liveES=new EventSource("/api/livestream"+liveQS());
  liveES.onmessage=function(e){sseAt=Date.now();applyLive(JSON.parse(e.data))};
}
setInterval(liveConnect,50);
function pollLive(){
  var t0=performance.now();
  fetch("/api/live"+liveQS(),{cache:"no-store"}).then(function(r){return r.json()}).then(function(j){
    PING_C=Math.round(performance.now()-t0);if(Date.now()-sseAt>2000)applyLive(j);
  }).catch(function(){});
}
function updReal(){
  var b=el("bReal");b.className="btn realb"+(REAL?" on":"");
  b.textContent=!LIVE.on?"нет ключей":(REAL?"● РЕАЛ":"РЕАЛ выкл");b.title="макс $"+LIVE.maxUsd+" на ордер";
  document.body.classList.toggle("real",REAL);
}
el("bReal").onclick=function(){
  if(!LIVE.on){toast("Реал не подключён: "+(LIVE.err||"задай DOM_LIVE=on, DOM_TOKEN, PRIVATE_KEY, FUNDER_ADDRESS"));return}
  if(REAL){userOff=true;try{localStorage.setItem("offAt",Date.now())}catch(e){}rpost("/api/arm",{on:false},function(r){toast(r.ok?"Реал выключен":"⛔ "+r.err);pollLive()});return}
  if(Date.now()>armConf){armConf=Date.now()+4000;toast("Нажми ещё раз за 4 секунды — включится торговля НАСТОЯЩИМИ деньгами");return}
  rpost("/api/arm",{on:true},function(r){toast(r.ok?"РЕАЛ ВКЛЮЧЁН":"⛔ "+r.err);pollLive()});
};
function realOrder(tok,side,kind,n,q,topup,exit){
  var t0=performance.now(),o=null;
  if(kind==="lim"){o={id:"s"+t0,tok:tok,side:side,q:q,sz:n,rem:n,ahead:0};SENT.push(o);LIVE.orders.push(o)}else toast("отправляю…");
  rpost("/api/order",{exit:!!exit,topup:!!topup,key:coin+"|"+win,slug:M?M.slug:"",tok:tok,side:side,kind:kind,n:n,q:q},function(r){
    if(o){SENT.splice(SENT.indexOf(o),1);LIVE.orders=LIVE.orders.filter(function(x){return x!==o})}
    var all=" · всего "+Math.round(performance.now()-t0)+" мс";if(r.ok)r.msg+=all;else r.err+=all;
    if(r.ok){if(r.fill)FL[tok][Math.round(r.fill.px)]={t:Date.now(),side:side,sz:r.fill.n};toast(r.msg);if(kind==="mkt")beep(side==="BUY"?"in":"out")}else{toast("⛔ "+r.err);beep("err")}
    pollLive();
  });
}
setInterval(pollLive,5000);pollLive(); // пинг и страховка
function money(x){return (x>=0?"+":"-")+"$"+Math.abs(x).toFixed(2)}
var toastT=null,OLOG=[];try{OLOG=JSON.parse(localStorage.getItem("olog2"+(EMB===2?"_2":""))||"[]")}catch(e){}
el("bLog").onclick=function(){
  var other=[];try{other=JSON.parse(localStorage.getItem("olog2"+(EMB===2?"":"_2"))||"[]")}catch(e){}var txt=OLOG.concat(other).sort().join("\n");
  if(!txt){toast("Логов пока нет: сделай реальную заявку");return}
  var fallback=function(){var a=document.createElement("textarea");a.value=txt;a.style.cssText="position:fixed;inset:10%;z-index:20;width:80%;height:80%";document.body.appendChild(a);a.select();a.onblur=function(){a.remove()}};
  if(navigator.clipboard)navigator.clipboard.writeText(txt).then(function(){toast("Скопировано строк: "+OLOG.length)}).catch(fallback);else fallback();
};
function toast(msg){
  if(String(msg).indexOf("⏱")>=0){OLOG.push(new Date().toISOString().slice(5,23)+" "+msg+" | пинг "+PING_C+" | задержка данных "+Math.round(LAG)+" | сервер→биржа "+(FEED?FEED.ping:"?"));if(OLOG.length>400)OLOG.shift();try{localStorage.setItem("olog2"+(EMB===2?"_2":""),JSON.stringify(OLOG))}catch(e){}}
  var t=el("toast");t.textContent=msg;t.className="toast show";if(toastT)clearTimeout(toastT);toastT=setTimeout(function(){t.className="toast"},String(msg).indexOf("⏱")>=0?12000:2400)}

// сделка: обновляем позицию (средняя цена, реализованный результат)
function applyFill(S,tok,side,p,n,kind){
  var ps=S.pos[tok],sign=side==="BUY"?1:-1,real=0;
  if(ps.n===0)ps.left0=M?(M.closeMs-Date.now())/1000:undefined;
  if(ps.n===0||(ps.n>0)===(sign>0)){var tot=Math.abs(ps.n)+n;ps.avg=(ps.avg*Math.abs(ps.n)+p*n)/tot;ps.n+=sign*n}
  else{
    var cl=Math.min(n,Math.abs(ps.n));
    real=cl*(ps.n>0?(p-ps.avg):(ps.avg-p))/100;
    ps.rlp=(ps.rlp||0)+real;
    ps.n+=sign*cl;var rest=n-cl;
    if(Math.abs(ps.n)<1e-9){ps.n=0;ps.avg=0}
    if(rest>1e-9){ps.n=sign*rest;ps.avg=p;ps.rlp=0}
  }
  if(Math.abs(ps.n)<0.01){ps.n=0;ps.avg=0;ps.rlp=0}
  S.rl[tok]+=real;PAPER.real+=real;
  PAPER.log.unshift({l:ps.left0,co:coin,t:Date.now(),tok:tok,side:side,px:p,sz:n,real:real,kind:kind});
  if(PAPER.log.length>5000)PAPER.log.length=5000;
  jDirty=true;psave();
  if(!quiet&&kind!=="расчёт")beep(side==="BUY"?"in":"out");
}
// рыночный ордер: «едим» стакан по уровням, цена — средняя с проскальзыванием
function mktOrder(tok,side,n){
  if(REAL){realOrder(tok,side,"mkt",n,0);return n}
  var S=PS(),v=V[tok];if(!S||!v.have||!M)return 0;
  var rem=n,got=0,cost=0,q,s,f;
  if(side==="BUY"){for(q=v.ba;q<=99&&rem>0;q++){s=v.ask[q]||0;if(s<=0)continue;f=Math.min(rem,s);got+=f;cost+=f*q;rem-=f}}
  else{for(q=v.bb;q>=1&&rem>0;q--){s=v.bid[q]||0;if(s<=0)continue;f=Math.min(rem,s);got+=f;cost+=f*q;rem-=f}}
  if(got<=0){toast("Нет ликвидности");return 0}
  var avg=cost/got;
  applyFill(S,tok,side,avg,got,"рынок");
  FL[tok][Math.round(avg)]={t:Date.now(),side:side,sz:got};
  toast((side==="BUY"?"Куплено ":"Продано ")+tok+" "+Math.round(got)+" @ "+avg.toFixed(1)+"¢"+(rem>0?" (не хватило ликвидности: "+Math.round(rem)+")":""));
  return got;
}
// покупка по рынку на сумму в долларах
var usdBusy={};
function buyUsd(tok,usd){
  var v=V[tok];if(!v.have||!M||!PS())return;
  if(!REAL){mktOrder(tok,"BUY",usd*100/v.ba);return}
  if(usdBusy[tok])return;usdBusy[tok]=true;toast("отправляю $"+usd+"…");
  rpost("/api/order",{key:coin+"|"+win,slug:M.slug,tok:tok,side:"BUY",kind:"mkt",n:1,usd:usd},function(r){
    usdBusy[tok]=false;
    if(r.ok){if(r.fill)FL[tok][Math.round(r.fill.px)]={t:Date.now(),side:"BUY",sz:r.fill.n};toast(r.msg);beep("in")}else{toast("⛔ "+r.err);beep("err")}
    pollLive();
  });
}
// лимитка: встаёт в очередь за теми, кто уже стоит на уровне
function placeLimit(tok,side,q,n){
  if(REAL){realOrder(tok,side,"lim",n,q);return}
  var S=PS(),v=V[tok];if(!S||!v.have||!M)return;
  var lvl=side==="BUY"?(v.bid[q]||0):(v.ask[q]||0);
  var ahead=(side==="BUY"?q<=v.bb:q>=v.ba)?lvl:0,ex=null,i;
  for(i=0;i<S.orders.length;i++){var o=S.orders[i];if(o.tok===tok&&o.side===side&&o.q===q){ex=o;break}}
  if(ex){ex.rem+=n;ex.sz+=n}else S.orders.push({id:PAPER.nid++,tok:tok,side:side,q:q,sz:n,rem:n,ahead:ahead});
  psave();
  toast("Лимитка "+(side==="BUY"?"на покупку ":"на продажу ")+tok+" "+n+" @ "+q+"¢"+(ahead>0?" · перед тобой "+k(ahead):""));
}
/** ТВХ: цена безубытка с учётом уже зафиксированной прибыли по этой позиции (частично закрыл в плюс — ТВХ ниже цены входа) */
function beOf(pp){var r=pp.rlp||0;if(!pp.n)return pp.avg;return pp.n>0?pp.avg-r*100/pp.n:pp.avg+r*100/Math.abs(pp.n)}
function setTpSl(tok,q){
  var S=PS(),p=S&&S.pos[tok];
  if(!p||p.n<=0){toast("Тейк/стоп ставится на открытую покупку — сначала купи");return}
  var cur=REAL?LIVE.tpsl[tok]:S.tpsl[tok],bid=V[tok].bb;
  var kind=cur&&cur.tp===q?"tp":(cur&&cur.sl===q?"sl":(q>bid?"tp":(q<bid?"sl":null)));
  if(!kind){toast("Это текущий bid: выше — тейк, ниже — стоп");return}
  var tt=cur,nq=(tt&&tt[kind]===q)?null:q;
  var nm=kind==="tp"?"Тейк-профит":"Стоп-лосс";
  if(REAL){rpost("/api/tpsl",{key:coin+"|"+win,slug:M?M.slug:"",tok:tok,kind:kind,q:nq},function(r){toast(r.ok?(nq===null?nm+" снят":nm+" "+q+"¢"):"⛔ "+r.err);pollLive()});return}
  tt[kind]=nq;psave();toast(nq===null?nm+" снят":nm+" "+q+"¢ на "+tok);
}
/** Клавиша S: стоп в безубыток (или на цент ниже, если цена стоит ровно на нём). Повторное нажатие стоп не снимает. */
function stopBE(toks){
  var S=PS(),any=false;if(!S||!M)return;
  toks.forEach(function(t){
    var p=S.pos[t],v=V[t];if(!p||p.n<=0||!v.have)return;any=true;
    var be=Math.floor(beOf(p)+1e-6);
    if(v.bb<be){toast(t+": цена "+v.bb+"¢ уже ниже безубытка "+be+"¢, стоп туда не поставить");beep("err");return}
    var q=Math.max(1,Math.min(99,be,v.bb-1)),cur=REAL?LIVE.tpsl[t]:S.tpsl[t];
    if(q>=v.bb){toast(t+": ставить стоп некуда, цена "+v.bb+"¢");return}
    if(cur&&cur.sl===q){toast("Стоп "+t+" уже стоит на "+q+"¢");return}
    setTpSl(t,q);
  });
  if(!any)toast("Нет открытой позиции");
}
/** Отложка: V+ЛКМ по цене. Когда ask дойдёт до этой цены (упал до неё или вырос до неё) — мгновенная покупка по рынку. */
function setPend(tok,q){
  var v=V[tok],n=PAPER.size,nm="Отложка";
  if(REAL){rpost("/api/pend",{key:coin+"|"+win,slug:M?M.slug:"",tok:tok,q:q,n:n},function(r){toast(r.ok?(r.removed?nm+" снята":nm+": купить "+tok+" ×"+n+" по рынку, когда ask дойдёт до "+q+"¢"):"⛔ "+r.err);pollLive()});return}
  var S=PSP();if(!S)return;if(!S.pend)S.pend=[];
  for(var i=0;i<S.pend.length;i++)if(S.pend[i].tok===tok&&S.pend[i].q===q){S.pend.splice(i,1);psave();toast(nm+" снята");return}
  S.pend.push({tok:tok,q:q,n:n,dir:(v.have&&q>v.ba)?"up":"down"});psave();
  toast(nm+": купить "+tok+" ×"+n+" по рынку, когда ask дойдёт до "+q+"¢");
}
function paperPend(){
  if(REAL)return;var S=PSP();if(!S||!S.pend||!S.pend.length)return;
  for(var i=S.pend.length-1;i>=0;i--){
    var o=S.pend[i],v=V[o.tok];if(!v.have)continue;
    if(o.dir==="down"?v.ba<=o.q:v.ba>=o.q){S.pend.splice(i,1);mktOrder(o.tok,"BUY",o.n);toast("ОТЛОЖКА сработала: куплено "+o.tok+" ×"+o.n)}
  }
}
function paperTpSl(){
  if(REAL)return;var S=PSP();if(!S||!S.tpsl)return;
  ["Up","Down"].forEach(function(t){
    var x=S.tpsl[t],p=S.pos[t],v=V[t];if(!x)return;
    if(p.n<=0){x.tp=x.sl=null;return}
    if(!v.have)return;
    var hit=(x.tp&&v.bb>=x.tp)?"tp":((x.sl&&v.bb<=x.sl)?"sl":null);
    if(hit){x.tp=x.sl=null;quiet=true;mktOrder(t,"SELL",p.n);quiet=false;beep(hit);toast((hit==="tp"?"ТЕЙК-ПРОФИТ":"СТОП-ЛОСС")+" сработал: "+t)}
  });
}
function hasOrder(S,tok,q){for(var i=0;i<S.orders.length;i++)if(S.orders[i].tok===tok&&S.orders[i].q===q)return true;return false}
function cancelAt(tok,q){if(REAL){rpost("/api/cancel",{key:coin+"|"+win,slug:M?M.slug:"",tok:tok,q:q},function(r){toast(r.ok?"Снято лимиток: "+r.count:"⛔ "+r.err);pollLive()});return}var S=PS(),b=S.orders.length;S.orders=S.orders.filter(function(o){return !(o.tok===tok&&o.q===q)});if(S.orders.length<b){psave();toast("Лимитка снята")}}
function cancelTok(toks){if(REAL){toks.forEach(function(t){rpost("/api/cancel",{key:coin+"|"+win,slug:M?M.slug:"",tok:t},function(r){toast(r.ok?(r.count?"Снято лимиток: "+r.count:"Лимиток нет"):"⛔ "+r.err);pollLive()})});return}var S=PS();if(!S)return;var b=S.orders.length+(S.pend?S.pend.length:0);S.orders=S.orders.filter(function(o){return toks.indexOf(o.tok)<0});if(S.pend)S.pend=S.pend.filter(function(o){return toks.indexOf(o.tok)<0});var b2=S.orders.length+(S.pend?S.pend.length:0);psave();toast(b-b2>0?"Снято лимиток/отложек: "+(b-b2):"Лимиток нет")}
function exitPos(toks,topup){
  if(REAL){toks.forEach(function(t){var p=LIVE.pos[t];var go=function(){if(p&&p.n>=0.01)realOrder(t,"SELL","mkt",p.n,0,!!topup,true);else cancelTok([t])};
    go()});return}
  var S=PS();if(!S)return;var any=false;
  toks.forEach(function(t){
    S.orders=S.orders.filter(function(o){return o.tok!==t});
    var p=S.pos[t];
    if(p.n!==0){any=true;mktOrder(t,p.n>0?"SELL":"BUY",Math.abs(p.n))}
  });
  psave();if(!any)toast("Позиции нет");
}
// лимитки исполняются по реальной ленте: сделка прошла через цену — исполнились; на нашей цене — сначала съедают очередь перед нами
function paperOnTrade(tok,side,q,sz){
  if(REAL)return;
  var S=PS();if(!S||!S.orders.length)return;
  for(var i=0;i<S.orders.length;i++){
    var o=S.orders[i];if(o.tok!==tok)continue;
    var hit=0;
    if(o.side==="BUY"&&side==="SELL"){if(q<o.q)hit=2;else if(q===o.q)hit=1}
    else if(o.side==="SELL"&&side==="BUY"){if(q>o.q)hit=2;else if(q===o.q)hit=1}
    if(!hit)continue;
    var fill;
    if(hit===2){fill=o.rem;o.ahead=0}
    else{var x=sz;if(o.ahead>0){var d=Math.min(o.ahead,x);o.ahead-=d;x-=d}fill=Math.min(o.rem,x)}
    if(fill>0){
      o.rem-=fill;applyFill(S,tok,o.side,o.q,fill,"лимит");
      FL[tok][o.q]={t:Date.now(),side:o.side,sz:fill};
      toast("Исполнено: "+(o.side==="BUY"?"куплено ":"продано ")+tok+" "+Math.round(fill)+" @ "+o.q+"¢");
    }
  }
  S.orders=S.orders.filter(function(o){return o.rem>0.0001});
  psave();
}
// окно закрылось: позиции рассчитываются по итогу (Binance: цена в конце окна против цены на открытии)
function paperSettle(S){
  var upWins=null;
  if(S.lastBin&&S.lastBin.px&&S.lastBin.open)upWins=S.lastBin.px>=S.lastBin.open;
  var did=false;
  ["Up","Down"].forEach(function(t){
    var p=S.pos[t];
    if(p.n!==0){did=true;var px=upWins===null?S.mid[t]:((t==="Up")===upWins?100:0);applyFill(S,t,p.n>0?"SELL":"BUY",px,Math.abs(p.n),"расчёт")}
  });
  S.orders=[];S.rl={Up:0,Down:0};S.tpsl={Up:{tp:null,sl:null},Down:{tp:null,sl:null}};S.pend=[];psave();
  if(did)toast("Окно закрылось — позиции рассчитаны по итогу");
}
function chaseOn(){try{return localStorage.getItem("chase1")==="1"}catch(e){return false}}
var AUTO={on:false,tp:10,sl:10},AUTOF={};
try{var az0=JSON.parse(localStorage.getItem("autotpsl1")||"null");if(az0)AUTO={on:!!az0.on,tp:Number(az0.tp)||0,sl:Number(az0.sl)||0}}catch(e){}
function autoSave(){try{localStorage.setItem("autotpsl1",JSON.stringify(AUTO))}catch(e){}}
function autoKey(t){return (REAL?"r":"p")+coin+"|"+win+"|"+(M?M.slug:"")+"|"+t}
function autoMark(){
  var S=PS();if(!S||!M)return;
  ["Up","Down"].forEach(function(t){var p=S.pos[t];if(p&&p.n>0)AUTOF[autoKey(t)]={ok:1}})
}
function autoTpSl(){
  if(!AUTO.on||!M)return;
  var S=PS();if(!S)return;
  ["Up","Down"].forEach(function(t){
    var p=S.pos[t],v=V[t],fk=autoKey(t),f=AUTOF[fk];
    if(!p||p.n<=0){delete AUTOF[fk];return}
    if(!v.have||(f&&(f.ok||f.next>Date.now()||f.tries>=5)))return;
    var cur=REAL?LIVE.tpsl[t]:S.tpsl[t];
    if(cur&&(cur.tp||cur.sl)){AUTOF[fk]={ok:1};return}
    var tp=AUTO.tp>0?Math.min(99,Math.round(p.avg+AUTO.tp)):null;
    var sl=AUTO.sl>0?Math.max(1,Math.round(p.avg-AUTO.sl)):null;
    if(tp!==null&&tp<=v.bb)tp=null;
    if(sl!==null&&sl>=v.bb)sl=v.bb-1;
    if(sl!==null&&sl<1)sl=null;
    if(tp===null&&sl===null){AUTOF[fk]={ok:1};return}
    var msg=(tp!==null?"ТП "+tp+"¢":"")+(tp!==null&&sl!==null?" · ":"")+(sl!==null?"СТОП "+sl+"¢":"");
    if(!REAL){
      S.tpsl[t].tp=tp;S.tpsl[t].sl=sl;psave();AUTOF[fk]={ok:1};toast("Авто "+t+": "+msg);return;
    }
    var ft=(f&&f.tries)||0;AUTOF[fk]={ok:0,tries:ft+1,next:Date.now()+1500};
    var key=coin+"|"+win,slug=M.slug,bad="";
    var send=function(kind,q,done){
      if(q===null){done();return}
      rpost("/api/tpsl",{key:key,slug:slug,tok:t,kind:kind,q:q},function(r){if(!r.ok)bad=r.err;done()});
    };
    send("tp",tp,function(){send("sl",sl,function(){
      if(bad){toast("⛔ Авто ТП/СТОП: "+bad);beep("err")}
      else{AUTOF[fk]={ok:1};toast("Авто "+t+": "+msg)}
      pollLive();
    })});
  });
}
function chaseCap(){return 0} // без потолка: догоняем, пока не нальют
function chaseBuy(tok,n){
  if(REAL){rpost("/api/order",{key:coin+"|"+win,slug:M?M.slug:"",tok:tok,side:"BUY",kind:"chase",n:n,cap:chaseCap()},function(r){toast(r.ok?r.msg:"⛔ "+r.err);if(!r.ok)beep("err");pollLive()});return}
  var S=PS(),v=V[tok];if(!S||!v.have)return;
  var q=Math.max(1,Math.min(v.bb+1,v.ba-1)),add=chaseCap();
  S.orders.push({id:PAPER.nid++,tok:tok,side:"BUY",q:q,sz:n,rem:n,ahead:0,chase:1,cap:add?v.ba+add:99});psave();
  toast("Набираю "+tok+" "+n+" шт в спред (бумага)");
}
function paperChase(){
  if(REAL)return;var S=PSP();if(!S)return;
  S.orders.forEach(function(o){var v=V[o.tok];if(!o.chase||!v.have||v.bb<=o.q)return;var t=Math.max(1,Math.min(v.bb+1,v.ba-1));if(t>o.q&&t<=o.cap){o.q=t;o.ahead=0}});
}
function onClickBook(tok,e){
  var v=V[tok],S=PS();if(!v.have||!S||!M)return;
  var x=e.offsetX,y=e.offsetY;if(x<v.vx0)return;
  var q=Math.max(1,Math.min(99,Math.round(v.cen+(v.Hc/2-y)/RH))),n=PAPER.size;
  if(Date.now()<rLast)return;rLast=Date.now()+(REAL?80:0);
  if(cHeld&&e.button===0){setTpSl(tok,q);return}
  if(vHeld&&e.button===0){setPend(tok,q);return}
  if(e.button===1){cancelAt(tok,q);return}
  if(x>=v.ox&&hasOrder(S,tok,q)){cancelAt(tok,q);return}
  if(e.button===0){if(q>=v.ba){if(USD1)buyUsd(tok,1);else if(chaseOn())chaseBuy(tok,n);else mktOrder(tok,"BUY",n)}else placeLimit(tok,"BUY",q,n)}
  else if(e.button===2){if(q<=v.bb)mktOrder(tok,"SELL",n);else placeLimit(tok,"SELL",q,n)}
}
// подвал под стаканом: объём, поза, результат
var PRE=[5,10,25,50,100];try{var pz=JSON.parse(localStorage.getItem("presets1")||"null");if(pz&&pz.length===5)PRE=pz.map(function(x){return Math.max(1,Math.round(Number(x))||1)})}catch(e){}
var USD1=false;try{USD1=localStorage.getItem("usd1")==="1"}catch(e){}
function setUsd(on){USD1=on;try{localStorage.setItem("usd1",on?"1":"0")}catch(e){}syncSize()}
function setSize(n){n=Math.round(Number(n)||0);if(n<1)return;PAPER.size=n;USD1=false;try{localStorage.setItem("usd1","0")}catch(e){}syncSize();psave()}
function syncSize(){["Up","Down"].forEach(function(t){var inp=el("sz"+t);if(document.activeElement!==inp)inp.value=PAPER.size;var cs=el("ch"+t).querySelectorAll(".chp");for(var i=0;i<cs.length;i++)cs[i].className="chp"+((cs[i].getAttribute("data-usd")?USD1:(!USD1&&Number(cs[i].getAttribute("data-n"))===PAPER.size))?" on":"")})}
function buildFoot(){
  ["Up","Down"].forEach(function(t){
    var h='<span class="mut">Объём</span><span class="chp" data-usd="1" title="клавиша 0 · клик по аскам покупает на $1">0·$1</span>';
    PRE.forEach(function(n,i){h+='<span class="chp" data-n="'+n+'" data-i="'+i+'" title="клавиша '+(i+1)+' · двойной клик — изменить">'+(i+1)+'·'+n+'</span>'});
    h+='<input type="number" min="1" step="1" id="sz'+t+'"><span class="mut">шт</span>';
    el("ch"+t).innerHTML=h;
    if(!el("ch"+t)._b){el("ch"+t)._b=1;
      el("ch"+t).addEventListener("click",function(e){if(e.target.getAttribute&&e.target.getAttribute("data-usd")){setUsd(true);return}var n=e.target.getAttribute&&e.target.getAttribute("data-n");if(n)setSize(n)});
      el("ch"+t).addEventListener("dblclick",function(e){var i=e.target.getAttribute&&e.target.getAttribute("data-i");if(i===null||i===undefined)return;var v=prompt("Объём для клавиши "+(Number(i)+1)+" (шт):",PRE[i]),n=Math.round(Number(v));if(n>=1){PRE[i]=n;try{localStorage.setItem("presets1",JSON.stringify(PRE))}catch(er){}buildFoot()}});
    }
    el("sz"+t).addEventListener("input",function(){setSize(this.value)});
    el("exit"+t).onclick=function(){exitPos([t])};
    el("cancel"+t).onclick=function(){cancelTok([t])};
  });
  syncSize();
}
function footUI(){
  var S=PS();if(!S)return;
  ["Up","Down"].forEach(function(t){
    var p=S.pos[t],v=V[t],rl=S.rl[t],h="",no=0,i;
    for(i=0;i<S.orders.length;i++)if(S.orders[i].tok===t)no++;
    if(p.n===0)h='Поза: <span class="mut">нет</span> · реал <b class="'+(rl>=0?'pos':'neg')+'">'+money(rl)+'</b>';
    else{
      var mk=v.have?(p.n>0?v.bb:v.ba):p.avg,un=p.n*(mk-p.avg)/100,tt=un+rl;
      h='Поза: <b class="'+(p.n>0?'buy':'sell')+'">'+(p.n>0?'+':'')+Math.round(p.n)+' шт</b> @ '+p.avg.toFixed(1)+'¢'+(p.rlp?' · ТВХ <b>'+beOf(p).toFixed(1)+'¢</b> (зафикс. '+money(p.rlp)+')':'')+' · нереал <b class="'+(un>=0?'pos':'neg')+'">'+money(un)+'</b> · реал '+money(rl)+' · итого <b class="'+(tt>=0?'pos':'neg')+'">'+money(tt)+'</b>';
    }
    if(no)h+=' · лимиток '+no;
    el("pos"+t).innerHTML=h;
    var hh="ЛКМ/ПКМ по стакану — торговля";
    if(HOV===t&&v.hq!=null&&v.have)hh=v.hq+"¢ ×"+PAPER.size+": "+(v.hq>=v.ba?"ЛКМ купить по рынку · ПКМ лимит продажа":(v.hq<=v.bb?"ЛКМ лимит покупка · ПКМ продать по рынку":"ЛКМ лимит покупка · ПКМ лимит продажа"))+" · СКМ снять · C+ЛКМ тейк/стоп · V+ЛКМ отложка";
    el("hint"+t).textContent=hh;
  });
  if(tabJ&&jDirty){
    jDirty=false;var jh="",L=PAPER.log,i2,r;
    for(i2=0;i2<Math.min(L.length,150);i2++){r=L[i2];
      jh+='<div class="tr"><span class="t">'+hms(r.t)+'</span><span class="chip '+r.tok+'">'+r.tok+'</span><span class="'+(r.side==="BUY"?"buy":"sell")+'">'+(r.side==="BUY"?"КУП":"ПРОД")+'</span><span class="px">'+r.px.toFixed(1)+'¢</span><span class="sz">'+k(r.sz)+'</span><span class="usd '+(r.real>0?'pos':(r.real<0?'neg':'mut'))+'">'+(r.real?money(r.real):r.kind)+'</span></div>';}
    el("tape").innerHTML=jh||'<div class="note">Сделок пока нет. ЛКМ/ПКМ по стакану.</div>';
    el("tapesum").textContent="итого реал "+money(PAPER.real)+" · сделок "+L.length;
  }
}
document.addEventListener("keydown",function(e){
  var tg=e.target&&e.target.tagName;if(tg==="TEXTAREA")return;if(tg==="INPUT"&&e.code==="Enter"){e.target.blur();return}
  var kk=(e.key||"").toLowerCase();
  if(tg!=="INPUT"&&!e.ctrlKey&&!e.altKey&&!e.metaKey){var dg=/^(?:Digit|Numpad)([1-5])$/.exec(e.code||"");if(dg){setSize(PRE[Number(dg[1])-1]);toast("Объём: "+PAPER.size+" шт");return}}
  if(tg!=="INPUT"&&!e.ctrlKey&&!e.altKey&&!e.metaKey&&(e.code==="Digit0"||e.code==="Numpad0")){setUsd(true);toast("Объём: $1 по рынку");return}
  if(e.code==="Space"){e.preventDefault();cancelTok(HOV?[HOV]:["Up","Down"]);return}
  if(kk==="д"||kk==="d"||e.code==="KeyD"){e.preventDefault();exitPos(HOV?[HOV]:["Up","Down"],e.shiftKey);return}
  if(e.code==="KeyS"&&tg!=="INPUT"&&!e.ctrlKey&&!e.altKey&&!e.metaKey){e.preventDefault();if(!e.repeat)stopBE(HOV?[HOV]:["Up","Down"]);return}
  if(e.code==="ShiftLeft"){if(!e.repeat)allW(function(w){w.recenter()});return}
  if(e.code==="KeyC"){cHeld=true;return}
  if(e.code==="KeyV"){vHeld=true;return}
});
document.addEventListener("keyup",function(e){if(e.code==="Space")e.preventDefault();if(e.code==="KeyC")cHeld=false;if(e.code==="KeyV")vHeld=false});
window.addEventListener("blur",function(){cHeld=false;vHeld=false});
document.addEventListener("click",function(e){if(e.target&&e.target.tagName==="BUTTON")e.target.blur()});
setInterval(psave,5000);

// ───── данные ─────
function toMap(a){var o={};for(var i=0;i<a.length;i++)o[a[i][0]]=[a[i][1],a[i][2]];return o}
// плотность = уровень сильно крупнее обычного (в dmult раз больше медианы по стакану)
function dens(v){
  var a=[],q,s,now=Date.now();
  for(q=1;q<=99;q++){s=v.bid[q]||0;if(s>0)a.push(s);s=v.ask[q]||0;if(s>0)a.push(s)}
  a.sort(function(x,y){return x-y});
  v.med=a.length?a[a.length>>1]:1;v.t1=Math.max(60,v.med*dmult);v.t2=v.t1*2.2;
  for(q=1;q<=99;q++){s=Math.max(v.bid[q]||0,v.ask[q]||0);if(s>=v.t1){if(!v.dsince[q])v.dsince[q]=now}else if(s<v.t1*0.6)delete v.dsince[q]}
}
function tierOf(v,s){return s>=v.t2?2:(s>=v.t1?1:0)}
function setBook(tok,b){
  var v=V[tok],i;v.bid={};v.ask={};
  var bb=b.b.length?b.b[0][0]:null,ba=b.a.length?b.a[0][0]:null;
  for(i=0;i<b.b.length;i++)v.bid[b.b[i][0]]=b.b[i][1];
  for(i=0;i<b.a.length;i++)v.ask[b.a[i][0]]=b.a[i][1];
  dens(v);
  if(bb===null&&ba===null)return;
  if(bb===null)bb=ba-1;if(ba===null)ba=bb+1;
  v.bb=bb;v.ba=ba;var mid=(bb+ba)/2;
  var S0=PS();
  if(S0){S0.mid[tok]=mid;for(i=0;i<S0.orders.length;i++){var o0=S0.orders[i];if(o0.tok===tok){var l0=o0.side==="BUY"?(v.bid[o0.q]||0):(v.ask[o0.q]||0);if(o0.ahead>l0)o0.ahead=l0}}}
  if(!v.have){
    v.have=true;v.cen=v.tgt=mid;
    for(i=0;i<b.b.length;i++)v.dbid[b.b[i][0]]=b.b[i][1];
    for(i=0;i<b.a.length;i++)v.dask[b.a[i][0]]=b.a[i][1];
  }else if(auto&&Math.abs(mid-v.tgt)>=0.9)v.tgt=mid; // гистерезис: мелкая дрожь спреда не двигает лестницу
}
function addTrades(list,hist){
  var nowS=Date.now()+skew,i,j;
  for(i=0;i<list.length;i++){
    var a=list[i],tok=a[2]?"Down":"Up",side=a[3]?"BUY":"SELL",q=Math.round(a[4]*100),sz=a[5];
    // лента: подряд идущие сделки одной цены и стороны склеиваем в одну строку
    var tm=null;
    for(j=0;j<Math.min(6,tape.length);j++){var tt=tape[j];if(tt.tok===tok&&tt.side===side&&tt.px===a[4]&&Math.abs(a[1]-tt.t)<400){tm=tt;break}}
    if(tm){tm.sz+=sz;tm.n++;tm.t=Math.max(tm.t,a[1])}else tape.unshift({t:a[1],tok:tok,side:side,px:a[4],sz:sz,n:1});
    if(hist)continue;
    paperOnTrade(tok,side,q,sz);
    arr.push(a[1]);
    var f=FL[tok][q];
    if(f&&f.side===side&&Date.now()-f.t<450){f.sz+=sz;f.t=Date.now()}else FL[tok][q]={t:Date.now(),side:side,sz:sz};
    LT[tok]={q:q,side:side,t:Date.now()};
    var L=B[tok],b=null;
    for(j=L.length-1;j>=0&&j>=L.length-14;j--){var x=L[j];if(x.q===q&&x.side===side&&a[1]-x.tL<400){b=x;break}}
    if(b){b.sz+=sz;b.n++;b.tL=a[1];b.u=Date.now()}
    else{var age=Math.min(800,Math.max(0,nowS-a[1]));L.push({q:q,side:side,sz:sz,n:1,tL:a[1],p0:P-age/1000*spd,r:2,u:Date.now()});if(L.length>600)L.shift()}
  }
  if(tape.length>220)tape.length=220;
  tapeDirty=true;
}
var RAW={};
// ───── прямой стакан: браузер берёт картинку у Polymarket сам, как сайт. Только для экрана; ордера, стопы и отложки идут через сервер, как раньше ─────
var DB={ws:null,key:"",ids:null,bk:{},cur:{},at:0,prev:0,prevTs:0,opened:0,tried:0,ping:null,timer:null,active:false,resync:0,on:true};
try{DB.on=localStorage.getItem("direct1")==="1"}catch(e){}
function directStop(){
  if(DB.ws){DB.ws.onopen=DB.ws.onmessage=DB.ws.onclose=DB.ws.onerror=null;try{DB.ws.close()}catch(e){}}
  clearInterval(DB.ping);clearTimeout(DB.timer);DB.ws=null;DB.timer=null;DB.key="";DB.bk={};DB.cur={};DB.at=0;DB.prev=0;DB.prevTs=0;
}
function directFresh(){
  return !!(DB.on&&DB.ws&&DB.ws.readyState===1&&DB.ids&&DB.bk[DB.ids[0]]&&DB.bk[DB.ids[1]]&&Date.now()-DB.at<3000);
}
function directNeed(ids){
  if(MOCKC||!DB.on||!ids)return;
  var key=ids.join(","),dead=!DB.ws||DB.ws.readyState>1||(Date.now()-Math.max(DB.at,DB.opened)>10000);
  if(key===DB.key&&!dead)return;
  if(key===DB.key&&Date.now()-DB.tried<3000)return;
  directStop();DB.ids=ids;DB.key=key;DB.tried=DB.opened=Date.now();
  var w;try{w=new WebSocket("wss://ws-subscriptions-clob.polymarket.com/ws/market")}catch(e){return}
  DB.ws=w;
  w.onopen=function(){w.send(JSON.stringify({type:"market",assets_ids:ids}));DB.ping=setInterval(function(){try{w.send("PING")}catch(e){}},10000)};
  w.onmessage=function(e){if(e.data!=="PONG")try{directMsg(JSON.parse(e.data))}catch(x){}};
}
function directMsg(j){
  var arr=Array.isArray(j)?j:[j],i,n,ev,id,touched=false,ts=0;
  for(i=0;i<arr.length;i++){
    ev=arr[i];
    if(ev.event_type==="book"&&DB.ids.indexOf(ev.asset_id)>=0){
      id=ev.asset_id;
      var nb={b:{},a:{}};
      (ev.bids||[]).forEach(function(o){if(+o.size>0)nb.b[Math.round(o.price*1000)]=+o.size});
      (ev.asks||[]).forEach(function(o){if(+o.size>0)nb.a[Math.round(o.price*1000)]=+o.size});
      DB.bk[id]=nb;
      if(id===DB.ids[0]){touched=true;ts=+ev.timestamp}else DB.at=Date.now();
    }else if(ev.event_type==="price_change"){
      var list=ev.price_changes||[];
      for(n=0;n<list.length;n++){
        var c=list[n];id=c.asset_id;var bk=DB.bk[id];if(!bk)continue;
        var side=String(c.side).toUpperCase()==="BUY"?bk.b:bk.a,px=Math.round(c.price*1000);
        if(+c.size>0)side[px]=+c.size;else delete side[px];
        if(id===DB.ids[0]){touched=true;ts=+ev.timestamp}else DB.at=Date.now();
      }
    }
  }
  if(!touched)return;
  // бид не может быть выше аска: если так вышло, берём стакан заново
  var x=DB.bk[DB.ids[0]],bids=Object.keys(x.b).map(Number),asks=Object.keys(x.a).map(Number);
  if(bids.length&&asks.length&&Math.max.apply(null,bids)>=Math.min.apply(null,asks)){logLine("прямой стакан перекрещен, переподключаюсь | "+coin);directStop();return}
  var t=Date.now();
  if(DB.prev&&t-DB.prev>=250&&t-DB.opened>3000&&document.visibilityState==="visible")
    logLine("◻ прямой стакан стоял "+(t-DB.prev)+" мс | "+coin+" | по часам биржи "+(ts&&DB.prevTs?ts-DB.prevTs:"?")+" мс");
  DB.prev=DB.at=t;DB.prevTs=ts;
  if(!DB.timer)DB.timer=setTimeout(directPaint,30);
}
function directAgg(m,bid){
  var o={},k,c;
  for(k in m){c=Math.min(99,Math.max(1,bid?Math.floor(k/10):Math.ceil(k/10)));o[c]=(o[c]||0)+m[k]}
  return Object.keys(o).map(function(x){return[Number(x),Math.round(o[x])]}).sort(function(x,y){return bid?y[0]-x[0]:x[0]-y[0]});
}
function directSource(on){if(on!==DB.active){DB.active=on;logLine("стакан на экране: "+(on?"НАПРЯМУЮ от Polymarket":"через сервер")+" | "+coin)}}
function directPaint(){
  DB.timer=null;if(!directFresh()||!M)return;
  directSource(true);
  ["Up","Down"].forEach(function(t,i){var bk=DB.bk[DB.ids[i]];setBook(t,{b:directAgg(bk.b,true),a:directAgg(bk.a,false)})});
}
function merge(tok,d){
  var r=RAW[tok]||(RAW[tok]={b:{},a:{}}),out={};
  ["b","a"].forEach(function(k){
    d[k].forEach(function(x){if(x[1]>0)r[k][x[0]]=x[1];else delete r[k][x[0]]});
    out[k]=Object.keys(r[k]).map(function(c){return[Number(c),r[k][c]]}).sort(function(x,y){return k==="b"?y[0]-x[0]:x[0]-y[0]});
  });
  return out;
}
// ───── ловим зависания: кто виноват ─────
var lastArr=0,lastSrv=0,stallAt=0,stallMs=0,FRZ=0,gapSeen=0;
function logLine(t){OLOG.push(new Date().toISOString().slice(5,23)+" "+t);if(OLOG.length>400)OLOG.shift();try{localStorage.setItem("olog2"+(EMB===2?"_2":""),JSON.stringify(OLOG))}catch(e){}}
function freeze(m){
  var g=m.feed&&m.feed.gap;
  if(g&&g.at&&g.at!==gapSeen){if(gapSeen&&document.visibilityState==="visible"){FRZ++;logLine("⏸ фриз "+g.ms+" мс: БИРЖА не слала данные серверу | "+coin)}gapSeen=g.at}else if(!gapSeen)gapSeen=1;
  var a=performance.now(),gc=a-lastArr,gs=m.now-lastSrv,first=!lastArr||m.reset;lastArr=a;lastSrv=m.now;
  if(first||gc<350||document.visibilityState!=="visible")return;
  if(a-lastT>300){stallAt=a;stallMs=a-lastT} // сообщение пришло раньше кадра после зависания браузера
  var who=a-stallAt<1500?"БРАУЗЕР/КОМП (кадр завис на "+Math.round(stallMs)+" мс)":(gs>300&&!m.sk?"СЕРВЕР (сам молчал "+Math.round(gs)+" мс)":"СЕТЬ между тобой и сервером");
  FRZ++;
  OLOG.push(new Date().toISOString().slice(5,23)+" ⏸ фриз "+Math.round(gc)+" мс: "+who+" | "+coin+" | Binance напрямую молчал "+Math.round(Date.now()-(CH.bn.wsAt||0))+" мс | сервер тупит "+(m.feed?m.feed.lag:"?")+" | пропусков "+(m.sk||0));
  if(OLOG.length>400)OLOG.shift();try{localStorage.setItem("olog2"+(EMB===2?"_2":""),JSON.stringify(OLOG))}catch(e){}
}
var rsSeen=null;
function logStalls(m){
  var rs=m.feed?m.feed.rs:null;
  if(rs!=null){if(rsSeen!==null&&rs>rsSeen)logLine("↻ сервер сбросил стакан и ждёт новый: +"+(rs-rsSeen)+" раз | "+coin);rsSeen=rs}
  if(!m.stalls||document.visibilityState!=="visible")return;
  m.stalls.forEach(function(x){
    var why=x.srv>=x.ms/2?"тормозил сам сервер":(x.exMs===null?"нет времени биржи":(x.exMs<x.ms/2?"сообщения ЗАСТРЯЛИ (по часам биржи прошло мало)":"биржа НЕ ВЫПУСКАЛА обновлений"));
    logLine("◼ стакан стоял "+x.ms+" мс: "+why+" | "+coin+" | по часам биржи "+(x.exMs===null?"?":x.exMs)+" мс | по другим стаканам за это время "+x.other+" сообщ | сервер тупит "+x.srv);
  });
}
function logMismatch(m){
  if(!m.mm)return;
  var d="нет";
  if(DB.ids&&DB.bk[DB.ids[0]]){var x=DB.bk[DB.ids[0]],b=Object.keys(x.b).map(Number),a=Object.keys(x.a).map(Number);
    d=(b.length?Math.max.apply(null,b)/10:"?")+"/"+(a.length?Math.min.apply(null,a)/10:"?")+" (обновлялся "+(Date.now()-DB.at)+" мс назад)"}
  m.mm.forEach(function(t){logLine("‼ РАСХОЖДЕНИЕ | "+coin+" | "+t+" | прямой в браузере "+d+" | на экране "+(DB.active?"прямой":"серверный")+" "+(V.Up.have?V.Up.bb+"/"+V.Up.ba:"?"))});
}
function onMsg(m){
  if(m.err){el("head").textContent=m.err;return}
  skew=m.now-Date.now();
  if(SK===null||skew>SK)SK=skew;LAG=SK-skew;
  if(LAG>1500&&Date.now()-lastRe>5000){lastRe=Date.now();connect();connectCl();liveId="";toast("Данные отстали на "+(LAG/1000).toFixed(1)+" с, переподключаюсь");return}
  var S=PSP();
  if(S&&m.slug){
    if(S.slug&&S.slug!==m.slug)paperSettle(S);
    S.slug=m.slug;
    if(m.bin&&m.bin.px&&m.bin.open)S.lastBin={px:m.bin.px,open:m.bin.open};
  }
  if(m.reset){clearAll();RAW={}}
  freeze(m);logStalls(m);logMismatch(m);
  M={title:m.title,coin:m.coin,openMs:m.open,closeMs:m.close,slug:m.slug};NAV=m.nav||null;BIN=m.bin;FEED=m.feed;
  var su=m.du?merge("Up",m.du):null,sd=m.dd?merge("Down",m.dd):null; // серверный стакан держим всегда — это запасной путь
  directNeed(m.ids);
  if(!directFresh()){
    var back=DB.active;directSource(false);
    if(su||back)setBook("Up",su||merge("Up",{b:[],a:[]}));
    if(sd||back)setBook("Down",sd||merge("Down",{b:[],a:[]}));
  }
  if(m.prof){PR.Up=toMap(m.prof.up);PR.Down=toMap(m.prof.down)}
  if(m.tr&&m.tr.length)addTrades(m.tr,!!m.hist);
}
var es=null;
function connect(){
  if(es){es.close();es=null}
  clearAll();directStop();M=null;ensureS();
  es=new EventSource("/api/stream?key="+encodeURIComponent(coin+"|"+win)+"&slug="+encodeURIComponent(PIN)+"&t="+encodeURIComponent(tk));
  es.onmessage=function(e){try{onMsg(JSON.parse(e.data))}catch(x){}};
  es.onerror=function(){el("stat").textContent="нет связи с сервером, переподключаюсь…"};
}

// ───── рисование ─────
var FAM="Tahoma,'Segoe UI',Verdana,sans-serif";
function candlePct(k0){var ch=CH[k0],z=ch&&ch.c[ch.c.length-1];if(!z||!z.o||Date.now()-z.t>600000)return null;return((ch.px||z.c)-z.o)/z.o*100}
function pctTxt(v){return(v>=0?"+":"−")+Math.abs(v).toFixed(3).replace(".",",")+"%"}
function id0(){return document.body.classList.contains("term")?"term":""}
var DFAM="Verdana,Tahoma,sans-serif";
function draw(tok,dt){
  var v=V[tok],c=v.c,W=c.parentNode.clientWidth,H=booksH(),dpr=window.devicePixelRatio||1;
  if(c.width!==Math.round(W*dpr)||c.height!==Math.round(H*dpr)){c.width=Math.round(W*dpr);c.height=Math.round(H*dpr);c.style.height=H+"px"}
  var ctx=c.getContext("2d");ctx.setTransform(dpr,0,0,dpr,0,0);
  var C=palette();ctx.fillStyle=C.bg;ctx.fillRect(0,0,W,H);
  var fs=Math.max(9,Math.min(12,RH-2));
  ctx.font=fs+"px "+DFAM;ctx.textBaseline="middle";
  if(!v.have){ctx.fillStyle=C.mut;ctx.textAlign="left";ctx.fillText("нет данных стакана",10,20);return}

  var PROW=showProf?PROWF:0,LADW=PROW+VOLW+PRW+OW,bubW=Math.max(60,W-LADW),pfx=bubW,vx0=bubW+PROW,prx=vx0+VOLW,ox=prx+PRW,vw=VOLW-6;v.vx0=vx0;v.prx=prx;v.ox=ox;v.Hc=H;
  // плавный автоцентр: лестница едет за ценой с затуханием, без рывков
  if(auto){v.cen+=(v.tgt-v.cen)*(1-Math.exp(-dt/110));if(Math.abs(v.tgt-v.cen)<0.004)v.cen=v.tgt}
  var R=H/RH,qHi=Math.min(99,Math.ceil(v.cen+R/2+1)),qLo=Math.max(1,Math.floor(v.cen-R/2-1));
  var az=1-Math.exp(-dt/18),q,y,top,curMax=1,curP=1,pr=PR[tok];

  // плавное изменение объёмов: съеденное уходит постепенно, новое нарастает
  for(q=1;q<=99;q++){
    var tb0=v.bid[q]||0,ta0=v.ask[q]||0,db0=v.dbid[q]||0,da0=v.dask[q]||0;
    db0+=(tb0-db0)*az;da0+=(ta0-da0)*az;
    if(Math.abs(tb0-db0)<0.4)db0=tb0;
    if(Math.abs(ta0-da0)<0.4)da0=ta0;
    v.dbid[q]=db0;v.dask[q]=da0;
    if(q>=qLo&&q<=qHi){
      if(db0>curMax)curMax=db0;if(da0>curMax)curMax=da0;
      var e0=pr[q];if(e0&&e0[0]+e0[1]>curP)curP=e0[0]+e0[1];
    }
  }
  v.maxS=curMax>v.maxS?curMax:v.maxS+(curMax-v.maxS)*(1-Math.exp(-dt/700));
  v.maxP=curP>v.maxP?curP:v.maxP+(curP-v.maxP)*(1-Math.exp(-dt/700));
  var nowMs=Date.now();

  // зоны стакана: красная над аском, синяя под бидом, лучшие цены светлее
  for(q=qHi;q>=qLo;q--){
    y=H/2-(q-v.cen)*RH;top=y-RH/2;
    ctx.fillStyle=q===v.ba?C.askBest:(q===v.bb?C.bidBest:(q>v.ba?C.askBand:(q<v.bb?C.bidBand:C.spr)));
    ctx.fillRect(vx0,top,W-vx0,RH);
    if(q%10===0||id0()!=="term"){ctx.fillStyle=(q%10===0)?C.grid2:C.grid;ctx.fillRect(0,top+RH-1,W,1)}
  }
  // бегущая вертикальная сетка: по ней видно скорость ленты
  var gs=150,goff=P%gs;
  for(var gx=bubW-goff;gx>0;gx-=gs){if(id0()!=="term"){ctx.fillStyle=C.grid;ctx.fillRect(gx,0,1,H)}}

  // линии плотностей через весь график (оранжевые / фиолетовые) + размер и сколько стоит
  ctx.save();ctx.setLineDash([6,4]);
  for(q=qHi;q>=qLo;q--){
    var szD=Math.max(v.ask[q]||0,v.bid[q]||0),trD=tierOf(v,szD);if(trD<1)continue;
    var dyy=H/2-(q-v.cen)*RH,dcol=trD===2?C.bar2:C.bar1;
    ctx.strokeStyle=dcol;ctx.globalAlpha=.6;ctx.lineWidth=1;ctx.beginPath();ctx.moveTo(0,dyy);ctx.lineTo(bubW,dyy);ctx.stroke();ctx.globalAlpha=1;
    var lab=k(szD)+(v.dsince[q]?" · "+ageTxt(nowMs-v.dsince[q]):""),lw=ctx.measureText(lab).width+10;
    ctx.setLineDash([]);ctx.fillStyle="rgba(0,0,0,.55)";ctx.fillRect(bubW-lw-4,dyy-RH/2+2,lw,RH-4);
    ctx.strokeStyle=dcol;ctx.strokeRect(bubW-lw-4+.5,dyy-RH/2+2.5,lw-1,RH-5);
    ctx.fillStyle="#fff";ctx.textAlign="right";ctx.fillText(lab,bubW-9,dyy);ctx.setLineDash([6,4]);
  }
  ctx.restore();ctx.font=fs+"px "+DFAM;

  for(q=qHi;q>=qLo;q--){
    y=H/2-(q-v.cen)*RH;top=y-RH/2;
    // вспышка там, где только что прошла сделка
    var ztx=C.zt?(q>=v.ba?C.zt[0]:(q<=v.bb?C.zt[1]:C.sizeT)):null;
    var f=FL[tok][q];
    if(f){var fa=1-(nowMs-f.t)/500;if(fa>0){ctx.fillStyle="rgba("+(f.side==="BUY"?C.buy:C.sell)+","+(0.5*fa)+")";ctx.fillRect(vx0,top,W-vx0,RH)}else delete FL[tok][q]}
    // профиль: куплено / продано на цене за окно
    var e=pr[q];
    if(showProf&&e&&e[0]+e[1]>0){
      var tot=e[0]+e[1],bw0=Math.max(2,tot/v.maxP*(PROW-8)),wb=bw0*e[0]/tot,ws=bw0-wb,xr=vx0-3;
      ctx.fillStyle=C.pbuy;ctx.fillRect(xr-wb,top+2,wb,RH-4);
      ctx.fillStyle=C.psell;ctx.fillRect(xr-wb-ws,top+2,ws,RH-4);
      if(bw0>26){ctx.fillStyle=C.tx;ctx.textAlign="right";ctx.fillText(k(tot),xr-3,y)}
    }
    // объём уровня: оранжевая полоска слева, плотность — ярче, крупная — фиолетовая
    var da=v.dask[q],db=v.dbid[q],ta=v.ask[q]||0,tb=v.bid[q]||0,dd=Math.max(da,db),ts=ta>0?ta:tb,trr=tierOf(v,ts);
    if(dd>0.5){
      var bwv=Math.max(2,dd/v.maxS*vw);
      ctx.fillStyle=trr===2?C.bar2:(trr===1?C.bar1:C.bar);ctx.fillRect(vx0,top+1,bwv,RH-2);
      if(trr>=1){ctx.fillStyle="rgba(255,255,255,.22)";ctx.fillRect(vx0,top+1,bwv,2)}
    }
    if(ts>0){ctx.fillStyle=ztx||C.sizeT;ctx.font=(trr>=1?"bold ":"")+fs+"px "+DFAM;ctx.textAlign="left";ctx.fillText(k(ts),vx0+4,y);ctx.font=fs+"px "+DFAM}
    // цена
    var isA=q===v.ba,isB=q===v.bb,lt=LT[tok],isL=lt&&lt.q===q;
    if(isL){ctx.fillStyle=C.ltBg;ctx.fillRect(prx+1,top,PRW-1,RH-1)}
    ctx.fillStyle=isL?C.ltTx:(ztx||C.priceT);ctx.font=((isA||isB||isL)?"bold ":"")+fs+"px "+DFAM;ctx.textAlign="right";ctx.fillText(String(q),prx+PRW-6,y);ctx.font=fs+"px "+DFAM;
    if(isL){var la=1-(nowMs-lt.t)/1500;if(la>0){ctx.fillStyle="rgba("+(lt.side==="BUY"?C.buy:C.sell)+","+la+")";ctx.beginPath();ctx.arc(prx+6,y,3,0,6.2832);ctx.fill()}}
  }
  // наведение мыши
  if(v.hq!=null&&v.hx>=vx0){var hy=H/2-(v.hq-v.cen)*RH;ctx.fillStyle=C.hov;ctx.fillRect(vx0,hy-RH/2,W-vx0,RH)}
  // наша поза: зелёная/красная зона растягивается от цены входа до текущей цены
  var S=PS(),pp=S?S.pos[tok]:null;
  if(S&&pp&&pp.n!==0){
    var mk=pp.n>0?v.bb:v.ba,be0=beOf(pp),pnl=pp.n*(mk-pp.avg)/100+(pp.rlp||0),ya0=H/2-(be0-v.cen)*RH,ym0=H/2-(mk-v.cen)*RH,zc=pnl>=0?"36,200,125":"240,70,85";
    var zt=Math.min(ya0,ym0),zh=Math.max(2,Math.abs(ya0-ym0));
    ctx.fillStyle="rgba("+zc+","+(zoneA*0.55)+")";ctx.fillRect(0,zt,vx0,zh);
    ctx.fillStyle="rgba("+zc+","+(zoneA*0.8)+")";ctx.fillRect(vx0,zt,prx-vx0,zh);
    ctx.fillStyle="rgba("+zc+","+(zoneA*1.1)+")";ctx.fillRect(prx,zt,PRW,zh);
    ctx.fillStyle="rgba("+zc+","+Math.min(0.92,zoneA*2.2)+")";ctx.fillRect(ox,zt,OW,zh);
    ctx.save();ctx.setLineDash([5,4]);ctx.strokeStyle="rgba("+zc+",.85)";ctx.beginPath();ctx.moveTo(0,ya0);ctx.lineTo(W,ya0);ctx.stroke();ctx.restore();
    ctx.fillStyle=pp.n>0?"rgb("+C.buy+")":"rgb("+C.sell+")";ctx.beginPath();rrect(ctx,ox+2,ya0-RH/2+1,OW-4,RH-2,3);ctx.fill();
    ctx.font="bold "+fs+"px "+DFAM;ctx.fillStyle="#fff";ctx.textAlign="center";ctx.fillText((pp.n>0?"+":"-")+k(Math.abs(pp.n)),ox+OW/2,ya0);
    var dir=ym0<=ya0?-1:1,ty=ym0+dir*RH*0.95,ptx=money(pnl),pw2=ctx.measureText(ptx).width+8;
    ctx.fillStyle="rgba(0,0,0,.65)";ctx.fillRect(ox+OW/2-pw2/2,ty-RH/2+2,pw2,RH-4);
    ctx.fillStyle=pnl>=0?"#5cf0a8":"#ff8392";ctx.fillText(ptx,ox+OW/2,ty);
    ctx.font=fs+"px "+DFAM;
  }
  // наши лимитки: полоса по строке и метка справа (клик по метке — снять)
  if(S){
    for(var oi=0;oi<S.orders.length;oi++){
      var od=S.orders[oi];if(od.tok!==tok)continue;
      var oy=H/2-(od.q-v.cen)*RH;if(oy<-RH||oy>H+RH)continue;
      var isb=od.side==="BUY",oc=isb?C.buy:C.sell;
      ctx.fillStyle="rgba("+oc+",.18)";ctx.fillRect(0,oy-RH/2,W,RH);
      ctx.save();ctx.setLineDash([3,3]);ctx.strokeStyle="rgba("+oc+",.95)";ctx.beginPath();ctx.moveTo(0,oy);ctx.lineTo(ox,oy);ctx.stroke();ctx.restore();
      var tpo=(pp&&((od.side==="SELL"&&pp.n>0&&od.q>pp.avg)||(od.side==="BUY"&&pp.n<0&&od.q<pp.avg)));
      var tgx=(tpo?"ТП":(isb?"К":"П"))+k(od.rem);
      ctx.fillStyle=isb?C.cyan:C.rose;ctx.beginPath();rrect(ctx,ox+2,oy-RH/2+1,OW-4,RH-2,3);ctx.fill();
      ctx.fillStyle="#04222a";ctx.font="bold "+fs+"px "+DFAM;ctx.textAlign="center";ctx.fillText(tgx,ox+OW/2,oy);ctx.font=fs+"px "+DFAM;
      if(od.ahead>0){ctx.fillStyle=C.cyan;ctx.textAlign="right";ctx.fillText("оч "+k(od.ahead),vx0-4,oy)}
    }
  }
  var TT=REAL?LIVE.tpsl[tok]:(S&&S.tpsl?S.tpsl[tok]:null);
  v._pl=[];
  if(TT&&pp&&pp.n>0){
    [[TT.tp,"*TP*"],[TT.sl,"*SL*"]].forEach(function(z){
      if(!z[0])return;var ty2=H/2-(z[0]-v.cen)*RH;if(ty2<-RH||ty2>H+RH)return;
      var pv=pp.n*(z[0]-pp.avg)/100+(pp.rlp||0);
      ctx.fillStyle="rgba(196,168,72,.45)";ctx.fillRect(vx0,ty2-RH/2,W-vx0,RH);
      ctx.save();ctx.setLineDash([5,3]);ctx.strokeStyle="rgba(214,186,90,.9)";ctx.lineWidth=1;ctx.beginPath();ctx.moveTo(0,ty2);ctx.lineTo(W,ty2);ctx.stroke();ctx.restore();
      v._pl.push([ty2,(pv>=0?"+":"-")+Math.abs(pv).toFixed(2),pv>=0,z[1]]);
    });
  }
  var PD=REAL?LIVE.pend:(S&&S.pend?S.pend:[]);
  PD.forEach(function(o){
    if(o.tok!==tok)return;var py=H/2-(o.q-v.cen)*RH;if(py<-RH||py>H+RH)return;
    ctx.save();ctx.setLineDash([2,4]);ctx.strokeStyle="rgba(130,170,255,.95)";ctx.lineWidth=1.5;ctx.beginPath();ctx.moveTo(0,py);ctx.lineTo(W,py);ctx.stroke();ctx.restore();
    ctx.fillStyle="rgba(100,140,255,.92)";ctx.beginPath();rrect(ctx,ox+2,py-RH/2+1,OW-4,RH-2,3);ctx.fill();
    ctx.fillStyle="#fff";ctx.font="bold "+fs+"px "+DFAM;ctx.textAlign="center";ctx.fillText("V ×"+o.n,ox+OW/2,py);ctx.font=fs+"px "+DFAM;
  });
  // разделители колонок и линии спреда
  ctx.fillStyle=C.grid2;ctx.fillRect(vx0,0,1,H);ctx.fillRect(prx,0,1,H);if(showProf)ctx.fillRect(pfx,0,1,H);
  var yA=H/2-(v.ba-v.cen)*RH-RH/2,yB=H/2-(v.bb-v.cen)*RH+RH/2;
  ctx.globalAlpha=.7;ctx.fillStyle=C.sp;ctx.fillRect(0,yA-0.5,W,1);if(yB>yA+1)ctx.fillRect(0,yB-0.5,W,1);ctx.globalAlpha=1;

  // пузыри: летят влево со скоростью ленты, радиус = объём, который съели
  var L=B[tok],i,b,bx,by;
  while(L.length&&bubW-(P-L[0].p0)<-40)L.shift();
  // пунктирная цепочка = путь цены, продолжается до правого края
  ctx.save();ctx.setLineDash([2,3]);ctx.strokeStyle="rgba("+C.lab+",.4)";ctx.lineWidth=1;ctx.beginPath();
  var st=false,ly=0;
  for(i=0;i<L.length;i++){b=L[i];bx=bubW-(P-b.p0);if(bx<-30)continue;by=H/2-(b.q-v.cen)*RH;if(!st){ctx.moveTo(bx,by);st=true}else ctx.lineTo(bx,by);ly=by}
  if(st){ctx.lineTo(bubW,ly);ctx.stroke()}
  ctx.restore();
  for(i=0;i<L.length;i++){
    b=L[i];bx=bubW-(P-b.p0);if(bx<-30)continue;
    by=H/2-(b.q-v.cen)*RH;if(by<-40||by>H+40)continue;
    var rt=Math.min(RH*1.7*bscale,4+Math.sqrt(b.sz)*0.95*bscale);
    b.r+=(rt-b.r)*(1-Math.exp(-dt/70));
    var al=0.4+0.6*Math.max(0,Math.min(1,bx/bubW)),col=b.side==="BUY"?C.buy:C.sell,fresh=nowMs-b.u<260;
    ctx.beginPath();
    if(fresh)rrect(ctx,bx-b.r,by-b.r,2*b.r,2*b.r,3);else ctx.arc(bx,by,b.r,0,6.2832);
    ctx.fillStyle="rgba("+col+","+(0.8*al)+")";ctx.fill();
    ctx.lineWidth=1.2;ctx.strokeStyle=C.bst?(b.side==="BUY"?C.bst[0]:C.bst[1]):"rgba(255,255,255,"+(0.55*al)+")";ctx.stroke();
    if(b.r>=8){ctx.font="bold "+fs+"px "+DFAM;ctx.fillStyle=C.btx?(b.side==="BUY"?C.btx[0]:C.btx[1]):"rgba(255,255,255,"+al+")";ctx.textAlign="center";ctx.fillText(k(b.sz),bx,by+0.5);ctx.font=fs+"px "+DFAM}
  }

  // панель слева сверху: продано / куплено за окно, дельта, время до конца
  var buyT=0,sellT=0,qq;
  for(qq in pr){buyT+=pr[qq][0];sellT+=pr[qq][1]}
  var tt2=buyT+sellT,dl=tt2>0?(buyT-sellT)/tt2*100:0,rx=vx0-4;
  ctx.font="bold 14px "+DFAM;ctx.textAlign="right";
  ctx.fillStyle=dl>=0?"#138a1e":"#c00000";ctx.fillText((dl>=0?"+":"")+dl.toFixed(2).replace(".",",")+"%",rx,10);
  ctx.fillStyle=C.tx;ctx.fillText(k(tt2),rx,28);
  if(M){var lf=Math.max(0,Math.round((M.closeMs-(nowMs+skew))/1000));ctx.fillText(Math.floor(lf/60)+":"+pad(lf%60),rx,46)}
  var cp0=candlePct("bn");if(cp0!==null){ctx.fillStyle=cp0>=0?"#138a1e":"#c00000";ctx.fillText("св "+pctTxt(cp0),rx,64)}
  if(FV.move!==null){ctx.fillStyle=C.tx;ctx.fillText("цель "+pctTxt(FV.move),rx,82)}
  if(FV.p!==null){ctx.fillStyle="#1565c0";ctx.fillText("оц "+Math.round(tok==="Up"?FV.p:100-FV.p)+"¢",rx,100)}
  var ms=MS&&MS[tok];
  if(ms&&ms.n>=50){
    var verdict=ms.ask>ms.hi?"ДОРОГО":(ms.ask<ms.lo?"ДЁШЕВО":"по рынку");
    ctx.fillStyle=C.tx;ctx.fillText("было "+ms.n+": "+ms.wr+"%",rx,120);
    ctx.fillStyle=ms.ask>ms.hi?"#c00000":(ms.ask<ms.lo?"#138a1e":"#555");ctx.fillText(verdict,rx,138);
    if(ms.mn>=50){ctx.fillStyle=C.tx;ctx.fillText((ms.saw?"в пилу: ":"без пилы: ")+ms.mwr+"%",rx,156)}
  }else if(MS){ctx.fillStyle="#777";ctx.fillText(ms?"мало данных: "+ms.n:"окон: "+MS.total,rx,120)}
  ctx.font=fs+"px "+DFAM;
  // метки тейка/стопа слева от лесенки: [сколько будет] [*TP*/*SL*] — поверх пузырей
  if(v._pl&&v._pl.length){
    ctx.font="bold "+fs+"px "+DFAM;ctx.textBaseline="middle";ctx.textAlign="center";
    v._pl.forEach(function(z){
      var w2=ctx.measureText(z[3]).width+12,w1=ctx.measureText(z[1]).width+12,x2=vx0-4-w2,x1=x2-4-w1;
      ctx.fillStyle="rgb(200,172,110)";ctx.beginPath();rrect(ctx,x2,z[0]-RH/2+1,w2,RH-2,3);ctx.fill();
      ctx.fillStyle=z[2]?"rgb(92,214,150)":"rgb(232,116,124)";ctx.beginPath();rrect(ctx,x1,z[0]-RH/2+1,w1,RH-2,3);ctx.fill();
      ctx.fillStyle="#1a1405";ctx.fillText(z[3],x2+w2/2,z[0]);ctx.fillText(z[1],x1+w1/2,z[0]);
    });
    ctx.font=fs+"px "+DFAM;
  }
}

var lastT=performance.now(),FPS=60;
function frame(now){
  if(now-lastT>300&&document.visibilityState==="visible"){stallAt=performance.now();stallMs=now-lastT}
  FPS+=(1000/Math.max(1,now-lastT)-FPS)*0.05;
  var dt=Math.min(120,Math.max(1,now-lastT));lastT=now;
  var nowS=Date.now()+skew;
  while(arr.length&&nowS-arr[0]>2000)arr.shift();
  rateG=arr.length/2; // сделок в секунду за последние 2с
  // скорость пузырей: чем больше сделок в секунду — тем быстрее летят (~38 px на сделку)
  var target=mode==="tape"?Math.min(520,45+rateG*38):30;
  spd+=(target-spd)*(1-Math.exp(-dt/300));
  P+=spd*dt/1000;
  autoTpSl();paperTpSl();paperPend();paperChase();draw("Up",dt);draw("Down",dt);drawChart("cl",dt);drawChart("bn",dt);
  requestAnimationFrame(frame);
}

// ───── финрез сверху ─────
var resetArm=0;
function finUI(){
  var S=PS(),un=0,i,r,cl=0,w=0,sum=0,best=0,worst=0;
  if(S){["Up","Down"].forEach(function(t){var ps=S.pos[t],v=V[t];if(ps.n!==0&&v.have){var mk=ps.n>0?v.bb:v.ba;un+=ps.n*(mk-ps.avg)/100}})}
  var LG=REAL?RH1.filter(function(x){return x.t>=RSTART}):PAPER.log;for(i=0;i<LG.length;i++){r=LG[i].real;if(r!==0){cl++;sum+=r;if(r>0)w++;if(r>best)best=r;if(r<worst)worst=r}}
  var tot=(REAL?LIVE.real:PAPER.real)+un;
  el("fTot").className="finbig "+(tot>=0?"pos":"neg");el("fTot").textContent=money(tot);
  var rl0=REAL?LIVE.real:PAPER.real;el("fReal").innerHTML=(REAL?'РЕАЛ ':'бумага ')+'реал <b class="'+(rl0>=0?'pos':'neg')+'">'+money(rl0)+'</b>';
  el("fUn").innerHTML='нереал <b class="'+(un>=0?'pos':'neg')+'">'+money(un)+'</b>';
  el("fStat").textContent=(REAL&&EQ0!==null&&typeof LIVE.eq==="number"?"ПО ДЕПУ "+money(LIVE.eq-EQ0)+" · ":"")+"закрытий "+cl+" · винрейт "+(cl?Math.round(w/cl*100):0)+"% · средняя "+(cl?money(sum/cl):"$0.00")+" · лучшая "+money(best)+" · худшая "+money(worst);
  el("finReset").textContent=Date.now()<resetArm?"точно обнулить?":"обнулить";var kl=el("kFinL");if(kl)kl.textContent=Date.now()<resetArm?"точно? ⟲":"финрез ⟲";
}
el("finReset").onclick=function(){
  if(Date.now()<resetArm){PAPER.real=0;PAPER.log=[];resetArm=0;RSTART=Date.now();try{localStorage.setItem("rstart1",RSTART)}catch(e){}LIVE.real=0;if(typeof LIVE.eq==="number"){EQ0=LIVE.eq;try{localStorage.setItem("eq0",EQ0)}catch(e){}}jDirty=true;psave();toast("Финрез обнулён")}
  else resetArm=Date.now()+3000;
};

// ───── статистика и кумулька ─────
var RH1=[],stReal=true,RSTART=0;
try{RSTART=Number(localStorage.getItem("rstart1"))||0}catch(e){}
if(!RSTART){RSTART=Date.now();try{localStorage.setItem("rstart1",RSTART)}catch(e){}}
function realSince(){var q=0;(RH1||[]).forEach(function(x){if(x.t>=RSTART)q+=x.real});return q}
function loadHist(){
  fetch("/api/hist?t="+encodeURIComponent(tk),{cache:"no-store"}).then(function(r){return r.json()}).then(function(a){
    RH1=a;LIVE.real=realSince();
    drawStats();
  }).catch(function(){});
}
function drawStats(){
  if(el("stats").style.display==="none")return;
  el("stR").className="btn"+(stReal?" on":"");el("stP").className="btn"+(stReal?"":" on");
  var a=stReal?RH1:PAPER.log.filter(function(x){return x.real}).slice().reverse();
  var sum=0,peak=0,dd=0,w=0,gw=0,gl=0,line=[0];
  a.forEach(function(x){sum+=x.real;line.push(sum);peak=Math.max(peak,sum);dd=Math.max(dd,peak-sum);if(x.real>0){w++;gw+=x.real}else gl-=x.real});
  var n=a.length,l=n-w;
  el("stInfo").innerHTML='<b class="finbig '+(sum>=0?'pos':'neg')+'">'+money(sum)+'</b><span>закрытий '+n+'</span><span>винрейт '+(n?Math.round(w/n*100):0)+'%</span><span>ср. плюс '+money(w?gw/w:0)+'</span><span>ср. минус '+money(l?-gl/l:0)+'</span><span>профит-фактор '+(gl?(gw/gl).toFixed(2):'—')+'</span><span>макс. просадка $'+dd.toFixed(2)+'</span><span class="mut">реал: по сделкам с Polymarket</span>';
  var c=el("stC"),W=c.clientWidth,H=c.clientHeight,d=window.devicePixelRatio||1,g=c.getContext("2d");
  c.width=W*d;c.height=H*d;g.setTransform(d,0,0,d,0,0);g.font="11px "+FAM;g.textBaseline="middle";
  var C=palette(),lo=Math.min.apply(null,line),hi=Math.max.apply(null,line);if(hi-lo<1){hi+=0.5;lo-=0.5}
  var X=function(i){return 8+i/Math.max(1,line.length-1)*(W-80)},Y=function(v){return 10+(hi-v)/(hi-lo)*(H-20)};
  [hi,0,lo].forEach(function(v){g.fillStyle=C.grid2;g.fillRect(0,Y(v),W-66,1);g.fillStyle=C.mut;g.fillText(money(v),W-62,Y(v))});
  g.beginPath();line.forEach(function(v,i){if(i)g.lineTo(X(i),Y(v));else g.moveTo(X(i),Y(v))});
  g.strokeStyle=sum>=0?"#24c87d":"#f05064";g.lineWidth=2;g.stroke();
}
el("bStats").onclick=function(){el("stats").style.display="flex";drawStats();loadHist()};
el("stX").onclick=function(){el("stats").style.display="none"};
el("stR").onclick=function(){stReal=true;drawStats()};
el("stP").onclick=function(){stReal=false;drawStats()};
setInterval(loadHist,2000);

// ───── графики 5м: Chainlink (как считает Polymarket) и Binance ─────
var CTF=300000,MOCKC=/*MOCK*/false,BASEP={BTC:50000,ETH:3000,SOL:150,XRP:2.4,DOGE:0.2},CSLOT=11;
function mkCh(id){return{cv:el(id),c:[],tw:[],px:null,tickAt:0,wsAt:0,ok:false,y0:0,y1:0,have:false,hx:null,hy:null,st:null,slot:CSLOT,xo:0,man:false,my0:0,my1:0}}
var CH={cl:mkCh("cCl"),bn:mkCh("cBn")};
var clES=null,bnWS=null,bnTimer=null,bnPoll=null,bnHostI=0,bnGen=0;
function candleAdd(arr,t,px){
  var bt=Math.floor(t/CTF)*CTF,l=arr.length?arr[arr.length-1]:null;
  if(!l||bt>l.t){arr.push({t:bt,o:px,h:px,l:px,c:px});if(arr.length>900)arr.shift()}
  else if(bt===l.t){if(px>l.h)l.h=px;if(px<l.l)l.l=px;l.c=px}
}
// Chainlink идёт через сервер (SSE): он держит свечи и TWAP и шлёт каждое изменение сразу
function connectCl(){
  if(clES){clES.close();clES=null}
  var ch=CH.cl;ch.c=[];ch.tw=[];ch.px=null;ch.have=false;ch.st=null;ch.tickAt=0;
  clES=new EventSource("/api/px?sym="+coin+"&t="+encodeURIComponent(tk));
  clES.onmessage=function(e){
    var m,i;try{m=JSON.parse(e.data)}catch(x){return}
    if(m.hist){ch.c=m.hist;ch.tw=m.tw||[]}
    if(m.prev&&ch.c.length>1){var pv=ch.c[ch.c.length-2];if(pv&&pv.t===m.prev.t)ch.c[ch.c.length-2]=m.prev}
    if(m.cur){
      var l=ch.c.length?ch.c[ch.c.length-1]:null;
      if(l&&l.t===m.cur.t)ch.c[ch.c.length-1]=m.cur;
      else if(!l||m.cur.t>l.t){ch.c.push(m.cur);if(ch.c.length>900)ch.c.shift()}
    }
    if(m.tw&&!m.hist){for(i=0;i<m.tw.length;i++)ch.tw.push(m.tw[i]);if(ch.tw.length>2500)ch.tw.splice(0,ch.tw.length-2500)}
    if(m.px)ch.px=m.px;
    if(m.cur||m.hist)ch.tickAt=Date.now();
    if(m.st)ch.st=m.st;
  };
  clES.onerror=function(){ch.st={ok:false,err:"нет связи с сервером"}};
}
// Binance идёт напрямую из браузера (WebSocket aggTrade — каждая сделка), история свечей по REST
function connectBn(){
  bnGen++;var gen=bnGen,ch=CH.bn;
  if(bnWS){try{bnWS.onclose=null;bnWS.close()}catch(e){}bnWS=null}
  if(bnTimer){clearInterval(bnTimer);bnTimer=null}
  if(bnPoll){clearInterval(bnPoll);bnPoll=null}
  ch.c=[];ch.px=null;ch.ok=false;ch.have=false;ch.wsAt=0;ch.tickAt=0;
  if(MOCKC){mockBin(gen);return}
  var sym=coin+"USDT",hosts=["https://fapi.binance.com"];
  // тусклая история на верхнем графике остаётся со спота: он ближе к Chainlink, чем фьючерс
  ch.spot=[];fetch("https://data-api.binance.vision/api/v3/klines?symbol="+sym+"&interval=5m&limit=240").then(function(r){return r.json()}).then(function(rows){if(gen===bnGen)ch.spot=rows.map(function(r){return{t:r[0],o:+r[1],h:+r[2],l:+r[3],c:+r[4]}})}).catch(function(){});
  (function hist(i){
    if(i>=hosts.length||gen!==bnGen)return;
    fetch(hosts[i]+"/fapi/v1/klines?symbol="+sym+"&interval=5m&limit=240").then(function(r){return r.json()}).then(function(rows){
      if(gen!==bnGen)return;
      var h=rows.map(function(r){return{t:r[0],o:+r[1],h:+r[2],l:+r[3],c:+r[4]}});
      var lastT=h.length?h[h.length-1].t:0;
      var extra=ch.c.filter(function(x){return x.t>lastT});
      ch.c=h.concat(extra);
      if(!ch.px&&h.length)ch.px=h[h.length-1].c;
    }).catch(function(){hist(i+1)});
  })(0);
  var wsHosts=["wss://fstream.binance.com/public/ws/"];
  function open(){
    if(gen!==bnGen)return;
    var w=new WebSocket(wsHosts[bnHostI%wsHosts.length]+sym.toLowerCase()+"@trade");bnWS=w;
    w.onopen=function(){ch.ok=true};
    w.onmessage=function(e){var d;try{d=JSON.parse(e.data)}catch(x){return}var p=+d.p;if(!(p>0))return;ch.wsAt=ch.tickAt=Date.now();
      if(d.E){var off=ch.wsAt-d.E;if(ch.off===undefined||off<ch.off)ch.off=off;ch.lag=off-ch.off;if(ch.lag>1500&&ch.wsAt-(ch.re||0)>5000){ch.re=ch.wsAt;ch.off=undefined;ch.lag=0;connectBn();return}}
      ch.px=p;candleAdd(ch.c,d.T||Date.now(),p)};
    w.onclose=function(){ch.ok=false;if(gen===bnGen){bnHostI++;setTimeout(open,1000)}};
    w.onerror=function(){try{w.close()}catch(x){}};
  }
  open();
  // запасной вариант: если WebSocket молчит — быстрый опрос цены
  bnPoll=setInterval(function(){
    if(gen!==bnGen||Date.now()-(ch.wsAt||0)<3000)return;
    fetch(hosts[0]+"/fapi/v1/ticker/price?symbol="+sym).then(function(r){return r.json()}).then(function(j){
      if(gen!==bnGen)return;var p=+j.price;if(p>0){ch.px=p;ch.tickAt=Date.now();candleAdd(ch.c,Date.now(),p)}
    }).catch(function(){});
  },600);
}
function mockBin(gen){
  var ch=CH.bn,base=BASEP[coin]||100,t0=Math.floor(Date.now()/CTF)*CTF,q=base,i,arr=[];
  for(i=120;i>=1;i--){var o=q,cc=o*(1+(Math.random()-0.5)*0.004);arr.push({t:t0-i*CTF,o:o,h:Math.max(o,cc)*(1+Math.random()*0.0015),l:Math.min(o,cc)*(1-Math.random()*0.0015),c:cc});q=cc}
  arr.push({t:t0,o:q,h:q,l:q,c:q});ch.c=arr;ch.px=q;ch.ok=true;ch.wsAt=ch.tickAt=Date.now();
  bnTimer=setInterval(function(){if(gen!==bnGen)return;var px=ch.px*(1+(Math.random()-0.5)*0.0006);ch.px=px;ch.wsAt=ch.tickAt=Date.now();candleAdd(ch.c,Date.now(),px)},80);
}
// итог окна: TWAP сейчас против цены-цели (TWAP на старте окна)
function twInfo(){
  var ch=CH.cl;if(!ch.tw.length||!ch.c.length)return null;
  var t0=M?M.openMs:ch.c[ch.c.length-1].t,ptb=null,i;
  for(i=0;i<ch.tw.length;i++){if(ch.tw[i][0]>=t0){if(ch.tw[i][0]<t0+3000)ptb=ch.tw[i][1];break}}
  if(ptb===null)return null;
  var last=ch.tw[ch.tw.length-1][1];
  return{ptb:ptb,last:last,diff:last-ptb,t0:t0};
}
function niceStep(r){var e=Math.pow(10,Math.floor(Math.log(r)/Math.LN10)),f=r/e;return (f<1.5?1:f<3.5?2:f<7.5?5:10)*e}
function fmtP(p,ref){return p.toFixed(ref>=1000?2:(ref>=10?3:(ref>=1?4:5)))}
function drawChart(kind,dt){
  var ch=CH[kind],cv=ch.cv,W=cv.clientWidth,H=cv.clientHeight,dpr=window.devicePixelRatio||1,i;
  if(!W||!H)return;
  if(cv.width!==Math.round(W*dpr)||cv.height!==Math.round(H*dpr)){cv.width=Math.round(W*dpr);cv.height=Math.round(H*dpr)}
  var ctx=cv.getContext("2d");ctx.setTransform(dpr,0,0,dpr,0,0);
  var C=palette();ctx.fillStyle=C.bg;ctx.fillRect(0,0,W,H);
  ctx.font="11px "+FAM;ctx.textBaseline="middle";
  var arr=ch.c;
  if(kind==="cl"){
    // пропуски и прошлое заполняем тусклыми свечами Binance, сдвинутыми на уровень Chainlink
    var have={},fill=[];for(i=0;i<arr.length;i++)have[arr[i].t]=arr[i];
    [CH.bn.spot||[],CH.bn.c].forEach(function(src){
      var off=null,j,x;
      for(j=src.length-1;j>=0;j--){x=src[j];if(have[x.t]&&!have[x.t].f){off=have[x.t].c-x.c;break}}
      if(off===null&&arr.length)return;
      off=off||0;
      for(j=0;j<src.length;j++){x=src[j];if(have[x.t])continue;var y={t:x.t,o:x.o+off,h:x.h+off,l:x.l+off,c:x.c+off,f:1};have[x.t]=y;fill.push(y)}
    });
    arr=fill.concat(arr).sort(function(a,b){return a.t-b.t});
  }
  if(!arr.length){ctx.fillStyle=C.mut;ctx.textAlign="left";ctx.fillText("ждём данные…",10,20);return}
  var AX=72,BH=20,TP=10,slot=ch.slot,plotW=W-AX,plotH=H-BH-TP,lastT=arr[arr.length-1].t;
  ch.xo=Math.max(-plotW*0.7,Math.min(Math.max(0,arr.length*slot-plotW*0.4),ch.xo));
  var xl=function(t){return plotW-3*slot+ch.xo-(lastT-t)/CTF*slot};
  var vis=[];for(i=0;i<arr.length;i++)if(xl(arr[i].t)>-slot)vis.push(arr[i]);
  if(!vis.length)vis.push(arr[arr.length-1]);
  var m=vis.length,lo=1e18,hi=-1e18,tw=kind==="cl"?ch.tw:null,info=kind==="cl"?twInfo():null;
  for(i=0;i<m;i++){if(xl(vis[i].t)>plotW)continue;if(vis[i].l<lo)lo=vis[i].l;if(vis[i].h>hi)hi=vis[i].h}
  if(lo>hi){lo=arr[arr.length-1].l;hi=arr[arr.length-1].h}
  if(tw){var tL=vis[0].t;for(i=0;i<tw.length;i++)if(tw[i][0]>=tL){if(tw[i][1]<lo)lo=tw[i][1];if(tw[i][1]>hi)hi=tw[i][1]}}
  if(ch.px){if(ch.px<lo)lo=ch.px;if(ch.px>hi)hi=ch.px}
  var pd=(hi-lo)*0.12||hi*0.0005;lo-=pd;hi+=pd;
  if(ch.man){ch.y0=ch.my0;ch.y1=ch.my1;ch.have=true}else if(!ch.have){ch.y0=lo;ch.y1=hi;ch.have=true}else{ch.y0=lo;ch.y1=hi}
  var y0=ch.y0,y1=ch.y1,yOf=function(p){return TP+(y1-p)/(y1-y0)*plotH};
  // сетка цен
  var step=niceStep((y1-y0)/5),gp=Math.ceil(y0/step)*step;
  ctx.textAlign="left";
  for(;gp<y1;gp+=step){var gy=yOf(gp);ctx.fillStyle=C.grid;ctx.fillRect(0,gy,plotW,1);ctx.fillStyle=C.mut;ctx.fillText(fmtP(gp,hi),plotW+6,gy)}
  // время
  ctx.textAlign="center";
  for(i=0;i<m;i++){if(vis[i].t%1800000===0){var gx=xl(vis[i].t),d0=new Date(vis[i].t);ctx.fillStyle=C.grid;ctx.fillRect(gx,TP,1,plotH);ctx.fillStyle=C.mut;ctx.fillText(pad(d0.getHours())+":"+pad(d0.getMinutes()),gx,H-BH/2)}}
  // текущее окно (то, что сейчас торгуется на Polymarket)
  var xw=xl(lastT);ctx.fillStyle="rgba(255,255,255,.045)";ctx.fillRect(xw,TP,plotW-xw,plotH);
  // свечи
  var UP=THC.up,DN=THC.dn;
  if(ch.line){
    // линия по ценам закрытия; последняя точка — текущая цена
    ctx.save();ctx.strokeStyle="#3f8fe8";ctx.lineWidth=1.8;ctx.lineJoin="round";
    for(i=1;i<m;i++){
      ctx.globalAlpha=vis[i].f?0.35:1;
      ctx.beginPath();ctx.moveTo(xl(vis[i-1].t)+slot/2,yOf(vis[i-1].c));ctx.lineTo(xl(vis[i].t)+slot/2,yOf(vis[i].c));ctx.stroke();
    }
    ctx.restore();
  }else for(i=0;i<m;i++){
    var k0=vis[i],cx=xl(k0.t)+slot/2,col=k0.c>=k0.o?UP:DN;
    ctx.globalAlpha=k0.f?0.35:1;ctx.fillStyle=col;
    var yh=yOf(k0.h),yl=yOf(k0.l),yo=yOf(k0.o),yc=yOf(k0.c);
    ctx.fillRect(Math.round(cx)-0.5,yh,1,Math.max(1,yl-yh));
    ctx.fillRect(cx-slot*0.34,Math.min(yo,yc),slot*0.68,Math.max(1,Math.abs(yo-yc)));
  }
  ctx.globalAlpha=1;
  // Chainlink: линия TWAP и цена-цель
  if(tw&&tw.length){
    ctx.save();ctx.strokeStyle="#f0c040";ctx.lineWidth=1.5;ctx.beginPath();var s0=false;
    for(i=0;i<tw.length;i++){var xx=xl(tw[i][0]);if(xx<0)continue;var yy=yOf(tw[i][1]);if(!s0||tw[i][0]-tw[i-1][0]>10000){ctx.moveTo(xx,yy);s0=true}else ctx.lineTo(xx,yy)}
    ctx.stroke();
    if(info){
      var pyy=yOf(info.ptb);ctx.setLineDash([2,3]);ctx.strokeStyle="#ff9a2e";ctx.lineWidth=1;ctx.beginPath();ctx.moveTo(xw,pyy);ctx.lineTo(plotW,pyy);ctx.stroke();ctx.setLineDash([]);
      ctx.fillStyle="#ff9a2e";ctx.fillRect(plotW,pyy-8,AX,16);ctx.fillStyle="#1a0f00";ctx.textAlign="left";ctx.fillText("PTB "+fmtP(info.ptb,hi),plotW+4,pyy);
    }
    ctx.restore();
  }
  var curK=arr[arr.length-1];
  if(kind==="bn"){var oy=yOf(curK.o);ctx.save();ctx.setLineDash([2,3]);ctx.strokeStyle="#ff9a2e";ctx.beginPath();ctx.moveTo(xw,oy);ctx.lineTo(plotW,oy);ctx.stroke();ctx.restore()}
  // текущая цена
  if(ch.px){
    var py=yOf(ch.px),upc=ch.px>=curK.o;
    ctx.save();ctx.setLineDash([4,3]);ctx.strokeStyle=upc?UP:DN;ctx.beginPath();ctx.moveTo(0,py);ctx.lineTo(plotW,py);ctx.stroke();ctx.restore();
    ctx.fillStyle=upc?UP:DN;ctx.fillRect(plotW,py-8,AX,16);ctx.fillStyle="#03140c";ctx.textAlign="left";ctx.font="bold 11px "+FAM;ctx.fillText(fmtP(ch.px,hi),plotW+4,py);ctx.font="11px "+FAM;
  }
  // легенда и «кто выигрывает сейчас»
  ctx.textAlign="left";var ly=12;
  if(kind==="cl"){

    if(info){ly+=16;var up2=info.diff>=0;ctx.font="bold 12px "+FAM;ctx.fillStyle=up2?UP:DN;ctx.fillText((up2?"UP ":"DOWN ")+(up2?"+":"-")+Math.abs(info.diff).toFixed(info.last>=100?2:4),8,ly);ctx.font="11px "+FAM}
  }

  // перекрестие
  if(ch.hx!=null&&ch.hx>=0&&ch.hx<plotW&&ch.hy!=null){
    var tt=lastT-((plotW-3*slot+ch.xo-ch.hx)/slot)*CTF,bk=Math.floor(tt/CTF)*CTF,kc=null;
    for(i=0;i<m;i++)if(vis[i].t===bk){kc=vis[i];break}
    ctx.fillStyle="rgba(255,255,255,.25)";ctx.fillRect(ch.hx,TP,1,plotH);ctx.fillRect(0,ch.hy,plotW,1);
    var hp=y1-(ch.hy-TP)/plotH*(y1-y0);ctx.fillStyle="#3a4756";ctx.fillRect(plotW,ch.hy-8,AX,16);ctx.fillStyle="#fff";ctx.textAlign="left";ctx.fillText(fmtP(hp,hi),plotW+4,ch.hy);
    if(kc){var dd=new Date(kc.t);ctx.fillStyle=C.tx;ctx.fillText(pad(dd.getHours())+":"+pad(dd.getMinutes())+"  O "+fmtP(kc.o,hi)+"  H "+fmtP(kc.h,hi)+"  L "+fmtP(kc.l,hi)+"  C "+fmtP(kc.c,hi),8,ly+16)}
  }
}
["cl","bn"].forEach(function(k2){
  var ch=CH[k2],c=ch.cv,AXW=72,BHH=20,TPP=10,d=null;
  function zone(e){var W=c.clientWidth,H=c.clientHeight;return e.offsetX>=W-AXW?"price":(e.offsetY>=H-BHH?"time":"plot")}
  function toMan(){if(!ch.man){ch.man=true;ch.my0=ch.y0;ch.my1=ch.y1}}
  function reset(){ch.man=false;ch.xo=0;ch.slot=CSLOT;ch.have=false}
  el(k2==="cl"?"rsCl":"rsBn").onclick=reset;
  var lb=el(k2==="cl"?"lnCl":"lnBn");
  try{ch.line=localStorage.getItem("chLine_"+k2)==="1"}catch(e){}
  function showLn(){lb.textContent=ch.line?"свечи":"линия"}
  lb.onclick=function(){ch.line=!ch.line;try{localStorage.setItem("chLine_"+k2,ch.line?"1":"0")}catch(e){}showLn()};
  showLn();
  c.addEventListener("dblclick",reset);
  c.addEventListener("pointerdown",function(e){
    if(e.button!==0||!ch.have)return;
    c.setPointerCapture(e.pointerId);
    d={z:zone(e),x:e.clientX,y:e.clientY,xo:ch.xo,slot:ch.slot,y0:ch.y0,y1:ch.y1,v:false};
  });
  c.addEventListener("pointermove",function(e){
    ch.hx=e.offsetX;ch.hy=e.offsetY;
    if(!d){var z=zone(e);c.style.cursor=z==="price"?"ns-resize":(z==="time"?"ew-resize":"crosshair");return}
    var dx=e.clientX-d.x,dy=e.clientY-d.y,plotH=Math.max(50,c.clientHeight-BHH-TPP);
    if(d.z==="price"){toMan();var f=Math.exp(dy/150),mid=(d.y0+d.y1)/2,half=(d.y1-d.y0)/2*f;ch.my0=mid-half;ch.my1=mid+half}
    else if(d.z==="time"){ch.slot=Math.max(3,Math.min(40,d.slot*Math.exp(dx/200)))}
    else{
      ch.xo=d.xo+dx;
      if(d.v||Math.abs(dy)>4){d.v=true;toMan();var sh=dy/plotH*(d.y1-d.y0);ch.my0=d.y0+sh;ch.my1=d.y1+sh}
    }
  });
  var end=function(){d=null};
  c.addEventListener("pointerup",end);c.addEventListener("pointercancel",end);
  c.addEventListener("mouseleave",function(){ch.hx=null;ch.hy=null});
  c.addEventListener("wheel",function(e){
    e.preventDefault();
    if(zone(e)==="price"&&ch.have){
      toMan();var f=e.deltaY>0?1.12:0.89,p=ch.y1-(e.offsetY-TPP)/Math.max(50,c.clientHeight-BHH-TPP)*(ch.y1-ch.y0);
      ch.my0=p-(p-ch.my0)*f;ch.my1=p+(ch.my1-p)*f;
    }else ch.slot=Math.max(3,Math.min(40,ch.slot*(e.deltaY>0?0.9:1.1)));
  },{passive:false});
});
function ageMs(ms){return ms<1000?Math.round(ms)+" мс":(ms/1000).toFixed(1)+" с"}
function chartUI(){
  var a=CH.cl,b=CH.bn,now=Date.now(),info=twInfo(),h="",st=a.st;
  el("clT").textContent="Chainlink "+coin;
  el("bnT").textContent="Binance "+coin+" фьюч";
  if(a.px)h='<b>'+fmtP(a.px,a.px)+'</b> ';
  if(info){var u=info.diff>=0;h+='<span class="'+(u?'pos':'neg')+'">'+(u?'+':'')+info.diff.toFixed(info.last>=100?2:4)+' → '+(u?'UP':'DOWN')+'</span> '}
  h+=(st&&st.ok)?'<span class="pos" title="'+esc(st.mode)+'">●</span>':'<span class="neg">● '+esc((st&&st.err)||"нет данных")+'</span>';
  if(st&&st.ok)h+=' <span class="mut">'+esc(st.mode)+(st.lag==null?'':' · '+(st.lag/1000).toFixed(1)+' с')+'</span>';
  el("clS").innerHTML=h;
  var bs="";
  if(b.px)bs='<b>'+fmtP(b.px,b.px)+'</b> ';
  if(b.lag>200)bs+='<span class="neg">отстаёт '+Math.round(b.lag)+' мс</span> ';
  bs+=(b.ok&&now-b.wsAt<3000)?'<span class="pos">●</span>':'<span class="neg">● нет связи</span>';
  el("bnS").innerHTML=bs;
}

// ───── шапка и лента (редко, 4 раза в секунду) ─────
function ui(){
  var now=Date.now()+skew,i,t,C=palette();
  if(M){
    var left=Math.max(0,Math.round((M.closeMs-now)/1000));
    var pct=(BIN&&BIN.px&&BIN.open)?(BIN.px/BIN.open-1)*100:null;
    el("head").innerHTML='<b>'+esc(M.title)+'</b>'+
      (function(){var stt=NAV?NAV.state:'live',pn=NAV&&NAV.pinned,ls=Math.max(0,Math.round((M.openMs-now)/1000));var tg=stt==='closed'?'<b class="neg">ОКНО ЗАКРЫТО</b> · ждём резолв':(stt==='future'?'<b class="upl">БУДУЩЕЕ ОКНО</b> · старт через <b>'+Math.floor(ls/60)+':'+pad(ls%60)+'</b>':'до конца <b>'+Math.floor(left/60)+':'+pad(left%60)+'</b>');return '<span>'+tg+(pn?' <span class="mut">(выбрано вручную, «авто» — вернуться)</span>':'')+'</span>'})()+
      '<span>Binance '+esc(M.coin)+' <b>'+(BIN&&BIN.px?fmt(BIN.px,BIN.px<10?4:2):'—')+'</b>'+(pct===null?'':' <b class="'+(pct>=0?'pos':'neg')+'">'+(pct>=0?'+':'')+fmt(pct,3)+'%</b> <span class="mut">от открытия окна</span>')+'</span>';
  }
  var vv={Up:[0,0],Down:[0,0]};
  for(i=0;i<tape.length;i++){t=tape[i];if(now-t.t<=60000)vv[t.tok][t.side==="BUY"?0:1]+=t.px*t.sz}
  if(false){
    tapeDirty=false;var th="",mx=1,rows=Math.min(tape.length,160);
    for(i=0;i<rows;i++)if(tape[i].sz>mx)mx=tape[i].sz;
    for(i=0;i<rows;i++){t=tape[i];var u=t.px*t.sz,bg=u>=100?"big2":(u>=25?"big1":""),w=Math.max(3,Math.min(100,Math.sqrt(t.sz/mx)*100)),cc=t.side==="BUY"?C.buy:C.sell;
      th+='<div class="tr '+bg+'"><i class="bar" style="width:'+w.toFixed(0)+'%;background:rgba('+cc+',.30)"></i><span class="t">'+hms(t.t)+'</span><span class="chip '+t.tok+'">'+t.tok+'</span><span class="'+(t.side==="BUY"?"buy":"sell")+'">'+(t.side==="BUY"?"КУП":"ПРОД")+'</span><span class="px">'+Math.round(t.px*100)+'¢</span><span class="sz">'+k(t.sz)+(t.n>1?'<small>×'+t.n+'</small>':'')+'</span><span class="usd">$'+k(u)+'</span></div>'}
    el("tape").innerHTML=th||'<div class="note">Сделок в этом окне пока нет'+((FEED&&!FEED.ws)?' (лента Polymarket не подключена)':'')+'</div>';
  }
  var pg=(PING_C!==null?" · пинг "+PING_C:"")+" · заявка: лимит "+(LIVE.limMs==null?"—":LIVE.limMs)+" · рынок "+(LIVE.mktMs==null?"—":LIVE.mktMs)+" мс";
  ["Up","Down"].forEach(function(tk2){var v=V[tk2];if(v.have)el(tk2==="Up"?"upsum":"dnsum").textContent="спред "+(v.ba-v.bb)+"¢ · "+(PING_C===null?"—":PING_C)+" мс"});
  if(FEED)el("stat").textContent="стакан: "+(DB.active?"напрямую":"через сервер")+" · фризов "+FRZ+" · сервер тупит "+(FEED.lag||0)+" мс · "+(FEED.mps||0)+" сообщ/с · "+Math.round(FPS)+" кадр/с · задержка данных "+Math.round(LAG)+" мс · Polymarket: "+(FEED.ws?"подключено"+(FEED.last!==null?" ("+FEED.last+"с назад)":""):"нет связи")+" · лента "+rateG.toFixed(1)+" сд/с · пинг: вы→сервер "+(PING_C===null?"—":PING_C)+" мс, сервер→Polymarket "+(FEED.ping==null?"—":FEED.ping)+" мс"+(LIVE.ordMs?", последний ордер "+LIVE.ordMs+" мс (лимит "+(LIVE.limMs==null?"—":LIVE.limMs)+", рынок "+(LIVE.mktMs==null?"—":LIVE.mktMs)+")":"")+" · бумага: "+money(PAPER.real);
  footUI();finUI();chartUI();
  if(M&&el("tmr")){var sx=NAV?NAV.state:"live",ms=(sx==="future"?M.openMs:M.closeMs)-now,sc=Math.max(0,Math.round(ms/1000)),tm=el("tmr");
    tm.textContent=sx==="closed"?"резолв…":Math.floor(sc/60)+":"+pad(sc%60);
    el("tmrL").textContent=sx==="future"?"до старта":(NAV&&NAV.pinned&&sx==="live"?"до конца (вручную)":"до конца");
    tm.className=sx==="live"&&sc<=30?"neg":""}
}

// ───── раскладка как в Tiger: стаканы слева, графики справа друг над другом; границы двигаются мышкой ─────
(function(){
  var root=document.documentElement.style,main=el("main"),box=el("charts"),R=EMB?0.66:0.6,RH2=0.5,BB=0.5;
  try{var z=JSON.parse(localStorage.getItem(EMB?"layout3e":"layout3")||"{}");if(z.r>=0.25&&z.r<=0.8)R=z.r;if(z.h>=0.15&&z.h<=0.85)RH2=z.h;if(z.b>=0.2&&z.b<=0.8)BB=z.b}catch(e){}
  function apply(){root.setProperty("--la",(R*10).toFixed(2)+"fr");root.setProperty("--ra",((1-R)*10).toFixed(2)+"fr");root.setProperty("--ba",(BB*10).toFixed(2)+"fr");root.setProperty("--bb",((1-BB)*10).toFixed(2)+"fr");root.setProperty("--c1",(RH2*10).toFixed(2));root.setProperty("--c2",((1-RH2)*10).toFixed(2))}
  function keep(){try{localStorage.setItem(EMB?"layout3e":"layout3",JSON.stringify({r:R,h:RH2,b:BB}))}catch(e){}}
  function drag(h,move){
    h.addEventListener("pointerdown",function(e){
      e.preventDefault();h.setPointerCapture(e.pointerId);h.classList.add("drag");
      var mv=function(ev){move(ev)};
      var up=function(){h.classList.remove("drag");h.removeEventListener("pointermove",mv);h.removeEventListener("pointerup",up);keep()};
      h.addEventListener("pointermove",mv);h.addEventListener("pointerup",up);
    });
  }
  drag(el("vsp"),function(ev){var b=main.getBoundingClientRect();R=Math.max(0.25,Math.min(0.8,(ev.clientX-b.left)/b.width));apply()});
  drag(el("rsz"),function(ev){var b=box.getBoundingClientRect();RH2=Math.max(0.15,Math.min(0.85,(ev.clientY-b.top)/b.height));apply()});
  drag(el("vsp2"),function(ev){var b=el("main").querySelector(".grid").getBoundingClientRect(),mn=Math.min(0.45,(EMB?200:300)/b.width);BB=Math.max(mn,Math.min(1-mn,(ev.clientX-b.left)/b.width));apply()});
  el("vsp").ondblclick=el("rsz").ondblclick=el("vsp2").ondblclick=function(){R=EMB?0.66:0.6;RH2=0.5;BB=0.5;apply();keep()};
  apply();
})();
(function(){
  var top=document.querySelector(".top"),mk=function(id,cls){var d=document.createElement("div");d.id=id;if(cls)d.className=cls;return d};
  var bar=mk("bar"),mid=mk("kpi"),right=mk("acts"),menu=mk("menu");
  top.parentNode.insertBefore(bar,top);document.body.appendChild(menu);bar.appendChild(mid);bar.appendChild(right); // сначала в документ, иначе el() не находит
  var k1=mk("kFin","kpi"),k2=mk("kDep","kpi"),k3=mk("kTime","kpi");
  k1.innerHTML='<small id="kFinL" style="cursor:pointer" title="клик два раза подряд — обнулить финрез">финрез ⟲</small>';k1.appendChild(el("fTot"));k1.firstChild.onclick=function(){el("finReset").onclick()};
  k2.innerHTML="<small>деп</small>";k2.appendChild(el("bal"));
  k3.innerHTML='<small id="tmrL">до конца</small><b id="tmr">—</b>';
  mid.appendChild(k1);mid.appendChild(k2);mid.appendChild(k3);
  ["bPrev","bLive","bNext","bReal"].forEach(function(i){right.appendChild(el(i))});
  var cl=document.createElement("label");cl.className="chase";cl.title="ЛКМ по аскам не бьёт по рынку, а ставит лимитку в спред и переставляет, пока не нальют";
  cl.innerHTML='<input type="checkbox" id="chk"> в спред';right.appendChild(cl);
  var sync=function(){el("chk").checked=chaseOn();};sync();window.addEventListener("storage",sync);
  el("chk").onchange=function(){try{localStorage.setItem("chase1",this.checked?"1":"0")}catch(e){}this.blur()};
  var al=document.createElement("label");al.className="chase";al.title="При входе в позицию сам ставит тейк и стоп: на сколько центов выше / ниже цены входа. 0 = не ставить этот уровень";
  al.innerHTML='<input type="checkbox" id="atk"> авто ТП<input type="number" id="atp" min="0" max="98" step="1"> СЛ<input type="number" id="asl" min="0" max="98" step="1">';
  right.appendChild(al);
  el("atk").checked=AUTO.on;el("atp").value=AUTO.tp;el("asl").value=AUTO.sl;
  el("atk").onchange=function(){AUTO.on=this.checked;if(AUTO.on)autoMark();autoSave();this.blur()};
  el("atp").oninput=function(){AUTO.tp=Math.max(0,Number(this.value)||0);autoSave()};
  el("asl").oninput=function(){AUTO.sl=Math.max(0,Number(this.value)||0);autoSave()};
  
  var gear=document.createElement("button");gear.className="btn";gear.textContent="⚙";right.appendChild(gear);
  el("bPrev").textContent="◀";el("bNext").textContent="▶";
  bar.appendChild(el("coins"));bar.appendChild(el("wins"));bar.appendChild(mid);bar.appendChild(right);
  [].slice.call(top.children).forEach(function(n){if(!n.classList.contains("sp"))menu.appendChild(n)});
  menu.appendChild(el("fin"));menu.appendChild(el("head"));
  top.style.display="none";document.querySelector(".info").style.display="none";
  gear.onclick=function(e){e.stopPropagation();menu.classList.toggle("show")};
  document.addEventListener("pointerdown",function(e){if(!menu.contains(e.target)&&e.target!==gear)menu.classList.remove("show")},true);
})();
logLine("— открыта версия v21"+(EMB?" (половина "+coin+")":""));
function updDirect(){var b=el("bDirect");b.textContent="прямой стакан: "+(DB.on?"вкл":"выкл");b.className="btn"+(DB.on?" on":"")}
el("bDirect").onclick=function(){DB.on=!DB.on;try{localStorage.setItem("direct1",DB.on?"1":"0")}catch(e){}updDirect();connect()};updDirect();
// ───── риск, таймер, скрытие, очистка статы ─────
(function(){
  function get(k,d){try{var v=localStorage.getItem(k);return v===null?d:v}catch(e){return d}}
  function set(k,v){try{localStorage.setItem(k,v)}catch(e){}}
  var R={loss:3,min:120,until:0},HIDE=get("hide1","0")==="1",fired={},STS=Number(get("ststart1","0"))||0,armClr=0;
  function until(){return REAL?R.until:Number(get("riskP","0"))||0}
  function blocked(){var l=until()-Date.now();if(l<=0)return false;toast("⛔ Торговля закрыта ещё "+Math.ceil(l/60000)+" мин");beep("err");return true}
  function opens(t,side){var S=PS(),n=S?S.pos[t].n:0;return side==="BUY"?n>=0:n<=0}

  var oLive=applyLive;applyLive=function(j){if(j.risk)R=j.risk;oLive(j)};
  var oFill=applyFill;applyFill=function(S,tok,side,p,n,kind){
    var a=S.pos[tok].rlp||0,b=S.rl[tok];oFill(S,tok,side,p,n,kind);
    var real=S.rl[tok]-b,total=a+real;
    if(R.loss>0&&real<0&&total<=-R.loss+1e-9&&Date.now()>=Number(get("riskP","0"))){
      set("riskP",Date.now()+R.min*60000);
      toast("СТОП ПО РИСКУ (бумага): "+money(total));beep("sl");
      setTimeout(function(){for(var k0 in PAPER.keys){var q=PAPER.keys[k0];q.orders=(q.orders||[]).filter(function(o){return o.side!=="BUY"});q.pend=[]}psave()},0);
    }
  };
  var oM=mktOrder;mktOrder=function(t,side,n){if(!REAL&&opens(t,side)&&blocked())return 0;return oM(t,side,n)};
  var oL=placeLimit;placeLimit=function(t,side,q,n){if(!REAL&&opens(t,side)&&blocked())return;oL(t,side,q,n)};
  var oP=setPend;setPend=function(t,q){if(!REAL&&blocked())return;oP(t,q)};
  var oC=chaseBuy;chaseBuy=function(t,n){if(!REAL&&blocked())return;oC(t,n)};

  var css=document.createElement("style");
  css.textContent="body.hidepnl #fTot,body.hidepnl #bal,body.hidepnl #fReal,body.hidepnl #fUn,body.hidepnl #fStat,body.hidepnl #stInfo,body.hidepnl #stC,body.hidepnl #stat{filter:blur(9px)}#riskBar{display:none;position:fixed;left:50%;top:66px;transform:translateX(-50%);z-index:12;background:#e0314b;color:#fff;border-radius:8px;padding:6px 14px;font-weight:700;pointer-events:none;white-space:nowrap}#rk{width:100%;order:97}#rk input[type=text]{width:56px;background:var(--bg);color:var(--tx);border:1px solid var(--line);border-radius:4px;padding:2px 5px;font:inherit}body.flash{box-shadow:inset 0 0 0 6px #e0b341}";
  document.head.appendChild(css);
  var bar=document.createElement("div");bar.id="riskBar";document.body.appendChild(bar);
  var box=document.createElement("div");box.id="rk";
  box.innerHTML='<div class="frow">Блок при минусе $<input type="text" id="rkLoss"> на <input type="text" id="rkMin"> мин <span class="mut">(0 = выкл)</span></div><div class="frow"><label><input type="checkbox" id="tmOn"> сигнал, когда до конца окна</label> <input type="text" id="tmSec"> сек <span class="mut">(можно 60,10)</span></div>';
  el("menu").appendChild(box);
  el("tmOn").checked=get("tmOn","0")==="1";el("tmSec").value=get("tmSec","60");
  el("tmOn").onchange=function(){set("tmOn",this.checked?"1":"0");beep("in")};
  el("tmSec").onchange=function(){set("tmSec",this.value)};
  el("rkLoss").onchange=el("rkMin").onchange=function(){
    var loss=Number(el("rkLoss").value.replace(",",".")),min=Number(el("rkMin").value);
    if(until()>Date.now()){toast("Во время блокировки настройки не меняются");return}
    rpost("/api/risk",{loss:loss,min:min},function(r){if(r.ok){R.loss=loss;R.min=min;toast("Риск сохранён")}else toast("⛔ "+r.err)});
  };

  var eye=document.createElement("button");eye.className="btn";eye.title="скрыть деп и финрез";el("acts").appendChild(eye);
  function showEye(){eye.textContent=HIDE?"🙈":"👁";document.body.classList.toggle("hidepnl",HIDE)}
  eye.onclick=function(){HIDE=!HIDE;set("hide1",HIDE?"1":"0");showEye()};showEye();
  var oFoot=footUI;footUI=function(){oFoot();if(HIDE)["posUp","posDown"].forEach(function(i){el(i).innerHTML=el(i).innerHTML.replace(/[+-]\$[\d.]+/g,"•••")})};

  var oStats=drawStats;drawStats=function(){var all=RH1;RH1=all.filter(function(x){return x.t>=STS});oStats();RH1=all};
  var clr=document.createElement("button");clr.className="btn";clr.textContent="🗑 очистить";
  el("stX").parentNode.insertBefore(clr,el("stX"));
  clr.onclick=function(){
    if(Date.now()>armClr){armClr=Date.now()+3000;toast("Нажми ещё раз, чтобы очистить "+(stReal?"реал":"бумагу"));return}
    armClr=0;
    if(stReal){STS=RSTART=Date.now();set("ststart1",STS);set("rstart1",RSTART);LIVE.real=0;if(typeof LIVE.eq==="number"){EQ0=LIVE.eq;set("eq0",EQ0)}}
    else{PAPER.log=[];PAPER.real=0;jDirty=true;psave()}
    drawStats();toast("Очищено");
  };

  setInterval(function(){
    ["rkLoss","rkMin"].forEach(function(i){var e=el(i);if(document.activeElement!==e)e.value=i==="rkLoss"?R.loss:R.min});
    var l=Math.ceil((until()-Date.now())/1000);
    bar.style.display=l>0?"block":"none";
    if(l>0)bar.textContent="⛔ СТОП по риску: "+Math.floor(l/60)+":"+pad(l%60);
    if(!el("tmOn").checked||!M||!NAV||NAV.state!=="live"||EMB===2)return;
    var left=Math.ceil((M.closeMs-(Date.now()+skew))/1000);
    el("tmSec").value.split(",").forEach(function(x){
      var sec=Number(x),key=M.slug+"|"+sec;
      if(!(sec>0)||fired[key]||left>sec||left<=Math.max(0,sec-5))return;
      fired[key]=1;beep("tp");toast("⏰ До конца окна "+sec+" сек");
      document.body.classList.add("flash");setTimeout(function(){document.body.classList.remove("flash")},1500);
    });
  },250);
})();
var THC={up:"#24c87d",dn:"#f05064"};
// ───── оформление: темы и мягкое оформление (только внешний вид) ─────
(function(){
  // ui: фон, панель, рамка, текст, приглушённый, акцент | cv: цвета стакана | buy/sell: r,g,b
  function mk(name,light,ui,cv,buy,sell,up,dn){return{name:name,light:light,ui:ui,cv:cv,buy:buy,sell:sell,up:up,dn:dn}}
  var T={
    term:mk("Терминал",false,["#181818","#262626","#3a3a3a","#e6e6e6","#9a9a9a","#1a9be0"],["#ffffff","#fde0e0","#f3a5b9","#9dff9d","#93bd93","#ffffff","#f5a000"],"60,170,70","225,50,70","#3cc45a","#ff4d4d"),
    graph:mk("Графит",false,["#111317","#181b21","#282d36","#dce0e6","#858d9a","#5b8def"],["#15181d","#201a1e","#3a272d","#172029","#24384a","#15181d","#3a4350"],"88,157,214","214,96,108","#3fbf8f","#e0646f"),
    night:mk("Полночь",false,["#0b1020","#121a2e","#222d49","#d8e0f5","#7f8bad","#7c83f7"],["#0e1527","#1d1830","#35254a","#111f38","#1d3763","#0e1527","#31406a"],"96,165,250","240,110,150","#34d3b0","#f2708f"),
    black:mk("Чёрная",false,["#000000","#0a0a0b","#1f1f23","#d4d4d8","#77777f","#3b82f6"],["#000000","#14090b","#2b1216","#07101a","#10263d","#000000","#2a2d33"],"70,150,225","225,75,90","#22c583","#ef5565"),
    forest:mk("Лес",false,["#0f1613","#15201c","#24342d","#d9e4dc","#80958a","#3f9d78"],["#121b18","#221c1b","#3a2a27","#13251f","#1f4236","#121b18","#33483f"],"82,183,136","212,122,98","#52b788","#d47a62"),
    paper:mk("Бумага",true,["#f3efe7","#fbf8f2","#e2dbcd","#2f2a22","#857c6c","#3b6fb6"],["#fbf8f2","#f6e3de","#eec6bd","#e2ecf3","#c3d8ea","#fbf8f2","#cfc6b4"],"52,118,176","188,72,72","#2e8b62","#c2504e"),
    classic:mk("Классика",false,null,null,null,null,"#24c87d","#f05064")
  };
  var id="term";try{id=localStorage.getItem("th30")||"term"}catch(e){}
  if(!T[id])id="term";
  var NAMES=["--bg","--panel","--line","--tx","--mut","--acc"],base=palette,cache={};
  palette=function(){
    var C=base(),t=T[id];
    if(!t.ui||pal==="cs")return C; // «как на скрине» остаётся своей палитрой
    var key=id+"|"+pal;if(cache[key])return cache[key];
    var o={},k;for(k in C)o[k]=C[k];
    var c=t.cv;o.bg=c[0];o.askBand=c[1];o.askBest=c[2];o.bidBand=c[3];o.bidBest=c[4];o.spr=c[5];o.bar=c[6];
    o.tx=t.ui[3];o.mut=t.ui[4];o.sizeT=t.ui[3];o.priceT=t.ui[3];
    if(pal==="tiger"){o.buy=t.buy;o.sell=t.sell;o.pbuy="rgba("+t.buy+",.6)";o.psell="rgba("+t.sell+",.6)"}
    if(id==="term"){o.tx=o.sizeT=o.priceT="#000";o.mut="#333";o.grid="rgba(0,0,0,.05)";o.grid2="rgba(0,0,0,.35)";o.lab="0,0,0";o.bar1="#f59000";o.bar2="#ee7600";o.bst=["#2e8b34","#c0283f"];o.btx=["#000","#000"];o.ltBg="#8f8f8f";o.ltTx="#000";o.hov="rgba(0,0,0,.10)";o.sp="#888"}
    return cache[key]=o;
  };
  var css=document.createElement("style");
  css.textContent=
    "body{letter-spacing:.01em}"+
    "#bar,.box,#sigBar,#menu,#help,#stats{box-shadow:0 1px 2px rgba(0,0,0,.18),0 6px 18px rgba(0,0,0,.14)}"+
    "#bar,.box{border-radius:14px}#sigBar{border-radius:12px!important;line-height:1.6}"+
    ".btn,.chp{transition:background-color .15s,border-color .15s,color .15s,transform .05s}"+
    ".btn{border-radius:8px}.chp{border-radius:7px}.btn:hover,.chp:hover{border-color:var(--acc)}.btn:active,.chp:active{transform:translateY(1px)}"+
    ".btn.on:hover{filter:brightness(1.08)}"+
    ".box h3{font-family:system-ui,-apple-system,Segoe UI,sans-serif;letter-spacing:.02em}"+
    "#srcBar>span{border-radius:10px!important;background:var(--panel)}"+
    "::-webkit-scrollbar{width:8px;height:8px}::-webkit-scrollbar-thumb{background:var(--line);border-radius:8px}::-webkit-scrollbar-track{background:transparent}"+
    "#thPop{display:none;position:fixed;top:66px;right:8px;z-index:13;padding:8px;gap:4px;flex-direction:column;min-width:150px;background:var(--panel);border:1px solid var(--line);border-radius:12px;box-shadow:0 12px 40px rgba(0,0,0,.45)}"+
    "#thPop.show{display:flex}#thPop button{display:flex;gap:8px;align-items:center}#thPop i{width:14px;height:14px;border-radius:50%;border:1px solid var(--line);flex:none}";
  document.head.appendChild(css);
  var pop=document.createElement("div");pop.id="thPop";document.body.appendChild(pop);
  var open=document.createElement("button");open.className="btn";open.textContent="🎨";open.title="темы";el("acts").appendChild(open);
  var items={};
  Object.keys(T).forEach(function(k){
    var b=document.createElement("button"),dot=document.createElement("i");
    dot.style.background=T[k].ui?"linear-gradient(135deg,"+T[k].ui[0]+" 50%,"+T[k].ui[5]+" 50%)":"linear-gradient(135deg,#090d13 50%,#3f8fe8 50%)";
    b.appendChild(dot);b.appendChild(document.createTextNode(T[k].name));
    b.onclick=function(){set(k)};pop.appendChild(b);items[k]=b;
  });
  function apply(){
    var t=T[id],r=document.documentElement,i;
    r.classList.toggle("light",t.light);
    for(i=0;i<NAMES.length;i++){if(t.ui)r.style.setProperty(NAMES[i],t.ui[i]);else r.style.removeProperty(NAMES[i])}
    ["--pos","--upc","--neg"].forEach(function(n){if(t.ui)r.style.setProperty(n,n==="--neg"?t.dn:t.up);else r.style.removeProperty(n)});
    THC.up=id==="term"?"#0a8fe0":t.up;THC.dn=id==="term"?"#b00d0d":t.dn;
    document.body.classList.toggle("term",id==="term");
    for(var k in items)items[k].className="btn"+(k===id?" on":"");
    applyPal();tapeDirty=true;
  }
  function set(k){id=k;try{localStorage.setItem("th30",k)}catch(e){}save();apply()}
  open.onclick=function(e){e.stopPropagation();pop.classList.toggle("show")};
  document.addEventListener("pointerdown",function(e){if(!pop.contains(e.target)&&e.target!==open)pop.classList.remove("show")},true);
  el("theme").onclick=function(){set(T[id].light?"graph":"paper")};
  window.addEventListener("storage",function(e){if(e.key==="th30"&&T[e.newValue]){id=e.newValue;apply()}}); // режим двух монет
  apply();
})();
// ───── удобство: полоска окна, карточка позиции, крупные кнопки (только внешний вид) ─────
(function(){
  var c=document.createElement("style"),B="body:not(.embed) ";
  c.textContent=
    B+"#bar{position:relative;height:66px;overflow:visible}"+B+"#tmr{font-size:30px;line-height:1.05}"+
    "#winBar{position:absolute;left:14px;right:14px;bottom:4px;height:4px;border-radius:4px;background:var(--line);overflow:hidden}"+
    "#winBar i{display:block;height:100%;width:0;background:var(--acc);transition:width .25s linear}#winBar.hot i{background:var(--neg)}"+
    B+".foot{height:88px;padding:4px 6px}"+B+".foot .frow{margin:2px 0}"+
    B+".foot .chp{padding:2px 3px;font-size:11px;flex:1 1 0;text-align:center;white-space:nowrap}"+B+".foot input{font-size:11px;padding:1px 4px;width:46px;flex:none}"+
    B+".foot .frow:first-child{flex-wrap:nowrap;gap:3px}"+B+".foot .frow:first-child>div,"+B+".foot .frow:first-child>span:not(.chp):not(.mut){display:contents}"+B+".foot .frow:first-child .mut{display:none}"+
    B+"#posUp,"+B+"#posDown{height:16px;line-height:16px}"+
    B+".foot .frow:last-child .btn{padding:1px 8px;font-size:11px}";
  document.head.appendChild(c);
  var wb=document.createElement("div");wb.id="winBar";wb.innerHTML="<i></i>";el("bar").appendChild(wb);
  setInterval(function(){
    var f=0,left=0;
    if(M&&NAV&&NAV.state==="live"){left=M.closeMs-(Date.now()+skew);f=Math.max(0,Math.min(1,left/(M.closeMs-M.openMs)))}
    wb.firstChild.style.width=(f*100)+"%";wb.className=f>0&&left<=30000?"hot":"";
  },200);
  var oFoot=footUI;footUI=function(){
    oFoot();
    if(EMB)return;
    var S=PS();if(!S)return;
    ["Up","Down"].forEach(function(t){
      var box=el("pos"+t),p=S.pos[t],v=V[t],rl=S.rl[t],i,no=0,hide=box.innerHTML.indexOf("•••")>=0;
      for(i=0;i<S.orders.length;i++)if(S.orders[i].tok===t)no++;
      var m=function(x){return hide?"•••":money(x)},lim=no?" · лимиток "+no:"",h;
      if(!p.n)h='<span class="mut">нет позы · реал '+m(rl)+lim+'</span>';
      else{
        var mk=v.have?(p.n>0?v.bb:v.ba):p.avg,un=p.n*(mk-p.avg)/100;
        h='<b>'+(p.n>0?"+":"")+Math.round(p.n)+' шт</b> @'+p.avg.toFixed(1)+'¢ <b class="'+(un>=0?"pos":"neg")+'">'+m(un)+'</b>'+(p.rlp?' · ТВХ '+beOf(p).toFixed(1)+'¢':"")+'<span class="mut"> · итого '+m(un+rl)+lim+'</span>';
      }
      box.innerHTML=h;
    });
  };
  setTimeout(function(){window.dispatchEvent(new Event("resize"))},50);
})();
// ───── «вряд ли вернётся»: насколько часто свеча возвращалась, уйдя так же далеко (только подсказка, ничего не покупает) ─────
(function(){
  var SP={cl:[],bn:[]},spKey="",DAYS=3,LIM=20,BELL=true,rung={},H=null,hKey="",hAt=0,busy=false,R=[],sigNow=null,oAt=0,OPEN={},rAt=0;
  try{LIM=Math.max(1,Math.min(50,Number(localStorage.getItem("ret32"))||20));BELL=localStorage.getItem("retBell")!=="0"}catch(e){}
  // плашки над стаканами нет: настройки сигнала живут в меню ⚙, на экране только подсветка стакана
  var row=document.createElement("div");row.className="frow";row.style.cssText="width:100%;order:96";
  row.innerHTML='<span>Подсветка стакана, порог</span><button class="btn sm" id="retDn">−</button><button class="btn sm" id="retLim" title="нажми, чтобы вписать своё число" style="min-width:74px"></button><button class="btn sm" id="retUp">+</button><button class="btn sm" id="retBell" title="звук сигнала"></button>';
  el("menu").appendChild(row);
  function limTxt(){el("retLim").textContent=LIM+" из 100";el("retBell").textContent=BELL?"🔔":"🔕"}
  function setLim(n){LIM=Math.max(1,Math.min(50,Math.round(n)||LIM));try{localStorage.setItem("ret32",String(LIM))}catch(e){}rung={};limTxt()}
  el("retDn").onclick=function(){this.blur();setLim(LIM-(LIM>5?5:1))};
  el("retUp").onclick=function(){this.blur();setLim(LIM<5?LIM+1:LIM+5)};
  el("retLim").onclick=function(){this.blur();var v=prompt("Свечиться, когда из 100 вернулись не больше (1-50):",LIM);if(v!==null)setLim(Number(v))};
  // звук: вверх три ноты выше, вниз ниже
  function chime(side){
    if(!BELL||!SND)return;
    try{
      AC=AC||new (window.AudioContext||window.webkitAudioContext)();if(AC.state==="suspended")AC.resume();
      (side==="Up"?[660,880,1320]:[880,660,440]).forEach(function(f,i){
        var o=AC.createOscillator(),g=AC.createGain(),t=AC.currentTime+i*0.12;
        o.type="sine";o.frequency.value=f;g.gain.setValueAtTime(0.0001,t);g.gain.exponentialRampToValueAtTime(0.25,t+0.02);g.gain.exponentialRampToValueAtTime(0.0001,t+0.2);
        o.connect(g);g.connect(AC.destination);o.start(t);o.stop(t+0.22);
      });
    }catch(e){}
  }
  el("retBell").onclick=function(){this.blur();BELL=!BELL;try{localStorage.setItem("retBell",BELL?"1":"0")}catch(e){}limTxt();if(BELL)chime("Up")};
  var gc=document.createElement("style");
  gc.textContent=".box.glow{position:relative;border-color:#2ee58f!important;box-shadow:0 0 0 1px #2ee58f,0 0 22px rgba(46,229,143,.45)!important}"+
    ".box.glow::after{content:'';position:absolute;inset:0;border-radius:inherit;pointer-events:none;box-shadow:inset 0 0 55px rgba(46,229,143,.28);animation:glowp 1.6s ease-in-out infinite}"+
    "@keyframes glowp{50%{opacity:.55}}";
  document.head.appendChild(gc);
  function glow(side){
    ["Up","Down"].forEach(function(t){el(t==="Up"?"cUp":"cDn").parentNode.classList.toggle("glow",t===side)});
    if(side&&M&&!rung[M.slug+side]){rung[M.slug+side]=1;chime(side)} // один раз за окно на сторону
  }
  limTxt();

  function get(sym,extra){return fetch("https://fapi.binance.com/fapi/v1/klines?symbol="+sym+"&interval=1m"+extra).then(function(r){return r.json()}).then(function(a){if(!Array.isArray(a))throw new Error("нет свечей");return a})}
  // насколько резво ходит цена: средний ход за минуту по последним 60 минутам перед i
  function sig(c,i){var s=0,n=0,j,x;for(j=Math.max(1,i-60);j<i;j++){x=(c[j][2]-c[j-1][2])/c[j-1][2];s+=x*x;n++}return n>=30?Math.sqrt(s/n):null}
  // по прошлым окнам: как далеко ушла (с поправкой на оставшееся время) и вернулась ли
  function build(c,w){
    var out=[],i,k,len=w*60000;
    for(i=60;i+w<=c.length;i++){
      if(c[i][0]%len!==0||c[i+w-1][0]-c[i][0]!==len-60000)continue;
      var s=sig(c,i),o=c[i][1],end=c[i+w-1][2]-o;if(!s)continue;
      for(k=1;k<w;k++){
        var mv=c[i+k-1][2]-o;if(!mv)continue;
        out.push([Math.abs(mv/o)/(s*Math.sqrt(w-k)),mv*end>0?0:1]);
      }
    }
    return out.sort(function(a,b){return a[0]-b[0]});
  }
  function load(){
    var key=coin+"|"+win;
    if(key!==hKey){hKey=key;H=null;sigNow=null;hAt=0;oAt=0;OPEN={};busy=false}
    var sym=coin+"USDT",w=win,now=Date.now();
    if(!busy&&now-hAt>(H?600000:10000)){
      busy=true;hAt=now;var all=[];
      var page=function(end,n){return get(sym,"&limit=1500"+(end?"&endTime="+end:"")).then(function(a){all=a.concat(all);return n>1&&a.length?page(a[0][0]-1,n-1):all})};
      page(0,Math.ceil(DAYS*1440/1500)).then(function(a){
        if(key!==hKey)return;busy=false;
        H=build(a.map(function(r){return[r[0],+r[1],+r[4]]}).slice(0,-1),w);
      }).catch(function(){if(key===hKey)busy=false});
    }
    if(now-rAt>5000){ // последний час и открытие текущей свечи
      rAt=now;
      get(sym,"&limit=62").then(function(a){
        if(key!==hKey)return;
        var c=a.map(function(r){return[r[0],+r[1],+r[4]]});
        sigNow=sig(c,c.length-1);oAt=Date.now();OPEN={};c.forEach(function(x){OPEN[x[0]]=x[1]});
      }).catch(function(){});
    }
  }
  // из скольких похожих случаев свеча вернулась (берём 300 самых близких по удалению)
  function chance(z){
    var lo=0,hi=H.length,m,i,n=0;
    while(lo<hi){m=(lo+hi)>>1;if(H[m][0]<z)lo=m+1;else hi=m}
    var a=Math.max(0,Math.min(lo-150,H.length-300)),b=Math.min(H.length,a+300);
    for(i=a;i<b;i++)n+=H[i][1];
    return b-a>=100?Math.round(n/(b-a)*100):null;
  }
  function show(title,sub,cls){glow(cls==="pos"?"Up":(cls==="neg"?"Down":null))}
  function avgFrom(list,from,now){
    var i,area=0,cov=0,a,b;
    for(i=0;i<list.length;i++){
      a=Math.max(list[i][0],from);b=Math.min(i+1<list.length?list[i+1][0]:now,list[i][0]+3000);
      if(b>a){area+=list[i][1]*(b-a);cov+=b-a}
    }
    return cov>0&&cov>=(now-from)*0.9?area/cov:null;
  }
  function sample(){
    var now=Date.now()+skew,a=CH.cl;
    if(spKey!==coin){spKey=coin;SP={cl:[],bn:[]}}
    if(a.src!=="cb"&&a.st&&a.st.ok&&a.px)SP.cl.push([now,a.px]);
    if(CH.bn.px&&Date.now()-CH.bn.wsAt<3000)SP.bn.push([now,CH.bn.px]);
    ["cl","bn"].forEach(function(k){while(SP[k].length&&now-SP[k][0][0]>70000)SP[k].shift()});
  }
  setInterval(function(){
    load();sample();
    if(!M||!NAV||NAV.state!=="live")return show('<span class="mut">Возврат: окно сейчас не идёт</span>');
    var left=(M.closeMs-(Date.now()+skew))/1000;
    if(left<=0)return show('<span class="mut">Окно закончилось</span>');
    if(!H||!sigNow||Date.now()-oAt>20000)return show('<span class="mut">Возврат: собираю свечи…</span>',"нужен доступ к Binance");
    var px,open,src,a=CH.cl;
    var goal=null,i,list=SP.bn;
    for(i=0;i<a.tw.length;i++)if(a.tw[i][0]>=M.openMs){if(a.tw[i][0]<M.openMs+3000)goal=a.tw[i][1];break}
    if(a.src!=="cb"&&a.st&&a.st.ok&&a.px&&goal){px=a.px;open=goal;src="Chainlink от цены-цели";list=SP.cl}
    else{px=CH.bn.px;open=OPEN[M.openMs];src="по Binance, не Polymarket"}
    if(!px||!open)return show('<span class="mut">Возврат: жду цену</span>');
    // T: сколько «минут движения» ещё может изменить итог. Итог = средняя цена за последнюю минуту
    var mean=px,T=(left-40)/60,note="";
    if(left<=60){
      var done=60-left,av=done>1?avgFrom(list,M.closeMs-60000,Date.now()+skew):px;
      if(av===null)return show('<span class="mut">Последняя минута: не видел её начало</span>',"посчитаю со следующего окна");
      mean=(av*done+px*left)/60;T=left*left*left/648000;
      note=" · минута набрана на "+Math.round(done/60*100)+"%";
    }
    var d=mean-open,up=d>0,r=d?chance(Math.abs(d/open)/(sigNow*Math.sqrt(T))):null;
    var head=(up?"▲ +":"▼ −")+fmtP(Math.abs(d),px)+(left<=60?" средняя":"")+" · осталось "+Math.floor(left/60)+":"+pad(Math.floor(left%60));
    if(r===null)return show(head,src);
    var hot=r<=LIM,t=up?"Up":"Down",v=V[t],price="";
    if(v.have){var w=100-r;price=" · "+t+" стоит "+v.ba+"¢"+(v.ba>=w?" (дорого: по статистике выигрывает "+w+" из 100)":"")}
    show(head+(hot?' · <span class="'+(up?"pos":"neg")+'">вряд ли вернётся</span>':' · <span class="mut">ещё может вернуться</span>'),
      "вернулись <b>"+r+"</b> из 100"+price+note+" · "+src,hot?(up?"pos":"neg"):"");
  },250);
})();
// ───── замок на покупки: пока до конца окна больше выбранного, купить нельзя. Выход и снятие заявок работают всегда ─────
(function(){
  var LOCK=0,wasLocked={};
  function read(){try{LOCK=Math.max(0,Number(localStorage.getItem("lock1"))||0)}catch(e){}}
  read();
  function txt(s){return Math.floor(s/60)+":"+pad(s%60)}
  // сколько секунд ещё закрыто (0 = можно)
  function lockLeft(){
    if(!LOCK||!M)return 0;
    return Math.max(0,Math.ceil((M.closeMs-(Date.now()+skew))/1000-LOCK));
  }
  function stop(){var l=lockLeft();if(!l)return false;toast("🔒 Покупки закрыты ещё "+txt(l));beep("err");return true}
  function opens(t,side){var S=PS(),n=S?S.pos[t].n:0;return side==="BUY"?n>=0:n<=0}
  var oM=mktOrder;mktOrder=function(t,side,n){if(opens(t,side)&&stop())return 0;return oM(t,side,n)};
  var oU=buyUsd;buyUsd=function(t,usd){if(stop())return;oU(t,usd)};
  var oL=placeLimit;placeLimit=function(t,side,q,n){if(opens(t,side)&&stop())return;oL(t,side,q,n)};
  var oP=setPend;setPend=function(t,q){if(stop())return;oP(t,q)};
  var oC=chaseBuy;chaseBuy=function(t,n){if(stop())return;oC(t,n)};

  var sel=document.createElement("select");sel.title="покупки откроются, когда до конца окна останется столько";
  sel.style.cssText="background:var(--panel);color:var(--tx);border:1px solid var(--line);border-radius:8px;padding:4px 6px;font:inherit";
  [[0,"🔓 замок выкл"],[15,"🔒 до 0:15"],[30,"🔒 до 0:30"],[60,"🔒 до 1:00"],[90,"🔒 до 1:30"],[120,"🔒 до 2:00"],[180,"🔒 до 3:00"],[240,"🔒 до 4:00"],[-1,"своё время…"]].forEach(function(x){
    var o=document.createElement("option");o.value=x[0];o.textContent=x[1];sel.appendChild(o);
  });
  function show(){
    var has=Array.prototype.some.call(sel.options,function(o){return Number(o.value)===LOCK});
    if(!has){var o=document.createElement("option");o.value=LOCK;o.textContent="🔒 до "+txt(LOCK);sel.insertBefore(o,sel.lastChild)}
    sel.value=String(LOCK);
  }
  sel.onchange=function(){
    var n=Number(sel.value);sel.blur();
    if(n<0){var v=prompt("Открывать покупки, когда до конца окна останется (секунд):",LOCK||60);n=v===null?LOCK:Math.max(0,Math.round(Number(v))||0)}
    LOCK=n;wasLocked={};try{localStorage.setItem("lock1",String(n))}catch(e){}show();
  };
  el("acts").insertBefore(sel,el("acts").firstChild);show();
  window.addEventListener("storage",function(e){if(e.key==="lock1"){read();show()}});

  var tags=["cUp","cDn"].map(function(id){
    var box=el(id).parentNode,d=document.createElement("div");box.style.position="relative";
    d.style.cssText="display:none;position:absolute;left:50%;top:38px;transform:translateX(-50%);z-index:5;pointer-events:none;white-space:nowrap;padding:5px 12px;border-radius:8px;background:#e0314b;color:#fff;font-weight:700;font-variant-numeric:tabular-nums";
    box.appendChild(d);return d;
  });
  setInterval(function(){
    var l=lockLeft(),key=M?M.slug:"";
    tags.forEach(function(d){d.style.display=l?"block":"none";if(l)d.textContent="🔒 покупки через "+txt(l)});
    if(l)wasLocked[key]=1;
    else if(LOCK&&wasLocked[key]&&M&&M.closeMs>Date.now()+skew){delete wasLocked[key];toast("🔓 Можно торговать");beep("in")}
  },200);
})();
// ───── лимит сделок на одно окно (все монеты вместе, UP + DOWN). Выходы и снятие заявок не считаются и не блокируются ─────
(function(){
  var MAX=0,CUR=null,INNER=false,uid=0;
  function read(){try{MAX=Math.max(0,Number(localStorage.getItem("tradeMax"))||0)}catch(e){}}
  read();
  var mem={};
  function all(){try{return JSON.parse(localStorage.getItem("tradeLog")||"{}")}catch(e){return mem}}
  function store(a){var now=Date.now();for(var k0 in a)if(Number(k0.split("|")[2])<now-3600000)delete a[k0];mem=a;try{localStorage.setItem("tradeLog",JSON.stringify(a))}catch(e){}}
  function key(){return M?(REAL?"r":"p")+"|"+win+"|"+M.closeMs:""}
  function list(){return all()[key()]||[]}
  function posN(t){var S=PS();return S?S.pos[t].n:0}
  function add(kind,tok,q){var a=all(),k0=key(),r={id:Date.now()+"."+(++uid)+"."+EMB,k:k0,kind:kind,tok:tok,q:q,base:Math.abs(posN(tok))};(a[k0]=a[k0]||[]).push(r);store(a);return r}
  function drop(r){var a=all();if(a[r.k]){a[r.k]=a[r.k].filter(function(x){return x.id!==r.id});store(a)}}
  function full(){if(!MAX||!M||list().length<MAX)return false;toast("⛔ Лимит сделок в этом окне: "+list().length+"/"+MAX);beep("err");return true}
  function opens(t,side){var n=posN(t);return side==="BUY"?n>=0:!REAL&&n<=0}
  // что изменилось в бумаге — значит сделка/заявка реально появилась
  function mark(){var S=PS();if(!S)return"";return[PAPER.log.length,PAPER.log[0]&&PAPER.log[0].t,S.orders.reduce(function(a,o){return a+o.sz},0),(S.pend||[]).length].join()}
  function run(kind,tok,q,fn){
    if(INNER)return fn();
    if(!M)return fn();
    if(full())return 0;
    var r=add(kind,tok,q),before=mark(),real=REAL,res;
    CUR=real?r:null;INNER=true;
    try{res=fn()}finally{INNER=false}
    if(real){if(CUR){CUR=null;drop(r)}} // запрос на биржу не ушёл (замок, блок по риску)
    else if(mark()===before)drop(r);
    return res;
  }
  // реал: биржа отказала — сделка не засчитывается
  var oR=rpost;rpost=function(p,b,cb){
    var r=CUR;
    if(r&&(p==="/api/order"||p==="/api/pend")){CUR=null;return oR(p,b,function(j){if(!j.ok)drop(r);if(cb)cb(j)})}
    return oR(p,b,cb);
  };
  var oM=mktOrder;mktOrder=function(t,side,n){if(!opens(t,side))return oM(t,side,n);return run("mkt",t,0,function(){return oM(t,side,n)})};
  var oU=buyUsd;buyUsd=function(t,usd){if(usdBusy[t])return;return run("mkt",t,0,function(){return oU(t,usd)})};
  var oL=placeLimit;placeLimit=function(t,side,q,n){if(!opens(t,side))return oL(t,side,q,n);return run("lim",t,q,function(){return oL(t,side,q,n)})};
  var oC=chaseBuy;chaseBuy=function(t,n){return run("chase",t,0,function(){return oC(t,n)})};
  var oP=setPend;setPend=function(t,q){
    var S=PS(),pend=(REAL?LIVE.pend:S&&S.pend)||[];
    if(pend.some(function(o){return o.tok===t&&o.q===q})){release(["pend"],[t],q);return oP(t,q)} // это снятие отложки
    return run("pend",t,q,function(){return oP(t,q)});
  };
  // сработавшая отложка уже посчитана при постановке
  var oPP=paperPend;paperPend=function(){INNER=true;try{oPP()}finally{INNER=false}};
  // сняли заявку, которая не налилась — сделка возвращается в лимит
  function release(kinds,toks,q){
    list().forEach(function(r){
      if(kinds.indexOf(r.kind)>=0&&toks.indexOf(r.tok)>=0&&(q===undefined||r.q===q)&&Math.abs(posN(r.tok))<=r.base+0.01)drop(r);
    });
  }
  var oCA=cancelAt;cancelAt=function(t,q){release(REAL?["lim","pend"]:["lim"],[t],q);oCA(t,q)};
  var oCT=cancelTok;cancelTok=function(toks){release(["lim","pend","chase"],toks);oCT(toks)};
  var oE=exitPos;exitPos=function(toks,topup){if(!REAL)release(["lim","chase"],toks);oE(toks,topup)};

  var sel=document.createElement("select");sel.title="сколько входов можно сделать в одном окне (все монеты вместе)";
  sel.style.cssText="background:var(--panel);color:var(--tx);border:1px solid var(--line);border-radius:8px;padding:4px 6px;font:inherit";
  function show(){
    var used=list().length,vals=[0,1,2,3,4,5];if(vals.indexOf(MAX)<0)vals.push(MAX);vals.push(-1);
    var sig=vals.join()+"|"+MAX+"|"+used;if(sel._sig===sig||document.activeElement===sel)return;sel._sig=sig;sel.innerHTML="";
    vals.forEach(function(x){var o=document.createElement("option");o.value=x;o.textContent=x<0?"своё число…":(x===0?"сделки: ∞":(x===MAX?"сделки "+used+"/"+x:"лимит "+x));sel.appendChild(o)});
    sel.value=String(MAX);
  }
  sel.onchange=function(){
    var n=Number(sel.value);sel.blur();
    if(n<0){var v=prompt("Сколько сделок можно в одном окне (0 = без лимита):",MAX||2);n=v===null?MAX:Math.max(0,Math.round(Number(v))||0)}
    MAX=n;try{localStorage.setItem("tradeMax",String(n))}catch(e){}sel._sig="";show();
  };
  // замок и лимит стоят друг под другом, чтобы кнопки справа не уезжали за край
  var lk=el("acts").firstChild,col=document.createElement("div");col.style.cssText="display:flex;flex-direction:column;gap:2px;justify-content:center";
  el("acts").insertBefore(col,lk);col.appendChild(lk);col.appendChild(sel);
  lk.style.padding=sel.style.padding="0 4px";lk.style.fontSize=sel.style.fontSize="11px";lk.style.height=sel.style.height="20px";show();
  window.addEventListener("storage",function(e){if(e.key==="tradeMax"){read();sel._sig="";show()}});
  var tags=["cUp","cDn"].map(function(id){
    var box=el(id).parentNode,d=document.createElement("div");box.style.position="relative";
    d.style.cssText="display:none;position:absolute;left:50%;top:70px;transform:translateX(-50%);z-index:5;pointer-events:none;white-space:nowrap;padding:4px 10px;border-radius:8px;background:#e0314b;color:#fff;font-weight:700";
    box.appendChild(d);return d;
  });
  setInterval(function(){
    show();
    var used=list().length,on=MAX&&used>=MAX;
    tags.forEach(function(d){d.style.display=on?"block":"none";if(on)d.textContent="⛔ сделки "+used+"/"+MAX});
  },200);
})();
// ───── вид «терминал»: плоские окна, синие разделители, объёмы столбиком слева ─────
(function(){
  var c=document.createElement("style"),T="body.term ";
  c.textContent=
    T+"{font-family:Tahoma,'Segoe UI',Verdana,sans-serif;padding:0;letter-spacing:0}"+
    T+"#bar,"+T+".box,"+T+"#menu,"+T+"#help,"+T+"#stats,"+T+".btn,"+T+".chp,"+T+"select,"+T+".chase{border-radius:0!important;box-shadow:none}"+
    T+"#bar{margin:0;border-width:0 0 2px;background:#181818}"+
    T+".btn{background:transparent;border-color:transparent}"+T+".btn:hover{background:#3a3a3a}"+T+".btn.on{background:#333;border-bottom-color:#1a9be0;color:#fff}"+
    T+".btn.realb{border-color:#e0314b}"+T+".btn.realb.on{background:#e0314b}"+
    T+".box{border-width:0;background:#262626}"+T+".box.glow{border-width:1px}"+
    T+".box h3{height:26px;background:#2b2b2b;border-bottom:1px solid #111;font-family:inherit}"+T+".upl,"+T+".dnl{color:#fff}"+
    T+".vsp{background:#1a9be0;opacity:1;width:3px}"+T+".rsz{background:#1a9be0;height:3px;opacity:1}"+
    T+".main{grid-template-columns:minmax(0,var(--la,6fr)) 3px minmax(0,var(--ra,4fr))}"+
    T+".grid,body.term.embed .grid{grid-template-columns:minmax(0,var(--ba,1fr)) 3px minmax(0,var(--bb,1fr))}"+
    "html body.term .box .foot{height:42px;min-height:0;padding:2px 4px;background:#262626;border-top:1px solid #111}"+
    "html body.term .box .foot .frow{margin:0}"+
    "html body.term .box .foot .frow:first-child{position:absolute;left:2px;bottom:45px;width:58px;display:flex;flex-direction:column;align-items:stretch;gap:2px;overflow:visible;z-index:4}"+
    "html body.term .box .foot .frow:first-child>*{display:block}html body.term .box .foot .frow:first-child .mut{display:none}"+
    "html body.term .box .foot .chp{flex:none;padding:0 4px;font-size:11px;line-height:15px;text-align:left;background:#fff;color:#000;border:1px solid #999}"+
    "html body.term .box .foot .chp.on{background:#bdbdbd;color:#000}"+
    "html body.term .box .foot input{width:100%;padding:0 4px;font-size:11px;background:#fff;color:#000;border:1px solid #999;border-radius:0}"+
    T+".foot .btn{border-color:#555;padding:0 8px}";
  document.head.appendChild(c);
  setTimeout(function(){window.dispatchEvent(new Event("resize"))},80);
})();
// ───── тиковый график: Binance (середина bid/ask) и Chainlink за 2 минуты. Кнопка «тики» / «свечи» ─────
(function(){
  var ON=false;try{ON=localStorage.getItem("tick1")==="1"}catch(e){}
  var SPAN=120000,BN=[],CL=[],ws=null,wsCoin="",bt=0,off,lag=null,retry=0;
  var cb=el("cb1"),box=document.createElement("div");box.className="box";box.id="cbT";box.style.cssText="flex:var(--c1,5) 1 0";
  box.innerHTML='<h3><span id="tkT"></span><span><span id="tkS" class="mut"></span> <button class="btn sm" id="tkOff">свечи</button></span></h3><canvas id="cTk"></canvas>';
  cb.parentNode.insertBefore(box,cb);
  var on=document.createElement("button");on.className="btn sm";on.textContent="тики";on.title="тиковый график за 2 минуты";
  el("rsCl").parentNode.appendChild(on);
  function show(){box.style.display=ON?"":"none";cb.style.display=ON?"none":""}
  function set(v){ON=v;try{localStorage.setItem("tick1",v?"1":"0")}catch(e){}if(!v)stop();show()}
  on.onclick=function(){set(true)};el("tkOff").onclick=function(){set(false)};
  function stop(){if(ws){ws.onclose=null;try{ws.close()}catch(e){}ws=null}wsCoin="";bt=0;lag=null}
  // одна точка на 50 мс: быстрее экран всё равно не покажет
  function add(a,t,p){var l=a[a.length-1];if(l&&t-l[0]<50)l[1]=p;else a.push([t,p]);while(a.length>1&&a[1][0]<t-SPAN)a.shift()}
  function open(){
    if(Date.now()<retry)return;retry=Date.now()+2000;
    stop();wsCoin=coin;off=undefined;
    var w=new WebSocket("wss://fstream.binance.com/public/ws/"+coin.toLowerCase()+"usdt@bookTicker");ws=w;
    w.onmessage=function(e){var d=JSON.parse(e.data),p=(Number(d.b)+Number(d.a))/2,now=Date.now();if(!(p>0))return;bt=now;
      if(d.E){var o=now-d.E;if(off===undefined||o<off)off=o;lag=o-off}
      add(BN,now,p)};
    w.onclose=function(){if(ws===w){ws=null;wsCoin=""}};
    w.onerror=function(){try{w.close()}catch(e){}};
  }
  var last="",lastCl=null;
  function frame(){
    requestAnimationFrame(frame);
    if(!ON)return;
    if(coin!==last){last=coin;BN=[];CL=[];lastCl=null;retry=0;stop()}
    if(!ws||wsCoin!==coin)open();
    var now=Date.now(),live=now-bt<1500,src;
    if(live)src="поток bid/ask · +"+Math.round(lag||0)+" мс";
    else{var b=CH.bn,age=now-(b.tickAt||0);if(b.px&&age<3000)add(BN,now,b.px);src=now-(b.wsAt||0)<3000?"поток сделок":(age<3000?"ОПРОС 0,6 с (медленно)":"нет цены Binance")}
    var c=CH.cl,px=c.px,cbs=c.src==="cb",name=cbs?"Coinbase":"Chainlink";
    if(px){if(px!==lastCl||!CL.length||now-CL[CL.length-1][0]>500){add(CL,now,px);lastCl=px}}
    el("tkT").textContent=coin+" · тики · 2 мин";el("tkS").textContent=src;
    var cv=el("cTk"),W=cv.clientWidth,H=cv.clientHeight,dpr=window.devicePixelRatio||1;if(W<50||H<50)return;
    if(cv.width!==Math.round(W*dpr)||cv.height!==Math.round(H*dpr)){cv.width=Math.round(W*dpr);cv.height=Math.round(H*dpr)}
    var g=cv.getContext("2d"),C=palette(),AX=72,PW=W-AX,TP=50,BT=20;g.setTransform(dpr,0,0,dpr,0,0);
    g.fillStyle=C.bg;g.fillRect(0,0,W,H);g.font="11px "+FAM;g.textBaseline="middle";
    var info=twInfo(),ptb=info&&info.ptb,lo=1e18,hi=-1e18;
    [BN,CL].forEach(function(a){a.forEach(function(q){if(q[1]<lo)lo=q[1];if(q[1]>hi)hi=q[1]})});
    if(hi<lo)return;
    if(ptb){lo=Math.min(lo,ptb);hi=Math.max(hi,ptb)}
    var pad0=(hi-lo)*0.08||hi*0.0001;lo-=pad0;hi+=pad0;
    function X(t){return PW-(now-t)/SPAN*PW}
    function Y(v){return TP+(hi-v)/(hi-lo)*(H-TP-BT)}
    var i,v;
    for(i=0;i<=4;i++){v=lo+(hi-lo)*i/4;g.fillStyle=C.grid;g.fillRect(0,Y(v),PW,1);g.fillStyle=C.mut;g.textAlign="left";g.fillText(fmtP(v,hi),PW+6,Y(v))}
    ["-2:00","-1:30","-1:00","-0:30","сейчас"].forEach(function(s,j){g.fillStyle=C.mut;g.textAlign=j===0?"left":(j===4?"right":"center");g.fillText(s,PW*j/4,H-BT/2)});
    if(ptb){g.setLineDash([5,4]);g.strokeStyle=C.mut;g.lineWidth=1;g.beginPath();g.moveTo(0,Y(ptb));g.lineTo(PW,Y(ptb));g.stroke();g.setLineDash([]);g.textAlign="left";g.fillText("цена-цель "+fmtP(ptb,hi),6,Y(ptb)+9)}
    cv._g={lo:lo,hi:hi,tp:TP,bt:BT,pw:PW};
    function line(a,col,step){
      if(!a.length)return;g.strokeStyle=col;g.lineWidth=1.6;g.beginPath();g.moveTo(X(a[0][0]),Y(a[0][1]));
      for(var j=1;j<a.length;j++){if(step)g.lineTo(X(a[j][0]),Y(a[j-1][1]));g.lineTo(X(a[j][0]),Y(a[j][1]))}
      var z=a[a.length-1];g.lineTo(PW,Y(z[1]));g.stroke();
      g.fillStyle=col;g.fillRect(PW,Y(z[1])-8,AX,16);g.fillStyle="#fff";g.textAlign="left";g.fillText(fmtP(z[1],hi),PW+6,Y(z[1]));
    }
    line(CL,"#e88a00",true);line(BN,"#0a8fe0",false);
    var bp=BN.length?BN[BN.length-1][1]:null,cp=px||null;
    function sg(n){return(n>=0?"+":"−")+Math.abs(n).toFixed(hi>=1000?1:4)}
    g.font="bold 13px "+FAM;g.textAlign="left";
    g.fillStyle="#0a8fe0";if(bp)g.fillText("Binance "+(ptb?sg(bp-ptb):fmtP(bp,hi)),8,14);
    g.fillStyle="#d67d00";if(cp)g.fillText(name+" "+(ptb?sg(cp-ptb):fmtP(cp,hi)),8,34);
    g.fillStyle=C.tx;if(bp&&cp)g.fillText("разрыв "+sg(bp-cp),190,14);
    // итог окна считается по TWAP за 60 с, а не по текущей цене
    if(info){g.fillStyle=info.diff>=0?"#138a1e":"#c00000";g.fillText("TWAP "+(c.st&&c.st.twReal?"":"≈ ")+sg(info.diff)+(info.diff>=0?" → UP":" → DOWN"),190,34)}
    else{g.fillStyle="#c00000";g.fillText("цена-цель неизвестна",190,34)}
  }
  show();requestAnimationFrame(frame);
})();
// ───── % свечи на графиках и линейка (нажать колесо и тянуть; следующий клик убирает) ─────
(function(){
  var rulers=[];
  [["cCl","cl"],["cBn","bn"],["cTk",null]].forEach(function(x){
    var cv=el(x[0]),kind=x[1],bx=cv.parentNode;bx.style.position="relative";
    var tag=document.createElement("div");tag.style.cssText="position:absolute;right:80px;top:32px;z-index:3;pointer-events:none;font:bold 14px Verdana,sans-serif";bx.appendChild(tag);
    var rc=document.createElement("div");rc.style.cssText="display:none;position:absolute;z-index:4;pointer-events:none;border:1px solid #1a9be0;background:rgba(26,155,224,.14)";
    var lb=document.createElement("div");lb.style.cssText="display:none;position:absolute;z-index:5;pointer-events:none;white-space:nowrap;padding:3px 7px;background:#1a9be0;color:#fff;font:bold 12px Verdana,sans-serif";
    bx.appendChild(rc);bx.appendChild(lb);
    var a=null,drag=false;
    function clear(){a=null;drag=false;rc.style.display=lb.style.display="none"}
    function price(y){
      var H=cv.clientHeight;
      if(kind){var ch=CH[kind];return ch.y1-(y-10)/Math.max(1,H-30)*(ch.y1-ch.y0)}
      var g=cv._g;return g?g.hi-(y-g.tp)/Math.max(1,H-g.tp-g.bt)*(g.hi-g.lo):0;
    }
    function move(e){
      var x1=e.offsetX,y1=e.offsetY,p=price(y1),d=p-a.p,pc=a.p?d/a.p*100:0;
      var secs=kind?(x1-a.x)/CH[kind].slot*CTF/1000:(x1-a.x)/((cv._g&&cv._g.pw)||1)*120;
      var tm=Math.abs(secs)<120?Math.round(Math.abs(secs))+" с":Math.round(Math.abs(secs)/60)+" мин";
      rc.style.display=lb.style.display="block";
      rc.style.left=(cv.offsetLeft+Math.min(a.x,x1))+"px";rc.style.top=(cv.offsetTop+Math.min(a.y,y1))+"px";
      rc.style.width=Math.abs(x1-a.x)+"px";rc.style.height=Math.abs(y1-a.y)+"px";
      lb.textContent=pctTxt(pc)+" · "+(d>=0?"+":"−")+Math.abs(d).toFixed(a.p>=1000?1:4)+" · "+tm;
      lb.style.left=Math.max(2,Math.min(cv.clientWidth-lb.offsetWidth-2,x1+8))+"px";lb.style.top=(cv.offsetTop+Math.max(2,y1-26))+"px";
    }
    cv.addEventListener("mousedown",function(e){if(e.button===1)e.preventDefault()});
    cv.addEventListener("pointerdown",function(e){
      if(e.button===1){e.preventDefault();if(a&&!drag){clear();return}clear();a={x:e.offsetX,y:e.offsetY,p:price(e.offsetY)};drag=true;cv.setPointerCapture(e.pointerId)}
      else if(a)clear();
    });
    cv.addEventListener("pointermove",function(e){if(a&&drag)move(e)});
    cv.addEventListener("pointerup",function(e){if(drag){drag=false;if(Math.abs(e.offsetX-a.x)<3&&Math.abs(e.offsetY-a.y)<3)clear()}});
    rulers.push(clear);
    setInterval(function(){
      var v=candlePct(kind||"bn");
      tag.textContent=v===null?"":"свеча 5м "+pctTxt(v);tag.style.color=v>=0?"#138a1e":"#c00000";
    },200);
  });
  var wk=document.createElement("div");wk.id="wick";wk.style.cssText="position:absolute;right:80px;top:52px;z-index:3;pointer-events:none;text-align:right;font:14px Verdana,sans-serif;color:#000;background:rgba(255,255,255,.85);padding:2px 4px";
  el("cBn").parentNode.appendChild(wk);
  setInterval(function(){
    var a=CH.bn.c.slice(-13,-1);if(!a.length){wk.textContent="";return}
    // только «свои» хвосты: у зелёной свечи нижний, у красной верхний; свечи без тела не считаем
    var su=0,sd=0,mu=0,md=0,nu=0,nd=0;a.forEach(function(z){
      if(z.c>z.o){var d=z.o-z.l;sd+=d;nd++;md=Math.max(md,d)}
      else if(z.c<z.o){var u=z.h-z.o;su+=u;nu++;mu=Math.max(mu,u)}
    });
    var pr=a[a.length-1].c,f=function(v,n){return n?"<b>"+(v/pr*100).toFixed(3).replace(".",",")+"%</b>":"—"};
    wk.innerHTML="<b>Фитили за час</b><br>средний: вверх "+f(su/nu,nu)+", вниз "+f(sd/nd,nd)+"<br>максимальный: вверх "+f(mu,nu)+", вниз "+f(md,nd)+"<br>красных "+nu+", зелёных "+nd;
  },1000);
  var was=coin;setInterval(function(){if(coin!==was){was=coin;rulers.forEach(function(f){f()})}},200);
})();
// ───── кумулятивный профит: кнопка «профит» открывает, «графики» возвращает ─────
(function(){
  var ON=false,MODE=null,sig="";try{ON=localStorage.getItem("pnl1")==="1"}catch(e){}
  var box=el("charts"),p=document.createElement("div");p.id="cbP";p.className="box";p.style.cssText="flex:1 1 0;display:none;flex-direction:column;min-height:0;background:#262626";
  p.innerHTML='<h3><span id="pnT">Статистика</span><span><button class="btn sm" id="pnR">реал</button> <button class="btn sm" id="pnP">бумага</button> <select id="pnD" style="display:none;background:#262626;color:#fff;border:1px solid #555"><option value="0">всё время</option><option value="1">сегодня</option><option value="7">7 дней</option></select> <button class="btn sm" id="pnA">разбор</button> <button class="btn sm" id="pnE">экспорт</button> <button class="btn sm" id="pnX">графики</button></span></h3><canvas id="cPn"></canvas><div id="pnL" style="height:150px;flex:none;overflow:auto;border-top:1px solid #111;color:#e6e6e6;font:11px Verdana,sans-serif"></div>';
  box.appendChild(p);
  var st=document.createElement("style");
  st.textContent="#charts.pnl>*{display:none!important}#charts.pnl>#cbP{display:flex!important}body.hidepnl #cPn,body.hidepnl #pnL,body.hidepnl #pnT{filter:blur(9px)}#pnL table{width:100%;border-collapse:collapse;white-space:nowrap}#pnL th,#pnL td{padding:3px 6px;border:1px solid #3a3a3a;text-align:right;font-weight:400}#pnL th{position:sticky;top:0;background:#2b2b2b}";
  document.head.appendChild(st);
  function set(v){ON=v;sig="";try{localStorage.setItem("pnl1",v?"1":"0")}catch(e){}box.classList.toggle("pnl",v);draw();setTimeout(function(){window.dispatchEvent(new Event("resize"))},30)}
  [el("rsCl"),el("tkOff")].forEach(function(n){var b=document.createElement("button");b.className="btn sm";b.textContent="профит";b.onclick=function(){set(true)};n.parentNode.appendChild(b)});
  el("pnX").onclick=function(){set(false)};
  el("pnE").onclick=function(){
    var b=this;if(b.disabled)return;b.disabled=true;b.textContent="качаю…";
    var done=function(j){
      j.paper=PAPER.log;j.exportedAt=new Date().toISOString();j.tzOffsetMin=new Date().getTimezoneOffset();
      var u=URL.createObjectURL(new Blob([JSON.stringify(j)],{type:"application/json"})),l=document.createElement("a");
      l.href=u;l.download="stats_"+j.exportedAt.slice(0,16).replace(/[:T]/g,"-")+".json";document.body.appendChild(l);l.click();l.remove();setTimeout(function(){URL.revokeObjectURL(u)},5000);
      b.disabled=false;b.textContent="экспорт";
      toast(j.error?"Скачано, но реал неполный: "+j.error:"Скачано: реал "+(j.activity||[]).length+" записей, бумага "+j.paper.length);
    };
    fetch("/api/export?t="+encodeURIComponent(tk),{cache:"no-store"}).then(function(r){if(!r.ok)throw 0;return r.json()}).then(done).catch(function(){done({error:"сервер не ответил",closes:RH1,activity:[]})});
  };var SEL="";el("pnL").onclick=function(e){var r=e.target.closest("tr[data-k]");if(!r||!AN)return;SEL=r.getAttribute("data-k");sig="";draw();this.scrollTop=0};var AN=false;el("pnA").onclick=function(){AN=!AN;this.classList.toggle("on",AN);el("cPn").style.display=AN?"none":"";el("pnL").style.cssText+=AN?";flex:1 1 0;height:0":";flex:none;height:150px";el("pnD").style.display=AN?"":"none";sig="";draw()};el("pnR").onclick=function(){MODE=true;sig="";draw()};el("pnP").onclick=function(){MODE=false;sig="";draw()};
  function rows(real){
    if(real){var from=0;try{from=Number(localStorage.getItem("ststart1"))||0}catch(e){}return (RH1||[]).filter(function(x){return x.t>=from})}
    return PAPER.log.filter(function(x){return x.real}).slice().reverse().map(function(x){
      var long=x.side==="SELL";
      return{e:x.kind==="расчёт"?1:0,l:x.l,t:x.t,real:x.real,m:x.co||"",s:x.tok,n:x.sz,c:x.px,o:long?x.px-x.real*100/x.sz:x.px+x.real*100/x.sz}});
  }
  function draw(){
    if(!ON)return;
    var real=MODE===null?REAL:MODE,days=AN?Number(el("pnD").value):0,from0=days===1?new Date().setHours(0,0,0,0):(days?Date.now()-days*86400000:0),a=rows(real).filter(function(x){return x.t>=from0}),cv=el("cPn"),W=cv.clientWidth,H=cv.clientHeight,d=window.devicePixelRatio||1;
    if(!AN&&(!W||!H))return;
    var sum=0,line=[0];a.forEach(function(x){sum+=x.real;line.push(sum)});
    el("pnR").className="btn sm"+(real?" on":"");el("pnP").className="btn sm"+(real?"":" on");
    el("pnT").textContent="Статистика · "+money(sum)+" · "+a.length;
    var s=[real,a.length,sum.toFixed(4),W,H,AN,days,SEL].join();if(s===sig)return;sig=s;
    cv.width=W*d;cv.height=H*d;var g=cv.getContext("2d");g.setTransform(d,0,0,d,0,0);
    g.fillStyle="#242424";g.fillRect(0,0,W,H);
    var AX=64,PW=W-AX,lo=Math.min.apply(null,line),hi=Math.max.apply(null,line);if(hi-lo<1){hi+=0.5;lo-=0.5}
    var step=niceStep((hi-lo)/10);lo=Math.floor(lo/step)*step;hi=Math.ceil(hi/step)*step;
    var Y=function(v){return 10+(hi-v)/(hi-lo)*(H-20)},X=function(i){return 8+i/Math.max(1,line.length-1)*(PW-16)};
    var n=Math.round((hi-lo)/step),i;
    for(i=0;i<n;i+=2){g.fillStyle="#343434";g.fillRect(0,Y(lo+step*(i+1)),PW,Y(lo+step*i)-Y(lo+step*(i+1)))}
    g.fillStyle="#666";g.fillRect(PW,0,1,H);g.font="12px Verdana,sans-serif";g.textBaseline="middle";g.textAlign="left";
    for(i=0;i<=n;i++){var v=lo+step*i;g.fillStyle="#666";g.fillRect(PW,Y(v),4,1);g.fillStyle="#ddd";g.fillText((v<-1e-9?"−":"")+"$"+Math.abs(v).toFixed(step<1?2:0),PW+9,Y(v))}
    g.strokeStyle="#4f86c6";g.lineWidth=1.8;g.lineJoin="round";g.beginPath();
    line.forEach(function(v,i){if(i)g.lineTo(X(i),Y(v));else g.moveTo(X(i),Y(v))});g.stroke();
    var h="<table><tr><th>Время закр.</th><th>Рынок</th><th>Сторона</th><th>Шт</th><th>Откр.</th><th>Закр.</th><th>Профит</th></tr>";
    var f=function(v,d2){return v===undefined?"—":Number(v).toFixed(d2)};
    a.slice(-200).reverse().forEach(function(x){
      var dt=new Date(x.t);
      h+="<tr><td>"+pad(dt.getDate())+"."+pad(dt.getMonth()+1)+" "+hms(x.t)+"</td><td>"+esc(x.m||"—")+"</td><td>"+esc(x.s||"—")+"</td><td>"+f(x.n,0)+"</td><td>"+f(x.o,1)+"</td><td>"+f(x.c,1)+'</td><td style="color:'+(x.real>=0?"#3cc45a":"#ff5a5a")+'">'+money(x.real)+"</td></tr>";
    });
    if(AN){
      var col=function(p){return'<td style="color:'+(p>=0?"#3cc45a":"#ff5a5a")+'">'+money(p)+"</td>"};
      var st=function(z){var w=0,l=0,wp=0,lp=0;z.forEach(function(x){if(x.real>0){w++;wp+=x.real}else{l++;lp-=x.real}});return{n:z.length,w:w,wr:z.length?Math.round(w/z.length*100):0,aw:w?wp/w:0,al:l?lp/l:0,p:wp-lp,pf:lp?wp/lp:0}};
      var by=function(k,lo,hi){return function(x){return x[k]!==undefined&&x[k]!==null&&x[k]>=lo&&x[k]<hi}};
      var LT=[["за 3+ мин",by("l",180,1e9)],["за 1–3 мин",by("l",60,180)],["за 30–60 с",by("l",30,60)],["меньше 30 с",by("l",-1e9,30)]];
      var PR=[["до 20¢",by("o",0,20)],["20–40¢",by("o",20,40)],["40–60¢",by("o",40,60)],["60–80¢",by("o",60,80)],["80–90¢",by("o",80,90)],["от 90¢",by("o",90,101)]];
      var usd=function(x){return x.n&&x.o?x.n*x.o/100:undefined};
      var t=st(a),run=0,worst=0,cum=0,top=0,dd=0;
      a.forEach(function(x){run=x.real>0?0:run+1;worst=Math.max(worst,run);cum+=x.real;top=Math.max(top,cum);dd=Math.max(dd,top-cum)});
      var need=t.aw+t.al?Math.round(t.al/(t.aw+t.al)*100):0;
      h="<table><tr><th style=text-align:left>Итого</th><th></th></tr>";
      [["Сделок",t.n],["Винрейт",t.wr+"%"],["Нужен винрейт, чтобы выйти в ноль",need+"%"],["Средний выигрыш",money(t.aw)],["Средний проигрыш",money(-t.al)],["Худшая серия минусов",worst+" подряд"],["Самая большая просадка",money(-dd)]].forEach(function(q){h+="<tr><td style=text-align:left>"+q[0]+"</td><td>"+q[1]+"</td></tr>"});
      h+="</table>";
      var FL={},cur="";var head=function(title){cur=title;return"<table><tr><th style=text-align:left>"+title+"</th><th>Сделок</th><th>Винрейт</th><th>Ср. +</th><th>Ср. −</th><th>Профит</th></tr>"};
      var row=function(name,q,fn){var key=cur+" · "+name;FL[key]=fn;return"<tr data-k=\""+key+"\" style=cursor:pointer><td style=text-align:left>"+name+" ›</td><td>"+q.n+"</td><td>"+q.wr+"%</td><td>"+money(q.aw)+"</td><td>"+money(-q.al)+"</td>"+col(q.p)+"</tr>"};
      var grp=function(title,list){cur=title;var body="";list.forEach(function(q){var z=a.filter(q[1]);if(z.length)body+=row(q[0],st(z),q[1])});if(body)h+=head(title)+body+"</table>"};
      var mix=[];LT.forEach(function(L){PR.forEach(function(P){var z=a.filter(function(x){return L[1](x)&&P[1](x)});if(z.length>=10)mix.push([P[0]+", "+L[0],st(z),function(x){return L[1](x)&&P[1](x)}])})});
      mix.sort(function(x,y){return y[1].p-x[1].p});
      var good=mix.filter(function(q){return q[1].p>0}).slice(0,3),bad=mix.filter(function(q){return q[1].p<0}).slice(-3).reverse();
      if(good.length)h+=head("Где зарабатываешь (от 10 сделок)")+good.map(function(q){return row(q[0],q[1],q[2])}).join("")+"</table>";
      if(bad.length)h+=head("Где сливаешь (от 10 сделок)")+bad.map(function(q){return row(q[0],q[1],q[2])}).join("")+"</table>";
      grp("Вход: до конца окна",LT);grp("Цена входа",PR);
      grp("Сумма входа",[["до $2",function(x){return usd(x)<2}],["$2–5",function(x){return usd(x)>=2&&usd(x)<5}],["$5–10",function(x){return usd(x)>=5&&usd(x)<10}],["от $10",function(x){return usd(x)>=10}]]);
      grp("Как вышел",[["продал раньше",function(x){return !x.e}],["досидел до конца",function(x){return !!x.e}]]);
      grp("Сторона",[["UP",function(x){return x.s==="Up"}],["DOWN",function(x){return x.s==="Down"}]]);
      grp("Монета",["BTC","ETH","SOL","XRP","DOGE"].map(function(c){return[c,function(x){return String(x.m).toUpperCase()===c}]}));
      var hrs=[];for(var q0=0;q0<24;q0+=4)(function(f){hrs.push([pad(f)+":00–"+pad(f+4)+":00",function(x){var g0=new Date(x.t).getHours();return g0>=f&&g0<f+4}])})(q0);
      grp("Время суток",hrs);h+="<table>";
      if(SEL&&FL[SEL]){
        var z=a.filter(FL[SEL]),held=function(x){if(x.e||x.l===undefined)return undefined;var v=x.l-(Math.ceil(x.t/300000)*300000-x.t)/1000;return v>=0?v:undefined};
        var avg=function(list,f,d2,u){var v=list.map(f).filter(function(q){return q!==undefined&&q!==null&&isFinite(q)});return v.length?(v.reduce(function(m,q){return m+q},0)/v.length).toFixed(d2)+u:"—"};
        var W1=z.filter(function(x){return x.real>0}),L1=z.filter(function(x){return x.real<=0});
        h='<table><tr data-k="" style=cursor:pointer><th style=text-align:left>‹ назад</th></tr><tr><td style=text-align:left><b>'+esc(SEL)+"</b></td></tr></table>";
        h+="<table><tr><th style=text-align:left>В среднем</th><th>Плюсовые ("+W1.length+")</th><th>Минусовые ("+L1.length+")</th></tr>";
        [["Вошёл за, с до конца",function(x){return x.l},0," с"],["Цена входа",function(x){return x.o},1,"¢"],["Сумма входа",usd,2," $"],["Держал",held,0," с"],["Из них UP",function(x){return x.s?(x.s==="Up"?100:0):undefined},0,"%"]].forEach(function(q){h+="<tr><td style=text-align:left>"+q[0]+"</td><td>"+avg(W1,q[1],q[2],q[3])+"</td><td>"+avg(L1,q[1],q[2],q[3])+"</td></tr>"});
        h+="</table><table><tr><th>Время</th><th>Сторона</th><th>Откр.</th><th>Закр.</th><th>Вошёл за</th><th>Держал</th><th>Сумма</th><th>Профит</th></tr>";
        var n1=function(v,d2,u){return v===undefined||v===null?"—":Number(v).toFixed(d2)+u};
        z.slice().sort(function(x,y){return y.real-x.real}).forEach(function(x){var dt=new Date(x.t);h+="<tr><td>"+pad(dt.getDate())+"."+pad(dt.getMonth()+1)+" "+hms(x.t)+"</td><td>"+(x.s||"—")+"</td><td>"+n1(x.o,1,"")+"</td><td>"+n1(x.c,1,"")+"</td><td>"+n1(x.l,0," с")+"</td><td>"+n1(held(x),0," с")+"</td><td>"+n1(usd(x),2,"")+"</td>"+col(x.real)+"</tr>"});
        h+="<table>";
      }
    }
    el("pnL").innerHTML=h+"</table>";
  }
  box.classList.toggle("pnl",ON);setInterval(draw,500);
})();
// ───── оценка цены UP (итог = TWAP 60с, случайное блуждание, волатильность по свечам за час) ─────
var FV={p:null,move:null};
(function(){
  var sm=[],key="";
  function ncdf(x){var t=1/(1+0.2316419*Math.abs(x)),d=0.3989423*Math.exp(-x*x/2),p=d*t*(0.3193815+t*(-0.3565638+t*(1.781478+t*(-1.821256+t*1.330274))));return x>0?1-p:p}
  setInterval(function(){
    var now=Date.now()+skew,px=CH.cl.px;FV.p=FV.move=null;
    if(coin!==key){key=coin;sm=[]}
    if(!px||CH.cl.src==="cb")return;
    sm.push([now,px]);while(sm.length&&sm[0][0]<now-75000)sm.shift();
    var info=twInfo();if(!M||!info||now<M.openMs||now>=M.closeMs)return;
    FV.move=(info.ptb-px)/px*100;
    var cs=CH.bn.c.slice(-13,-1);if(cs.length<6)return;
    var v=cs.reduce(function(a,z){var r=Math.log(z.h/z.l);return a+r*r},0)/cs.length/(4*Math.LN2),sg=Math.sqrt(v/300)*px;
    var tau=(M.closeMs-now)/1000,mean=px,vr;
    if(tau>60)vr=sg*sg*(tau-60+20);
    else{
      var seen=sm.filter(function(q){return q[0]>=M.closeMs-60000}),el0=60-tau;
      if(el0>2&&(!seen.length||seen[0][0]>M.closeMs-60000+3000))return;
      var avg=seen.length?seen.reduce(function(a,q){return a+q[1]},0)/seen.length:px;
      mean=(el0*avg+tau*px)/60;vr=sg*sg*tau*tau*tau/10800;
    }
    if(vr>0)FV.p=Math.max(1,Math.min(99,ncdf((mean-info.ptb)/Math.sqrt(vr))*100));
  },500);
})();
// ───── 4: резкий ход Binance за 3 секунды ─────
(function(){
  var TH=0.05;try{var v=localStorage.getItem("impTh");if(v!==null)TH=Number(v)||0}catch(e){}
  var row=document.createElement("div");row.className="frow";row.style.cssText="width:100%;order:97";
  row.innerHTML='<span>Импульс Binance за 3 с, % (0 = выкл)</span><input id="impIn" type="number" step="0.01" min="0" style="width:70px">';
  el("menu").appendChild(row);el("impIn").value=TH;
  el("impIn").onchange=function(){TH=Math.max(0,Number(this.value)||0);try{localStorage.setItem("impTh",String(TH))}catch(e){}};
  var tag=document.createElement("div");tag.id="impTag";tag.style.cssText="display:none;position:fixed;left:30%;top:110px;transform:translateX(-50%);z-index:50;pointer-events:none;padding:8px 16px;color:#fff;font:bold 20px Verdana,sans-serif";
  document.body.appendChild(tag);
  var q=[],last=0,c0="";
  setInterval(function(){
    var now=Date.now(),b=CH.bn;
    if(c0!==coin){c0=coin;q=[]}
    if(!b.px||now-(b.tickAt||0)>1500){q=[];return}
    q.push([now,b.px]);while(q.length&&q[0][0]<now-3000)q.shift();
    var m=(b.px-q[0][1])/q[0][1]*100;
    if(TH>0&&Math.abs(m)>=TH&&now-last>5000){
      last=now;tag.textContent=(m>0?"▲":"▼")+" импульс "+pctTxt(m);tag.style.background=m>0?"#138a1e":"#c00000";tag.style.display="block";
      beep(m>0?"in":"err");setTimeout(function(){tag.style.display="none"},2000);
    }
  },100);
})();
// ───── режим рынка: «пила» или направленный ход (по минутным свечам Binance за 20 минут). Только подсказка ─────
(function(){
  var N=20,data=null,key="",busy=false,at=0;
  function tag(id){var h=el(id).parentNode.querySelector("h3"),d=document.createElement("span");d.style.cssText="margin-right:auto;white-space:nowrap;overflow:hidden;font:bold 12px Verdana,sans-serif;padding:0 7px;line-height:18px;color:#fff;display:none";h.insertBefore(d,h.lastElementChild);return d}
  var A=tag("cUp"),B=tag("cDn");
  function load(){
    if(coin!==key){key=coin;data=null;busy=false;at=0}
    if(busy||Date.now()-at<3000)return;busy=true;at=Date.now();var k0=key;
    fetch("https://fapi.binance.com/fapi/v1/klines?symbol="+k0+"USDT&interval=1m&limit=200").then(function(r){return r.json()}).then(function(a){
      if(k0!==key)return;busy=false;if(Array.isArray(a))data={t:Date.now(),c:a.map(function(r){return{o:+r[1],h:+r[2],l:+r[3],c:+r[4]}})};
    }).catch(function(){if(k0===key)busy=false});
  }
  function calc(c){
    var z=c.slice(-N),i,path=0,rng=0,body=0,up=0,dn=0;
    if(z.length<N)return null;
    var avg=c.reduce(function(a,x){return a+x.h-x.l},0)/c.length;
    for(i=0;i<N;i++){
      var x=z[i],r=x.h-x.l,u=x.h-Math.max(x.o,x.c),d=Math.min(x.o,x.c)-x.l;
      path+=Math.abs(x.c-(i?z[i-1].c:x.o));rng+=r;body+=Math.abs(x.c-x.o);
      // прокид: хвост больше половины свечи, и сама свеча не мелкая
      if(r>avg*0.8){if(u>r*0.5)up++;if(d>r*0.5)dn++}
    }
    var net=z[N-1].c-z[0].o;
    return{er:path?Math.abs(net)/path:0,wick:rng?1-body/rng:0,net:net,pct:net/z[0].o*100,up:up,dn:dn,vol:avg?rng/N/avg:1};
  }
  function put(d,text,bg){d.style.display="inline-block";d.textContent=text;d.style.background=bg}
  setInterval(function(){
    load();
    if(!data||Date.now()-data.t>15000){put(A,"режим: нет данных","#666");B.style.display="none";return}
    var m=calc(data.c);if(!m)return;
    var er=Math.round(m.er*100),text,bg;
    if(m.er>=0.45&&m.wick<0.55){text=(m.net>0?"▲ ДВИЖЕНИЕ ВВЕРХ":"▼ ДВИЖЕНИЕ ВНИЗ");bg=m.net>0?"#138a1e":"#c00000"}
    else if(m.er<0.2||m.up+m.dn>=6){text="⚠ ПИЛА";bg="#d97706"}
    else{text="НЕЯСНО";bg="#666"}
    if(m.vol<0.6)text+=" · тихо";else if(m.vol>1.6)text+=" · бешено";
    put(A,text,bg);
    put(B,"прямота "+er+" · прокиды ↑"+m.up+" ↓"+m.dn,"#444");
    A.title="за 20 минут: "+pctTxt(m.pct)+", прямота "+er+" из 100, хвосты "+Math.round(m.wick*100)+"%";
    B.title="прямота: 100 = цена шла в одну сторону, 0 = топталась. Прокиды: свечи с длинным хвостом вверх и вниз";
  },500);
})();
// ───── статистика окон у стакана ─────
var MS=null;
setInterval(function(){
  if(!M||!NAV||NAV.state!=="live"||win!==5){MS=null;return}
  var left=(M.closeMs-(Date.now()+skew))/1000,c0=coin,slug=M.slug;
  fetch("/api/mstat?t="+encodeURIComponent(tk)+"&coin="+c0+"&left="+left.toFixed(0)+"&up="+(V.Up.have?V.Up.ba:0)+"&dn="+(V.Down.have?V.Down.ba:0),{cache:"no-store"})
    .then(function(r){return r.json()}).then(function(j){if(M&&M.slug===slug&&coin===c0)MS=j}).catch(function(){MS=null});
},1000);
buildFoot();applyPal();drawBtns();connect();connectCl();connectBn();setInterval(ui,250);requestAnimationFrame(frame);
</script></body></html>`;

// ───────────────────────── сервер ─────────────────────────
// ───────────────────────── РЕАЛЬНАЯ торговля ─────────────────────────
// Включается ТОЛЬКО если заданы: DOM_LIVE=on, DOM_TOKEN (чужие не смогут торговать по ссылке), PRIVATE_KEY, FUNDER_ADDRESS (те же, что у бота).
// Даже тогда ордера уходят, только когда в браузере нажата кнопка «РЕАЛ» (двойное нажатие). Лимит одного ордера — DOM_MAX_USD (по умолчанию $10).
// Если страницу закрыли (нет опроса 20 с) — реал сам выключается.
const LIVE_ENV = process.env.DOM_LIVE === "on";
const MAX_USD = Number(process.env.DOM_MAX_USD ?? "10");
let clobSvc: any = null;
let sideEnum: any = { BUY: "BUY", SELL: "SELL" };
let liveErr = LIVE_ENV ? "подключаюсь к бирже…" : "выключено (задай DOM_LIVE=on)";
let armed = false, lastLivePoll = 0;
interface LOrd { id: string; slug: string; tokenId: string; tok: "Up" | "Down"; key: string; side: "BUY" | "SELL"; q: number; sz: number; matched: number; closeMs: number; fails: number }
const lOrders: LOrd[] = [];
const lPos = new Map<string, { n: number; avg: number; rlp?: number }>(); // avg — в долях (0..1); rlp — зафиксировано $ по текущей позиции (частичные закрытия)
const lRl = new Map<string, number>();
let lReal = 0;
const lHist: Array<{ t: number; real: number }> = [];
const resolved = new Map<string, number>(); // токен → итог 0 или 1
/** Считаем финрез и цену входа из реальных сделок Polymarket: сколько долларов ушло и пришло. */
function replay(rows: any[], done: Map<string, number>) {
  const rank = (x: any): number => (x.type === "REDEEM" ? 2 : x.side === "SELL" ? 1 : 0);
  const list = rows.filter((x) => /updown|up-or-down/.test(String(x.eventSlug ?? x.slug ?? ""))).sort((a, b) => a.timestamp - b.timestamp || rank(a) - rank(b));
  const held = new Map<string, { n: number; cost: number; rlp: number; cond: string; t: number }>();
  const hist: Array<{ t: number; real: number; m?: string; s?: string; n?: number; o?: number; c?: number }> = [], rl = new Map<string, number>();
  const sideOf = (x: any): string => { const o = String(x.outcome ?? "").trim().toLowerCase(); if (o === "up" || o === "yes") return "Up"; if (o === "down" || o === "no") return "Down"; const i = x.outcomeIndex === undefined || x.outcomeIndex === "" ? -1 : Number(x.outcomeIndex); return i === 0 ? "Up" : i === 1 ? "Down" : ""; };
  const info = (x: any) => ({ m: String(x.eventSlug ?? x.slug ?? "").split("-")[0].toUpperCase(), s: sideOf(x) });
  const add = (id: string, t: number, real: number): void => { hist.push({ t, real }); rl.set(id, (rl.get(id) ?? 0) + real); };
  for (const x of list) {
    const id = String(x.asset ?? ""), size = Number(x.size), usd = Number(x.usdcSize), t = Number(x.timestamp) * 1000;
    if (x.type === "TRADE" && x.side === "BUY") {
      const h: any = held.get(id) ?? { n: 0, cost: 0, rlp: 0, cond: String(x.conditionId), t };
      if (h.t0 === undefined) { const sl = String(x.eventSlug ?? x.slug ?? ""), st = Number(sl.match(/(\d{9,})$/)?.[1]); h.t0 = t; h.left = st ? st + (sl.includes("-15m-") ? 900 : 300) - t / 1000 : undefined; }
      h.side = h.side || sideOf(x); h.coin = h.coin || info(x).m; h.n += size; h.cost += usd; h.t = t; held.set(id, h);
    } else if (x.type === "REDEEM" && !id) {
      let cost = 0, last = "", cnt = 0, left: number | undefined, side = "", coinM = "";
      for (const [k, h] of held) if (h.cond === String(x.conditionId)) { cost += h.cost; cnt += h.n; left = (h as any).left; side = (h as any).side; coinM = (h as any).coin; last = k; held.delete(k); }
      if (last) { add(last, t, usd - cost); Object.assign(hist[hist.length - 1], info(x), { m: coinM, s: side, e: 1, n: cnt, o: cnt ? cost / cnt * 100 : undefined, l: left }); }
    } else {
      const h = held.get(id);
      if (!h || !(size > 0)) continue;
      const take = Math.min(size, h.n), part = h.cost * take / h.n, real = usd * take / size - part;
      h.n -= take; h.cost -= part; h.rlp += real; add(id, t, real); Object.assign(hist[hist.length - 1], info(x), { n: take, o: part / take * 100, c: usd / size * 100, l: (h as any).left, s: (h as any).side || sideOf(x) });
      if (h.n < 0.01) held.delete(id);
    }
  }
  for (const [id, h] of held) { const r = done.get(id); if (r !== undefined) { add(id, h.t, r * h.n - h.cost); Object.assign(hist[hist.length - 1], { o: h.cost / h.n * 100, l: (h as any).left, s: (h as any).side, m: (h as any).coin, n: h.n, e: 1 }); held.delete(id); } } // сгоревшие/невыкупленные
  hist.sort((a, b) => a.t - b.t);
  return { hist, held, rl };
}
/** Вся история кошелька постранично (для экспорта). Адрес кошелька в файл не попадает. */
async function exportAll(): Promise<any> {
  const activity: any[] = [];
  let error = "", cursor = "";
  if (MOCK || !FUNDER_ADDR) return { error: "реальный кошелёк не подключён", closes: [], open: [], activity };
  try {
    for (let page = 0, retry = 0; page < 200; page++) {
      const r = await fetch(DATA_V2 + "/activity?user=" + FUNDER_ADDR + "&type=TRADE,REDEEM&limit=1000&start=1" + (cursor ? "&cursor=" + encodeURIComponent(cursor) : ""), { signal: AbortSignal.timeout(15000) });
      if (r.status === 429 && retry++ < 5) { await new Promise((ok) => setTimeout(ok, 1000 * (Number(r.headers.get("retry-after")) || 2))); page--; continue; }
      if (!r.ok) { error = "Polymarket http " + r.status; break; }
      const body: any = await r.json();
      for (const a of body.data ?? []) activity.push({ type: a.type, side: a.side, size: a.size, usdcSize: a.usdc_size, price: a.price, asset: a.token_id ?? "", conditionId: a.condition_id, outcome: a.outcome, outcomeIndex: a.outcome_index, eventSlug: a.event_slug, slug: a.slug, timestamp: a.timestamp });
      cursor = body.pagination?.next_cursor ?? "";
      if (!cursor) break;
    }
    if (cursor && !error) error = "история слишком длинная, скачана не вся";
  } catch (e: any) { error = String(e?.message ?? e); }
  // пересчёт идёт от старых записей к новым
  const x = replay([...activity].sort((a, b) => Number(a.timestamp) - Number(b.timestamp) || (a.side === "BUY" ? -1 : 1)), resolved);
  // open — куплено и не продано/не выкуплено: тут же прячутся сгоревшие проигрыши
  const open = [...x.held].map(([asset, h]: [string, any]) => ({ asset, shares: h.n, cost: h.cost, boughtAt: h.t, side: h.side, coin: h.coin, left: h.left }));
  return { error, closes: x.hist, open, activity };
}
let actBusy = false;
async function syncActivity(): Promise<void> {
  if (!clobSvc || MOCK || !IS_PROD || !FUNDER_ADDR || actBusy) return;
  actBusy = true;
  try {
    const r = await fetch(DATA_V2 + "/activity?user=" + FUNDER_ADDR + "&type=TRADE,REDEEM&limit=500", { signal: AbortSignal.timeout(5000) });
    if (!r.ok) { console.log("[dom] activity v2: http " + r.status); return; }
    const body: any = await r.json();
    const rows = (body.data ?? []).map((a: any) => ({
      type: a.type, side: a.side, size: a.size, usdcSize: a.usdc_size, asset: a.token_id ?? "",
      conditionId: a.condition_id, outcome: a.outcome, outcomeIndex: a.outcome_index, eventSlug: a.event_slug, slug: a.slug, timestamp: a.timestamp,
    }));
    const x = replay(rows, resolved);
    lHist.length = 0; lHist.push(...x.hist);
    lRl.clear(); for (const [k, v] of x.rl) lRl.set(k, v);
    for (const [id, h] of x.held) {
      const p = lPos.get(id);
      if (p && p.n > 0 && Math.abs(p.n - h.n) < 0.02) { p.avg = h.cost / h.n; p.rlp = h.rlp; } // цена входа ровно как у Polymarket
    }
  } catch { /* */ } finally { actBusy = false; }
}
setInterval(() => { void syncActivity(); }, 2000);
const settled = new Set<string>();
let posVal: number | null = null; // стоимость открытых позиций на счёте, $
let liveQ: Promise<unknown> = Promise.resolve();
const tokQ = new Map<string, Promise<unknown>>();
/** Ордера по одному токену идут строго по очереди, а по разным (Up и Down) — одновременно: выход из двух поз не ждёт друг друга. */
function runTok<T>(tokKey: string, fn: () => Promise<T>): Promise<T> {
  const prev = tokQ.get(tokKey) ?? Promise.resolve();
  const p = prev.then(fn, fn);
  tokQ.set(tokKey, p.catch(() => undefined));
  return p;
}
function tokKeyOf(b: any): string {
  const mk = mkOf(String(b.key ?? ""), String(b.slug ?? ""));
  if (!mk) return "x";
  return b.tok === "Down" ? mk.m.downTokenId : mk.m.upTokenId;
}
/** Снимок стакана из нашего потока — позволяет не ходить за стаканом по REST (быстрый путь у clob.ts). */
function snapOf(tokenId: string): { bid: number | null; ask: number | null; ageMs: number } | undefined {
  const lb = books.get(tokenId);
  if (!lb || !lb.seeded) return undefined;
  let bid = -1, ask = 1e9;
  for (const k of lb.bids.keys()) if (k > bid) bid = k;
  for (const k of lb.asks.keys()) if (k < ask) ask = k;
  return { bid: bid >= 0 ? bid / 1000 : null, ask: ask < 1e9 ? ask / 1000 : null, ageMs: Date.now() - wsLastEvent };
}
const warmSeen = new Map<string, number>(); // slug → когда последний раз смотрели
setInterval(() => {
  if (!clobSvc || MOCK) return;
  const ids: string[] = [];
  for (const [slug, t] of warmSeen) {
    if (Date.now() - t > 10 * 60_000) { warmSeen.delete(slug); continue; }
    const mk = mktAll.get(slug);
    if (mk) ids.push(mk.m.upTokenId, mk.m.downTokenId);
  }
  if (ids.length) void Promise.resolve(clobSvc.warmMeta?.(ids)).catch(() => undefined);
}, 15_000);
let lastOrdMs: number | null = null, lastMktMs: number | null = null, lastLimMs: number | null = null;
interface LPend { id: number; slug: string; key: string; tok: "Up" | "Down"; tokenId: string; q: number; dir: "down" | "up"; n: number }
const lPend: LPend[] = [];
let pendSeq = 0;
const lTrig = new Map<string, { tp: number | null; sl: number | null; tok: "Up" | "Down"; key: string; slug: string }>();
interface LEv { id: number; kind: string; msg: string }
const lEvents: LEv[] = [];
let evSeq = 0;
function pushEv(kind: string, msg: string): void { lEvents.push({ id: ++evSeq, kind, msg }); while (lEvents.length > 50) lEvents.shift(); }

const lastFillAt = new Map<string, number>();
function applyL(tokenId: string, side: "BUY" | "SELL", px: number, n: number): void {
  lastFillAt.set(tokenId, Date.now());
  const p = lPos.get(tokenId) ?? { n: 0, avg: 0 };
  const sign = side === "BUY" ? 1 : -1;
  let real = 0;
  if (p.n === 0 || (p.n > 0) === (sign > 0)) {
    const tot = Math.abs(p.n) + n;
    p.avg = (p.avg * Math.abs(p.n) + px * n) / tot;
    p.n += sign * n;
  } else {
    const cl = Math.min(n, Math.abs(p.n));
    real = cl * (p.n > 0 ? px - p.avg : p.avg - px);
    p.rlp = (p.rlp ?? 0) + real;
    p.n += sign * cl;
    const rest = n - cl;
    if (Math.abs(p.n) < 1e-9) { p.n = 0; p.avg = 0; }
    if (rest > 1e-9) { p.n = sign * rest; p.avg = px; p.rlp = 0; }
  }
  riskCheck(real, p.rlp ?? 0);
  if (Math.abs(p.n) < 0.01) { p.n = 0; p.avg = 0; p.rlp = 0; } // «пыль» меньше 0.01 акции считаем закрытой позицией
  lPos.set(tokenId, p);
  if (p.n === 0) lTrig.delete(tokenId);
  lReal += real;
  lRl.set(tokenId, (lRl.get(tokenId) ?? 0) + real);
}
/** У биржи поля making/taking перепутаны: определяем, где акции, а где доллары, по правдоподобной цене (0..1], ближайшей к ожидаемой. */
function resolveFill(f1: number, f2: number, ref: number): { sh: number; avg: number } {
  const opts: Array<{ sh: number; avg: number }> = [];
  if (f1 > 0 && f2 > 0) {
    if (f2 / f1 <= 1.0001) opts.push({ sh: f1, avg: f2 / f1 });
    if (f1 / f2 <= 1.0001) opts.push({ sh: f2, avg: f1 / f2 });
  }
  if (!opts.length) return { sh: 0, avg: ref };
  opts.sort((a, b) => Math.abs(a.avg - ref) - Math.abs(b.avg - ref));
  return opts[0];
}
function fakeClob(): any {
  let id = 1, failLeft = Number(process.env.DOM_FAKE_FAIL ?? "0");
  const od = new Map<string, any>();
  return {
    async placeLimitOrder(p: any) { if (p.side === "BUY" && failLeft > 0) { failLeft--; throw new Error("no orders found to match with FAK order"); } const px = p.side === "BUY" ? Math.min(0.99, p.price + 0.01) : Math.max(0.01, p.price - 0.01); const sh = p.side === "SELL" && process.env.DOM_FAKE_PARTIAL ? Math.min(p.size, 4) : p.size; return { status: "matched", filledSize: String(sh * px), filledUsdc: String(sh), orderId: "t" + id++ }; },
    async placeGtcLimitOrder(p: any) { const o = "g" + id++; od.set(o, { size_matched: "0", status: "LIVE" }); return { status: "live", orderId: o }; },
    async getOrder(o: string) { return od.get(o) ?? { size_matched: "0", status: "CANCELED" }; },
    async cancelOrders(ids: string[]) { for (const o of ids) od.set(o, { size_matched: "0", status: "CANCELED" }); return {}; },
  };
}
function connectUser(): void {
  const c = clobSvc.getApiCreds();
  const sock = new WebSocket(USER_WS_URL);
  let ping: NodeJS.Timeout | null = null;
  sock.on("open", () => {
    sock.send(JSON.stringify({ type: "user", auth: { apiKey: c.key, secret: c.secret, passphrase: c.passphrase } }));
    ping = setInterval(() => { try { sock.send("PING"); } catch { /* */ } }, 10_000);
    console.log("[dom] личный поток ордеров подключён");
  });
  sock.on("message", (d) => {
    try {
      const j = JSON.parse(d.toString());
      for (const e of Array.isArray(j) ? j : [j]) {
        if (e.event_type !== "order") continue;
        const o = lOrders.find((x) => x.id === e.id);
        if (!o) continue;
        const m = Number(e.size_matched ?? 0);
        if (m > o.matched) {
          applyL(o.tokenId, o.side, o.q / 100, m - o.matched);
          pushEv(o.side === "BUY" ? "in" : "out", `Лимитка исполнена: ${o.tok} ${(m - o.matched).toFixed(2)} @ ${o.q}¢`);
          o.matched = m;
        }
        if (e.type === "CANCELLATION" || o.matched >= o.sz - 1e-9) lOrders.splice(lOrders.indexOf(o), 1);
      }
    } catch { /* PONG */ }
  });
  sock.on("close", () => { if (ping) clearInterval(ping); setTimeout(connectUser, 1000); });
  sock.on("error", () => { try { sock.close(); } catch { /* */ } });
}
async function initLive(): Promise<void> {
  if (!LIVE_ENV) return;
  if (!TOKEN) { liveErr = "реал отказан: задай DOM_TOKEN (иначе любой, кто знает ссылку, сможет торговать твоими деньгами) и открывай ?t=<токен>"; console.log("[dom] " + liveErr); return; }
  if (MOCK) { clobSvc = fakeClob(); liveErr = ""; console.log("[dom] РЕАЛ в тестовом режиме: фейковая биржа"); return; }
  const miss = ["PRIVATE_KEY"].filter((k) => !process.env[k]);
  if (!process.env.FUNDER_ADDRESS && !process.env.PROFILE_ADDRESS) miss.push("FUNDER_ADDRESS");
  if (miss.length) { liveErr = "не заданы переменные: " + miss.join(", "); console.log("[dom] реал: " + liveErr); return; }
  try {
    const { ClobService } = await import("./clob.js");
    const { createLogger } = await import("./logger.js");
    const cc: any = await import("@polymarket/clob-client-v2");
    sideEnum = cc.Side;
    const k = process.env.CLOB_API_KEY, sc = process.env.CLOB_API_SECRET, ps = process.env.CLOB_API_PASSPHRASE;
    clobSvc = await ClobService.init({
      host: CLOB_HOST,
      rpcUrl: process.env.RPC_URL,
      chainId: Number(process.env.CHAIN_ID ?? "137"),
      privateKey: process.env.PRIVATE_KEY!,
      signatureType: Number(process.env.SIGNATURE_TYPE ?? "1"),
      funderAddress: process.env.FUNDER_ADDRESS ?? process.env.PROFILE_ADDRESS,
      apiCreds: k && sc && ps ? { key: k, secret: sc, passphrase: ps } : undefined,
    }, (createLogger as any)(false));
    liveErr = "";
    (clobSvc as any).client.resolveTransactionsHashes = async (r: unknown) => r;
    connectUser();
    // Ключи биржи (те же, что для торговли) нужны ещё и для настоящего Chainlink-потока Polymarket — берём их, если отдельно не заданы
    if (!(PM_KEY && PM_SECRET && PM_PASS)) {
      try {
        const cr = clobSvc.getApiCreds?.();
        if (cr?.key && cr?.secret && cr?.passphrase) {
          PM_KEY = cr.key; PM_SECRET = cr.secret; PM_PASS = cr.passphrase; clForceRtds = false; clErr = "";
          console.log("[dom] Chainlink: беру API-ключи от торгового доступа");
          try { clSock?.close(); } catch { /* */ }
        }
      } catch { /* */ }
    }
    console.log("[dom] РЕАЛ: подключено к бирже (ордера пойдут только после кнопки РЕАЛ в браузере)");
  } catch (e) {
    liveErr = "не подключился к бирже: " + (e as Error).message;
    console.log("[dom] реал: " + liveErr);
  }
}
/** Позиции берём и с самой биржи (data-api): после перезапуска сервера или покупки вне терминала их можно продать кнопкой Д, и «хвосты» не теряются. */
const FUNDER_ADDR = process.env.FUNDER_ADDRESS ?? process.env.PROFILE_ADDRESS ?? "";
let posSyncOk = false;
let balUsd: number | null = null;
async function syncBal(): Promise<void> {
  if (!clobSvc) return;
  if (MOCK) { balUsd = 40; return; }
  try {
    const r: any = await (clobSvc as any).client.getBalanceAllowance({ asset_type: "COLLATERAL" });
    const v = Number(r?.balance);
    if (Number.isFinite(v)) balUsd = v / 1e6;
  } catch { /* */ }
}
setInterval(() => { void syncBal(); }, 5000);
async function syncPositions(): Promise<void> {
  if (!clobSvc || MOCK || !IS_PROD || !FUNDER_ADDR) return;
  try {
    const arr: any[] = [];
    let cursor = "";
    for (let page = 0; page < 10; page++) {
      const u = DATA_V2 + "/positions?user=" + FUNDER_ADDR +
        (cursor ? "&cursor=" + encodeURIComponent(cursor) : "&status=OPEN&filter_type=TOKENS&filter_amount=0.01&limit=500");
      const r = await fetch(u, { signal: AbortSignal.timeout(5000) });
      if (!r.ok) { console.log("[dom] positions v2: http " + r.status); return; }
      const body: any = await r.json();
      for (const p of body.data ?? []) arr.push({
        asset: p.token_id, size: p.current_size, avgPrice: p.avg_price,
        curPrice: p.current_price, currentValue: p.current_value, redeemable: p.redeemable,
      });
      cursor = body.pagination?.next_cursor ?? "";
      if (!cursor) break;
    }
    if (cursor) return; // список неполный: позиции не трогаем
    const known = new Set<string>();
    for (const m of mktAll.values()) { known.add(m.m.upTokenId); known.add(m.m.downTokenId); }
    const seen = new Set<string>();
    for (const x of arr) if (x.redeemable && (Number(x.curPrice) === 0 || Number(x.curPrice) === 1)) resolved.set(String(x.asset), Number(x.curPrice));
    posVal = arr.reduce((a, x) => a + (Number(x.currentValue) || 0), 0);
    for (const x of arr) {
      const id = String(x.asset ?? "");
      if (!known.has(id)) continue;
      const size = Number(x.size), avg = Number(x.avgPrice);
      if (!(size > 0)) continue;
      seen.add(id);
      if (settled.has(id)) continue;
      const cur = Number(x.curPrice), held = lPos.get(id);
      if (x.redeemable && (cur === 0 || cur === 1)) { // окно рассчитано: фиксируем выигрыш или проигрыш
        if (held && held.n > 0) applyL(id, "SELL", cur, held.n);
        settled.add(id); continue;
      }
      if (Date.now() - (lastFillAt.get(id) ?? 0) < 15_000) continue; // свежую сделку не перетираем — API отстаёт на несколько секунд
      const loc = lPos.get(id);
      if (!loc || loc.n <= 0 || Math.abs(loc.n - size) > 0.005) lPos.set(id, { n: size, avg: loc && loc.n > 0 ? loc.avg : (avg > 0 && avg < 1 ? avg : 0.5), rlp: loc && loc.n > 0 ? loc.rlp : 0 });
    }
    for (const [id, p] of [...lPos]) {
      if (p.n > 0 && known.has(id) && !seen.has(id) && Date.now() - (lastFillAt.get(id) ?? 0) > 20_000) { lPos.set(id, { n: 0, avg: 0 }); lTrig.delete(id); }
    }
    if (!posSyncOk) { posSyncOk = true; console.log("[dom] позиции синхронизируются со счётом Polymarket"); }
  } catch { /* */ }
}
setInterval(() => { if (clobSvc) void syncPositions(); }, 4000);
function tokIdOf(key: string, tok: string): string | null {
  const mk = markets.get(key);
  if (!mk) return null;
  return tok === "Down" ? mk.m.downTokenId : mk.m.upTokenId;
}
function liveState(key: string, slug: string, since: number): any {
  const mk = mkOf(key, slug);
  const pos: any = { Up: { n: 0, avg: 0 }, Down: { n: 0, avg: 0 } };
  const rl: any = { Up: 0, Down: 0 };
  if (mk) for (const t of ["Up", "Down"] as const) {
    const id = t === "Up" ? mk.m.upTokenId : mk.m.downTokenId;
    const p = lPos.get(id);
    if (p && Math.abs(p.n) >= 0.01) pos[t] = { n: p.n, avg: p.avg * 100, rlp: p.rlp ?? 0 };
    rl[t] = lRl.get(id) ?? 0;
  }
  const tpsl: any = { Up: { tp: null, sl: null }, Down: { tp: null, sl: null } };
  if (mk) for (const t of ["Up", "Down"] as const) { const tr = lTrig.get(t === "Up" ? mk.m.upTokenId : mk.m.downTokenId); if (tr) tpsl[t] = { tp: tr.tp, sl: tr.sl }; }
  const orders = lOrders.filter((o) => mk && o.slug === mk.m.eventSlug).map((o) => ({ id: o.id, tok: o.tok, side: o.side, q: o.q, sz: o.sz, rem: Math.max(0, o.sz - o.matched) }));
  const pend = lPend.filter((o) => mk && o.slug === mk.m.eventSlug).map((o) => ({ id: o.id, tok: o.tok, q: o.q, n: o.n, dir: o.dir }));
  return { risk, eq: balUsd !== null && posVal !== null ? balUsd + posVal : null, bal: balUsd, pend, on: !!clobSvc, armed, maxUsd: MAX_USD, err: liveErr, real: lReal, pos, rl, orders, tpsl, ping: pmPing, ordMs: lastOrdMs, mktMs: lastMktMs, limMs: lastLimMs, evMax: evSeq, events: lEvents.filter((e) => e.id > since) };
}
function freeShares(tokenId: string): number {
  const p = lPos.get(tokenId);
  const held = p && p.n > 0 ? p.n : 0;
  const locked = lOrders.filter((o) => o.tokenId === tokenId && o.side === "SELL").reduce((a, o) => a + (o.sz - o.matched), 0);
  return Math.max(0, held - locked);
}
// секундомер: каждый запрос к бирже во время ордера — чтобы видеть, где именно время
const reqStart = new WeakMap<object, number>();
let reqLog: Array<{ at: number; ms: number; what: string }> = [];
diag.subscribe("http.client.request.start", (m: any) => { reqStart.set(m.request, Date.now()); });
diag.subscribe("http.client.response.finish", (m: any) => {
  const t = reqStart.get(m.request);
  if (t === undefined || !String(m.request.getHeader?.("host") ?? "").startsWith("clob.")) return;
  reqLog.push({ at: t, ms: Date.now() - t, what: `${m.request.method} ${String(m.request.path).split("?")[0].slice(0, 24)} ${m.response.statusCode}` });
  if (reqLog.length > 200) reqLog = reqLog.slice(-100);
});
async function liveOrder(b: any): Promise<any> {
  const t0 = Date.now();
  const trace = (): string => {
    const l = reqLog.filter((x) => x.at >= t0).map((x) => `${x.what} ${x.ms}мс`);
    const out = ` ⏱ всего на сервере ${Date.now() - t0}мс, запросов ${l.length}: ${l.slice(0, 25).join(" | ")}`;
    console.log("[dom]" + out);
    return out;
  };
  try { const r = await liveOrderRaw(b); r.msg += trace(); return r; }
  catch (e) { throw new Error((e as Error).message + trace()); }
}
async function liveOrderRaw(b: any): Promise<any> {
  if (!clobSvc) throw new Error("реал не включён: " + liveErr);
  if (!armed) throw new Error("реал выключен — нажми кнопку РЕАЛ");
  const key = String(b.key ?? "");
  const mk = mkOf(key, String(b.slug ?? ""));
  if (!mk) throw new Error("рынок не найден");
  const tOrd0 = Date.now();
  const tok: "Up" | "Down" = b.tok === "Down" ? "Down" : "Up";
  const tokenId = tok === "Up" ? mk.m.upTokenId : mk.m.downTokenId;
  const side: "BUY" | "SELL" = b.side === "SELL" ? "SELL" : "BUY";
  if (side === "BUY") riskGuard();
  const nRaw = Number(b.n);
  let n = Math.floor(nRaw);
  const sellAll = b.side === "SELL" && b.kind !== "lim"; // рыночная продажа: берём точное число акций (с дробной частью), иначе остаётся «хвост»
  if (!sellAll && (!(n >= 1) || n > 5000)) throw new Error("плохой объём");
  if (!(b.side === "SELL") && mk.m.closeTimeMs <= Date.now()) throw new Error("окно уже закрыто — переключись «окно ▶» или «авто»");
  const bk = aggBook(tokenId);
  const bestBid = bk && bk.b.length ? bk.b[0][0] : null;
  const bestAsk = bk && bk.a.length ? bk.a[0][0] : null;
  const sd = sideEnum[side];
  if (b.kind === "lim") {
    const q = Math.round(Number(b.q));
    if (!(q >= 1 && q <= 99)) throw new Error("плохая цена");
    if (side === "BUY" && n * q / 100 > MAX_USD) throw new Error(`лимит ордера $${MAX_USD}: ${n} шт × ${q}¢ = $${(n * q / 100).toFixed(2)}`);
    if (side === "SELL") { const fr = freeShares(tokenId); if (fr < 1) throw new Error("нет свободных акций для продажи"); n = Math.min(n, Math.floor(fr)); }
    const r = await clobSvc.placeGtcLimitOrder({ tokenId, side: sd, price: q / 100, size: n, offsetPct: 0, allowBelowMin: true });
    if (!r.orderId) throw new Error("биржа не вернула номер ордера");
    lOrders.push({ id: r.orderId, slug: mk.m.eventSlug, tokenId, tok, key, side, q, sz: n, matched: 0, closeMs: mk.m.closeTimeMs, fails: 0 });
    lastOrdMs = lastLimMs = Date.now() - tOrd0;
    return { ok: true, ms: lastOrdMs, msg: `Лимитка ${side === "BUY" ? "на покупку" : "на продажу"} ${tok} ${n} @ ${q}¢ выставлена` };
  }
  // рыночная покупка на сумму в долларах
  if (side === "BUY" && Number(b.usd) > 0) {
    const usdB = Number(b.usd);
    if (usdB < 1) throw new Error("биржа не принимает рыночную покупку меньше $1");
    if (usdB > MAX_USD) throw new Error(`лимит ордера $${MAX_USD}`);
    let lastU = "нет аска в стакане";
    for (let k = 0; k < 4; k++) {
      const snap = snapOf(tokenId);
      const ask = snap?.ask ?? (bestAsk !== null ? bestAsk / 100 : null);
      if (ask === null) break;
      try {
        const r = await clobSvc.placeLimitOrder({ tokenId, side: sd, price: ask, size: usdB / ask, maxSlippagePct: 0.5, maxBuyPrice: 0.99, priceAtCap: true, cleanAmount: true, allowBelowMin: true, snapshot: snap });
        const f = resolveFill(Number(r?.filledSize ?? 0), Number(r?.filledUsdc ?? 0), ask);
        if (f.sh <= 0) throw new Error("не исполнилось");
        applyL(tokenId, "BUY", f.avg, f.sh);
        lastOrdMs = lastMktMs = Date.now() - tOrd0;
        return { ok: true, ms: lastOrdMs, msg: `Куплено ${tok} на $${(f.sh * f.avg).toFixed(2)}: ${f.sh.toFixed(2)} шт @ ${(f.avg * 100).toFixed(1)}¢ (${lastOrdMs} мс)`, fill: { px: f.avg * 100, n: f.sh } };
      } catch (e) {
        lastU = (e as Error).message;
        if (!/no orders|not.*match|fully filled|liquidity|не исполнилось|FAK/i.test(lastU)) break; // при неясной ошибке не повторяем, чтобы не купить дважды
        await new Promise((r2) => setTimeout(r2, 40));
      }
    }
    throw new Error("не купилось: " + lastU);
  }
  // рыночный (FAK)
  if (side === "BUY") {
    // «no orders found to match» бывает, когда цена ушла на тик между стаканом и биржей — не сдаёмся: берём свежий ask и пробуем снова
    // (каждая следующая попытка допускает чуть более высокую цену, но не дороже ask+9¢ и в пределах лимита ордера DOM_MAX_USD)
    let remainingB = n, got = 0, spent = 0, lastE = "";
    for (let k = 0; k < 7 && remainingB >= 1; k++) {
      const bkx = aggBook(tokenId);
      const askx = bkx && bkx.a.length ? bkx.a[0][0] : (k === 0 ? bestAsk : null);
      if (askx === null || askx === undefined) { lastE = "нет аска в стакане"; await new Promise((r2) => setTimeout(r2, 120)); continue; }
      const capC = Math.min(99, askx + 3 + k);
      if (remainingB * capC / 100 > MAX_USD) { if (got > 0) break; throw new Error(`лимит ордера $${MAX_USD}: ${remainingB} шт × ~${askx}¢ — уменьши объём`); }
      try {
        const r = await clobSvc.placeLimitOrder({ tokenId, side: sd, price: askx / 100, size: remainingB, maxSlippagePct: 0.5, maxBuyPrice: 0.99, priceAtCap: true, allowBelowMin: true, snapshot: snapOf(tokenId) });
        const f = resolveFill(Number(r?.filledSize ?? 0), Number(r?.filledUsdc ?? 0), askx / 100);
        if (f.sh <= 0) throw new Error("не исполнилось");
        applyL(tokenId, "BUY", f.avg, f.sh);
        got += f.sh; spent += f.sh * f.avg; remainingB -= f.sh;
      } catch (e) {
        lastE = (e as Error).message;
        reqLog.push({ at: Date.now(), ms: 0, what: "отказ: " + lastE.slice(0, 90) });
        if (/no orders|not.*match|fully filled|liquidity|не исполнилось|FAK/i.test(lastE)) { await new Promise((r2) => setTimeout(r2, 40)); continue; }
        break;
      }
    }
    if (got > 0) {
      lastOrdMs = lastMktMs = Date.now() - tOrd0;
      const part = remainingB >= 1 ? ` · докупить не удалось ${remainingB.toFixed(0)} шт (${lastE})` : "";
      return { ok: true, ms: lastOrdMs, msg: `Куплено ${tok} ${got.toFixed(2)} @ ${(spent / got * 100).toFixed(1)}¢ (${lastOrdMs} мс)${part}`, fill: { px: spent / got * 100, n: got } };
    }
    throw new Error("не купилось: " + (lastE || "нет ответа"));
  }
  if (b.exit) chaseKill(b, null);
  if (b.exit && lOrders.some((o) => o.tokenId === tokenId)) await liveCancel({ key: b.key, slug: b.slug, tok: b.tok }).catch(() => null); // снимаем лимитки тут же, без лишнего круга браузер↔сервер
  const have = lPos.get(tokenId);
  if (!have || have.n < 0.01) throw new Error("нет позиции по этому токену (ни в сделках терминала, ни на счёте Polymarket)");
  let remaining = Math.min(Number.isFinite(nRaw) && nRaw > 0 ? nRaw : have.n, have.n);
  let sold = 0, usd = 0, lastErr = "", minErr = false, toppedUp = false;
  const MINSZ = 5;
  for (let k = 0; (k < 14 || Date.now() - tOrd0 < 10_000) && k < 70 && remaining >= 0.01; k++) {
    const bk2 = aggBook(tokenId);
    const ref = Math.max(0.01, (bk2 && bk2.b.length ? bk2.b[0][0] : (bestBid ?? 1)) / 100);
    const sz = Math.floor(remaining * 100) / 100; // у биржи точность продажи — 2 знака
    if (sz < 0.01) break;
    try {
      const r = await clobSvc.placeLimitOrder({ tokenId, side: sd, price: ref, size: sz, maxSlippagePct: 99, allowBelowMin: true, snapshot: snapOf(tokenId) });
      const f = resolveFill(Number(r?.filledSize ?? 0), Number(r?.filledUsdc ?? 0), ref);
      if (f.sh <= 0) throw new Error("не исполнилось");
      applyL(tokenId, "SELL", f.avg, f.sh);
      sold += f.sh; usd += f.sh * f.avg; remaining -= f.sh;
      // часть ушла — сразу добиваем остаток по свежему стакану
    } catch (e) {
      lastErr = (e as Error).message;
      reqLog.push({ at: Date.now(), ms: 0, what: "отказ: " + lastErr.slice(0, 90) });
      if (/balance|allowance/i.test(lastErr)) {
        // биржа пишет реальный баланс (в микро-акциях): подгоняем размер под него
        const m = /balance[^0-9]*(\d{4,})/i.exec(lastErr);
        const actual = m ? Number(m[1]) / 1e6 : 0;
        if (actual > 0 && actual < sz && Date.now() - tOrd0 > 4000) { const p0 = lPos.get(tokenId); if (p0) p0.n = actual; remaining = Math.min(remaining, actual); continue; }
        await new Promise((r2) => setTimeout(r2, 150)); // токены после покупки приходят на счёт не сразу
      } else if (/minimum|min size|lower than|too small|below/i.test(lastErr)) {
        minErr = true;
        if (b.topup && !toppedUp) {
          // «пыль»: остаток меньше минимума биржи — докупаем недостающее, чтобы продать всё одним ордером
          toppedUp = true;
          const bk3 = aggBook(tokenId);
          const ask3 = bk3 && bk3.a.length ? bk3.a[0][0] : null;
          if (ask3 === null) { lastErr = "нет аска для докупки"; break; }
          const target = Math.max(MINSZ, Math.ceil(1.1 / Math.max(0.01, ref)));
          const need = Math.ceil(target - remaining);
          if (need > 0) {
            if (need * (ask3 + 3) / 100 > MAX_USD) { lastErr = "докупка превышает лимит ордера"; break; }
            const rb = await clobSvc.placeLimitOrder({ tokenId, side: sideEnum.BUY, price: ask3 / 100, size: need, maxSlippagePct: 0.5, maxBuyPrice: Math.min(0.99, ask3 / 100 + 0.03), priceAtCap: true, allowBelowMin: true }).catch((e3: Error) => ({ err: e3.message }));
            if ((rb as any).err) { lastErr = "докупка не прошла: " + (rb as any).err; break; }
            const fb = resolveFill(Number((rb as any)?.filledSize ?? 0), Number((rb as any)?.filledUsdc ?? 0), ask3 / 100);
            if (fb.sh <= 0) { lastErr = "докупка не исполнилась"; break; }
            applyL(tokenId, "BUY", fb.avg, fb.sh);
            remaining += fb.sh;
            await new Promise((r2) => setTimeout(r2, 2500)); // акции приходят на счёт с задержкой
            continue;
          }
        }
        break;
      } else if (/no orders|not.*match|fully filled|liquidity|не исполнилось/i.test(lastErr)) {
        await new Promise((r2) => setTimeout(r2, 80));
      } else break;
    }
  }
  if (sold > 0) {
    lastOrdMs = lastMktMs = Date.now() - tOrd0;
    const avgp = usd / sold;
    const left = remaining >= 0.01 ? ` · ОСТАЛОСЬ ${remaining.toFixed(2)} (${lastErr || "не хватило ликвидности"}) — нажми Д ещё раз` : "";
    return { ok: true, ms: lastOrdMs, msg: `Продано ${tok} ${sold.toFixed(2)} @ ${(avgp * 100).toFixed(1)}¢ (${lastOrdMs} мс)${left}`, fill: { px: avgp * 100, n: sold } };
  }
  throw new Error("продажа не прошла: " + lastErr + (minErr && !b.topup ? " · остаток меньше минимума биржи: нажми Shift+Д — докупит до минимума и продаст" : ""));
}
// ── «вход лимиткой в спред»: стоим лучшим бидом и переставляемся, пока не нальют ──
interface Chase { slug: string; key: string; tok: "Up" | "Down"; tokenId: string; n: number; done: number; cap: number; o: LOrd | null; busy: boolean; dead: boolean; fails: number; last: number; moves: number }
const chases = new Map<string, Chase>();
function chaseEnd(c: Chase, kind: string, why: string): void {
  chases.delete(c.tokenId);
  pushEv(kind, `В спред ${c.tok}: ${why} · налито ${(c.done + (c.o?.matched ?? 0)).toFixed(2)} из ${c.n}, перестановок ${c.moves}`);
}
/** Лучший чужой бид в центах (свою заявку не считаем, иначе будем перебивать сами себя). */
function otherBid(c: Chase): number | null {
  let best: number | null = null;
  for (const [k, v] of books.get(c.tokenId)?.bids ?? []) {
    const q = Math.floor(k / 10);
    const own = c.o && c.o.q === q ? c.o.sz - c.o.matched : 0;
    if (v - own > 0.5 && (best === null || q > best)) best = q;
  }
  return best;
}
async function chaseStep(c: Chase): Promise<void> {
  if (c.busy || !chases.has(c.tokenId)) return;
  const mk = mktAll.get(c.slug);
  const stop = c.dead || Date.now() < risk.until || !armed || !mk || mk.m.closeTimeMs <= Date.now();
  const bk = aggBook(c.tokenId);
  const ask = bk && bk.a.length ? bk.a[0][0] : null;
  const bid = otherBid(c);
  const filled = c.done + (c.o?.matched ?? 0);
  if (c.n - filled < 0.01) { chaseEnd(c, "in", "набрано"); return; }
  const target = ask === null || bid === null ? null : Math.max(1, Math.min(bid + 1, ask - 1));
  const gone = c.o !== null && !lOrders.includes(c.o);
  if (!stop && c.o && !gone && (bid === null || bid <= c.o.q)) return; // мы лучший бид, ждём
  if (!stop && Date.now() - c.last < 150) return;
  c.busy = true;
  try {
    if (c.o) { // сначала снять старую и узнать, сколько по ней налили, иначе можно купить дважды
      const o = c.o;
      const res: any = await clobSvc.cancelOrders([o.id]).catch(() => null);
      const r: any = await clobSvc.getOrder(o.id);
      if (!r) throw new Error("биржа не отдала старую заявку");
      const m = Number(r.size_matched ?? 0);
      if (m > o.matched) { applyL(o.tokenId, "BUY", o.q / 100, m - o.matched); o.matched = m; }
      const st = String(r.status ?? "").toUpperCase();
      if (!(res?.canceled?.includes?.(o.id) || st.startsWith("CANCEL") || st === "MATCHED" || o.matched >= o.sz - 1e-9)) return;
      const i = lOrders.indexOf(o); if (i >= 0) lOrders.splice(i, 1);
      c.done += o.matched; c.o = null;
    }
    const left = Math.floor((c.n - c.done) * 100) / 100;
    if (left < 0.01) { chaseEnd(c, "in", "набрано"); return; }
    if (stop || c.dead) { chaseEnd(c, "out", "снято"); return; }
    if (target === null) return;
    if (c.cap && target > c.cap) { chaseEnd(c, "err", `цена ушла выше ${c.cap}¢, бросил`); return; }
    if (left * target / 100 > MAX_USD) { chaseEnd(c, "err", `лимит ордера $${MAX_USD}`); return; }
    c.last = Date.now();
    const r = await clobSvc.placeGtcLimitOrder({ tokenId: c.tokenId, side: sideEnum.BUY, price: target / 100, size: left, offsetPct: 0, allowBelowMin: true });
    if (!r.orderId) throw new Error("нет номера ордера");
    c.o = { id: r.orderId, slug: c.slug, tokenId: c.tokenId, tok: c.tok, key: c.key, side: "BUY", q: target, sz: left, matched: 0, closeMs: mk!.m.closeTimeMs, fails: 0 };
    lOrders.push(c.o); c.moves++; c.fails = 0;
  } catch (e) {
    c.last = Date.now();
    if (++c.fails >= 3) chaseEnd(c, "err", `остановился: ${(e as Error).message.slice(0, 90)}. ПРОВЕРЬ лимитки`);
  } finally { c.busy = false; }
}
function checkChases(): void { for (const c of chases.values()) void chaseStep(c); }
setInterval(checkChases, 100);
function startChase(b: any): any {
  riskGuard();
  if (!clobSvc) throw new Error("реал не включён");
  if (!armed) throw new Error("реал выключен — нажми кнопку РЕАЛ");
  const mk = mkOf(String(b.key ?? ""), String(b.slug ?? ""));
  if (!mk || mk.m.closeTimeMs <= Date.now()) throw new Error("окно закрыто или не найдено");
  const tok: "Up" | "Down" = b.tok === "Down" ? "Down" : "Up";
  const tokenId = tok === "Up" ? mk.m.upTokenId : mk.m.downTokenId;
  const n = Math.floor(Number(b.n)), add = Math.round(Number(b.cap) || 0);
  if (!(n >= 1) || n > 5000) throw new Error("плохой объём");
  const bk = aggBook(tokenId);
  const ask = bk && bk.a.length ? bk.a[0][0] : null;
  if (ask === null) throw new Error("нет аска в стакане");
  if (n * ask / 100 > MAX_USD) throw new Error(`лимит ордера $${MAX_USD}`);
  const old = chases.get(tokenId);
  if (old && !old.dead) throw new Error("уже набираю на этой стороне (пробел — снять)");
  if (old) throw new Error("прошлый набор ещё снимается, нажми ещё раз");
  chases.set(tokenId, { slug: mk.m.eventSlug, key: mk.key, tok, tokenId, n, done: 0, cap: add > 0 ? Math.min(99, ask + add) : 0, o: null, busy: false, dead: false, fails: 0, last: 0, moves: 0 });
  checkChases();
  return { ok: true, msg: `Набираю ${tok} ${n} шт в спред${add > 0 ? `, не дороже ${Math.min(99, ask + add)}¢` : ""}` };
}
function chaseKill(b: any, q: number | null): number {
  const mk = mkOf(String(b.key ?? ""), String(b.slug ?? ""));
  let k = 0;
  for (const c of chases.values()) if (mk && c.slug === mk.m.eventSlug && (!b.tok || c.tok === b.tok) && (q === null || c.o?.q === q)) { c.dead = true; k++; }
  return k;
}
async function liveCancel(b: any): Promise<any> {
  if (!clobSvc) throw new Error("реал не включён");
  const key = String(b.key ?? "");
  const q = b.q === undefined ? null : Math.round(Number(b.q));
  const mkc = mkOf(key, String(b.slug ?? ""));
  const killed = chaseKill(b, q);
  const sel = lOrders.filter((o) => mkc && o.slug === mkc.m.eventSlug && (!b.tok || o.tok === b.tok) && (q === null || o.q === q));
  const pr = lPend.filter((o) => mkc && o.slug === mkc.m.eventSlug && (!b.tok || o.tok === b.tok) && (q === null || o.q === q));
  for (const o of pr) lPend.splice(lPend.indexOf(o), 1);
  if (!sel.length) return { ok: true, count: pr.length + killed };
  try { await clobSvc.cancelOrders(sel.map((o) => o.id)); } catch (e) { if (!/not found|cancel|matched|no order|does not exist/i.test((e as Error).message)) throw new Error("не отменилось: " + (e as Error).message); }
  for (const o of sel) { const i = lOrders.indexOf(o); if (i >= 0) lOrders.splice(i, 1); }
  void reconcile(sel); // ответ сразу, досчитываем исполнения в фоне
  return { ok: true, count: sel.length + pr.length };
}
async function reconcile(list: LOrd[]): Promise<void> {
  await Promise.all(list.map(async (o) => {
    try {
      const r: any = await clobSvc.getOrder(o.id);
      const m = Number(r?.size_matched ?? 0);
      if (m > o.matched) { applyL(o.tokenId, o.side, o.q / 100, m - o.matched); pushEv(o.side === "BUY" ? "in" : "out", `Лимитка исполнена: ${o.side === "BUY" ? "куплено" : "продано"} ${o.tok} ${(m - o.matched).toFixed(2)} @ ${o.q}¢`); o.matched = m; }
      const st = String(r?.status ?? "").toUpperCase();
      if (st.startsWith("CANCEL") || st === "MATCHED" || st === "EXPIRED" || o.matched >= o.sz - 1e-9) { const i = lOrders.indexOf(o); if (i >= 0) lOrders.splice(i, 1); }
      o.fails = 0;
    } catch {
      if (++o.fails >= 20) { const i = lOrders.indexOf(o); if (i >= 0) lOrders.splice(i, 1); }
    }
  }));
}
let reconciling = false;
setInterval(() => {
  if (armed && Date.now() - lastLivePoll > 60_000) { armed = false; lPend.length = 0; console.log("[dom] РЕАЛ выключен: от страницы нет сигнала 60 с (закрыта/уснула вкладка/нет сети)"); }
  if (clobSvc && lOrders.length) {
    for (const o of [...lOrders]) if (Date.now() > o.closeMs + 30_000) { const i = lOrders.indexOf(o); if (i >= 0) lOrders.splice(i, 1); }
    if (!reconciling) { reconciling = true; void reconcile([...lOrders]).finally(() => { reconciling = false; }); }
  }
}, 2000); // только подстраховка
async function livePend(b: any): Promise<any> {
  riskGuard();
  if (!clobSvc) throw new Error("реал не включён");
  if (!armed) throw new Error("реал выключен — нажми кнопку РЕАЛ");
  const mk = mkOf(String(b.key ?? ""), String(b.slug ?? ""));
  if (!mk) throw new Error("рынок не найден");
  if (mk.m.closeTimeMs <= Date.now()) throw new Error("окно уже закрыто");
  const tok: "Up" | "Down" = b.tok === "Down" ? "Down" : "Up";
  const tokenId = tok === "Up" ? mk.m.upTokenId : mk.m.downTokenId;
  const q = Math.round(Number(b.q)), n = Math.floor(Number(b.n));
  if (!(q >= 1 && q <= 99)) throw new Error("плохая цена");
  if (!(n >= 1) || n > 5000) throw new Error("плохой объём");
  if (n * (q + 3) / 100 > MAX_USD) throw new Error(`лимит ордера $${MAX_USD}: ${n} шт × ${q}¢ — уменьши объём`);
  const ex = lPend.findIndex((o) => o.slug === mk.m.eventSlug && o.tok === tok && o.q === q);
  if (ex >= 0) { lPend.splice(ex, 1); return { ok: true, removed: true }; }
  const bk = aggBook(tokenId);
  const ask = bk && bk.a.length ? bk.a[0][0] : null;
  lPend.push({ id: ++pendSeq, slug: mk.m.eventSlug, key: mk.key, tok, tokenId, q, n, dir: ask !== null && q > ask ? "up" : "down" });
  return { ok: true, removed: false };
}
setInterval(() => {
  if (!clobSvc || !armed || lPend.length === 0) return;
  for (const o of [...lPend]) {
    const mk = mktAll.get(o.slug);
    const drop = (): void => { const i = lPend.indexOf(o); if (i >= 0) lPend.splice(i, 1); };
    if (!mk || mk.m.closeTimeMs <= Date.now()) { drop(); continue; }
    const bk = aggBook(o.tokenId);
    const ask = bk && bk.a.length ? bk.a[0][0] : null;
    if (ask === null) continue;
    if (!(o.dir === "down" ? ask <= o.q : ask >= o.q)) continue;
    drop();
    runTok(o.tokenId, () => liveOrder({ key: o.key, slug: o.slug, tok: o.tok, side: "BUY", kind: "mkt", n: o.n }))
      .then((r: any) => pushEv("in", `ОТЛОЖКА сработала (${o.q}¢): ${r.msg}`))
      .catch((e: Error) => pushEv("err", `Отложка ${o.q}¢ не купила: ${e.message}`));
  }
}, 100);
async function liveTpsl(b: any): Promise<any> {
  if (!clobSvc) throw new Error("реал не включён");
  if (!armed) throw new Error("реал выключен — нажми кнопку РЕАЛ");
  const mk = mkOf(String(b.key ?? ""), String(b.slug ?? ""));
  if (!mk) throw new Error("рынок не найден");
  const tok: "Up" | "Down" = b.tok === "Down" ? "Down" : "Up";
  const tokenId = tok === "Up" ? mk.m.upTokenId : mk.m.downTokenId;
  const p = lPos.get(tokenId);
  if (!p || p.n < 0.01) throw new Error("нет позиции — тейк/стоп ставится на открытую покупку");
  const kind = b.kind === "sl" ? "sl" : "tp";
  const q = b.q === null || b.q === undefined ? null : Math.round(Number(b.q));
  if (q !== null && !(q >= 1 && q <= 99)) throw new Error("плохая цена");
  const bkT = aggBook(tokenId);
  const bidT = bkT && bkT.b.length ? bkT.b[0][0] : null;
  if (q !== null && bidT !== null && kind === "tp" && q <= bidT) throw new Error("тейк должен быть выше текущего bid " + bidT + "¢");
  if (q !== null && bidT !== null && kind === "sl" && q >= bidT) throw new Error("стоп должен быть ниже текущего bid " + bidT + "¢ (цена уже ушла)");
  const t = lTrig.get(tokenId) ?? { tp: null, sl: null, tok, key: mk.key, slug: mk.m.eventSlug };
  t[kind] = q;
  if (t.tp === null && t.sl === null) lTrig.delete(tokenId); else lTrig.set(tokenId, t);
  return { ok: true };
}
function checkTriggers(): void {
  if (!clobSvc || !armed || lTrig.size === 0) return;
  for (const [tokenId, t] of [...lTrig]) {
    const p = lPos.get(tokenId);
    if (!p || p.n <= 0) { lTrig.delete(tokenId); continue; }
    const bk = aggBook(tokenId);
    const bid = bk && bk.b.length ? bk.b[0][0] : null;
    if (bid === null) continue;
    const hit = t.tp !== null && bid >= t.tp ? "tp" : (t.sl !== null && bid <= t.sl ? "sl" : null);
    if (!hit || exiting.has(tokenId)) continue;
    lTrig.delete(tokenId);
    exiting.add(tokenId);
    const job = (): Promise<any> => liveOrder({ key: t.key, slug: t.slug, tok: t.tok, side: "SELL", kind: "mkt", n: p.n, exit: true }); // exit: сначала снимет лимитки, чтобы акции не были заняты
    job().finally(() => exiting.delete(tokenId)).then((r: any) => { pushEv(hit, `${hit === "tp" ? "ТЕЙК-ПРОФИТ" : "СТОП-ЛОСС"} сработал: ${r.msg}`); }).catch((e: Error) => {
      pushEv("err", `${hit === "tp" ? "Тейк" : "Стоп"} не сработал: ${e.message}`);
      const mk = mktAll.get(t.slug);
      if (mk && mk.m.closeTimeMs > Date.now()) setTimeout(() => { if (!lTrig.has(tokenId)) lTrig.set(tokenId, t); }, 200); // пробуем снова
    });
  }
}
setInterval(checkTriggers, 100); // подстраховка, основная проверка — на каждом обновлении стакана
function readBody(req: http.IncomingMessage): Promise<any> {
  return new Promise((resolve, reject) => {
    let d = "";
    req.on("data", (c) => { d += c; if (d.length > 10_000) { reject(new Error("big")); req.destroy(); } });
    req.on("end", () => { try { resolve(d ? JSON.parse(d) : {}); } catch { reject(new Error("bad json")); } });
    req.on("error", reject);
  });
}
const jsonOut = (res: http.ServerResponse, o: any): void => { res.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" }); res.end(JSON.stringify(o)); };

// ───── риск-менеджер ─────
const RISK_FILE = process.env.DOM_RISK_FILE ?? "risk.json";
const risk = { loss: Number(process.env.DOM_RISK_LOSS ?? "3"), min: Number(process.env.DOM_RISK_MIN ?? "120"), until: 0 };
try { Object.assign(risk, JSON.parse(fs.readFileSync(RISK_FILE, "utf8"))); } catch { /* файла ещё нет */ }
function riskSave(): void { try { fs.writeFileSync(RISK_FILE, JSON.stringify(risk)); } catch (e) { console.log("[dom] риск не сохранился:", (e as Error).message); } }
function riskGuard(): void {
  const left = risk.until - Date.now();
  if (left > 0) throw new Error("РИСК-МЕНЕДЖЕР: торговля закрыта ещё " + Math.ceil(left / 60_000) + " мин");
}
function riskCheck(real: number, total: number): void {
  if (!(risk.loss > 0) || real >= 0 || total > -risk.loss + 1e-9 || Date.now() < risk.until) return;
  risk.until = Date.now() + risk.min * 60_000;
  riskSave();
  pushEv("sl", "СТОП ПО РИСКУ: минус $" + (-total).toFixed(2) + ", покупки закрыты на " + risk.min + " мин");
  lPend.length = 0;
  for (const c of chases.values()) c.dead = true;
  // снимаем лимитки на покупку (и те, что ещё были в пути)
  void Promise.allSettled([...inflight]).then(async () => {
    const buys = lOrders.filter((o) => o.side === "BUY");
    if (!buys.length) return;
    try { await clobSvc.cancelOrders(buys.map((o) => o.id)); await reconcile(buys); }
    catch { pushEv("err", "Лимитки на покупку не снялись, проверь руками"); }
  });
}
const exiting = new Set<string>(); // токены, по которым выход уже летит
const inflight = new Set<Promise<any>>(); // лимитки на покупку, которые сейчас в пути
// ───── статистика окон: что стоило и чем кончилось (пишет круглые сутки, 5-минутные окна всех монет) ─────
const STATS_FILE = process.env.DOM_STATS_FILE ?? (fs.existsSync("/data") ? "/data/mkt_stats.jsonl" : "mkt_stats.jsonl");
const SNAPS = [240, 180, 120, 90, 60, 30, 15];
/** [ask UP ¢, ask DOWN ¢, цена минус цель %, прямота 0..1] */
type Snap = [number, number, number | null, number | null];
interface Win { s: string; c: string; t: number; w: number; p: Record<string, Snap> }
const wins: Win[] = [];
try { for (const l of fs.readFileSync(STATS_FILE, "utf8").split("\n")) { if (l) try { wins.push(JSON.parse(l)); } catch { /* битая строка */ } } } catch { /* файла ещё нет */ }
const winOpen = new Map<string, { c: string; t: number; up: string; p: Record<string, Snap>; took: Set<number>; tried: number }>();
const erNow = new Map<string, number>();
async function coinEr(short: string): Promise<number | null> {
  const a = await binGet(`/api/v3/klines?symbol=${short}USDT&interval=1m&limit=20`);
  if (!Array.isArray(a) || a.length < 20) return null;
  let path = 0, prev = Number(a[0][1]);
  for (const r of a) { const c = Number(r[4]); path += Math.abs(c - prev); prev = c; }
  const er = path ? Math.abs(prev - Number(a[0][1])) / path : 0;
  erNow.set(short, er);
  return er;
}
async function takeSnap(slug: string, b: number): Promise<void> {
  const w = winOpen.get(slug);
  if (!w) return;
  try {
    const r = await fetch(`${CLOB_HOST}/book?token_id=${w.up}`, { signal: AbortSignal.timeout(3000) });
    const ob: any = await r.json();
    const bids = (ob.bids ?? []).map((o: any) => Number(o.price)), asks = (ob.asks ?? []).map((o: any) => Number(o.price));
    if (!bids.length || !asks.length) return;
    const cl = clS(w.c);
    const open = cl.tw.find((x) => x[0] >= w.t - 300_000);
    const live = Date.now() - (pmBy.get(w.c) ?? 0) < 5000;
    const dist = live && cl.px && open && open[0] < w.t - 297_000 ? (cl.px - open[1]) / open[1] * 100 : null;
    w.p[String(b)] = [Math.round(Math.min(...asks) * 100), Math.round((1 - Math.max(...bids)) * 100), dist, await coinEr(w.c)];
  } catch { /* пропускаем этот срез */ }
}
if (!MOCK) setInterval(() => {
  const now = Date.now();
  for (const c of COINS) {
    const mk = markets.get(keyOf(c.short, 5));
    if (!mk) continue;
    const left = (mk.m.closeTimeMs - now) / 1000;
    for (const b of SNAPS) {
      if (left > b || left <= b - 5) continue;
      let w = winOpen.get(mk.m.eventSlug);
      if (!w) { w = { c: c.short, t: mk.m.closeTimeMs, up: mk.m.upTokenId, p: {}, took: new Set(), tried: 0 }; winOpen.set(mk.m.eventSlug, w); }
      if (!w.took.has(b)) { w.took.add(b); void takeSnap(mk.m.eventSlug, b); }
    }
  }
}, 1000);
/** Кто выиграл — берём официальный итог у Polymarket (Gamma), а не считаем сами. */
if (!MOCK) setInterval(() => {
  const due = [...winOpen].filter(([, w]) => Date.now() > w.t + 90_000).slice(0, 5);
  for (const [slug, w] of due) void (async () => {
    if (++w.tried > 40 || !Object.keys(w.p).length) { winOpen.delete(slug); return; }
    try {
      const r = await fetch("https://gamma-api.polymarket.com/events?slug=" + encodeURIComponent(slug), { signal: AbortSignal.timeout(5000) });
      const m = ((await r.json()) as any)?.[0]?.markets?.[0];
      if (!m?.closed) return;
      const px = JSON.parse(m.outcomePrices), names = JSON.parse(m.outcomes);
      const up = Number(px[names.findIndex((n: string) => String(n).toLowerCase() === "up")]);
      if (!(up === 0 || up === 1) || !winOpen.delete(slug)) return;
      const row: Win = { s: slug, c: w.c, t: w.t, w: up, p: w.p };
      wins.push(row);
      fs.appendFileSync(STATS_FILE, JSON.stringify(row) + "\n");
    } catch { /* попробуем позже */ }
  })();
}, 20_000);
/** Сколько раз сторона за такую же цену выигрывала. lo/hi — разброс, в котором лежит настоящая доля (95%). */
function winStat(b: number, ask: number, saw: boolean | null): { n: number; wr: number; lo: number; hi: number } {
  let n = 0, k = 0;
  for (const w of wins) {
    const q = w.p[String(b)];
    if (!q || (saw !== null && (q[3] === null || (q[3] < 0.2) !== saw))) continue;
    if (Math.abs(q[0] - ask) <= 4) { n++; k += w.w; }
    if (Math.abs(q[1] - ask) <= 4) { n++; k += 1 - w.w; }
  }
  if (!n) return { n: 0, wr: 0, lo: 0, hi: 100 };
  const p = k / n, z = 1.96, d = 1 + z * z / n, mid = (p + z * z / (2 * n)) / d, h = z * Math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d;
  return { n, wr: Math.round(p * 100), lo: (mid - h) * 100, hi: (mid + h) * 100 };
}
function mstat(coin: string, left: number, up: number, dn: number): any {
  const b = SNAPS.reduce((x, y) => (Math.abs(y - left) < Math.abs(x - left) ? y : x));
  const out: any = { total: wins.length };
  if (Math.abs(b - left) > Math.max(10, b * 0.2)) return out;
  const er = erNow.get(coin);
  void coinEr(coin);
  for (const [name, ask] of [["Up", up], ["Down", dn]] as const) {
    if (!(ask >= 1 && ask <= 99)) continue;
    const all = winStat(b, ask, null);
    const mode = er === undefined ? null : winStat(b, ask, er < 0.2);
    out[name] = { ...all, ask, saw: er === undefined ? null : er < 0.2, mn: mode?.n ?? 0, mwr: mode?.wr ?? 0 };
  }
  return out;
}
const srv = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url ?? "/", "http://x");
    if (TOKEN && url.searchParams.get("t") !== TOKEN && url.pathname !== "/health") {
      res.writeHead(403, { "content-type": "text/plain; charset=utf-8" });
      res.end("Нужна ссылка с ?t=<токен>");
      return;
    }
    if (req.method === "POST" && url.pathname === "/api/risk") {
      const b: any = await readBody(req).catch(() => null);
      if (!b) { jsonOut(res, { ok: false, err: "плохой запрос" }); return; }
      if (Date.now() < risk.until) { jsonOut(res, { ok: false, err: "во время блокировки настройки не меняются" }); return; }
      risk.loss = Math.max(0, Number(b.loss) || 0);
      risk.min = Math.max(1, Number(b.min) || 120);
      riskSave();
      jsonOut(res, { ok: true });
      return;
    }
    if (url.pathname === "/health") { res.writeHead(200); res.end("ok"); return; }
    if (url.pathname === "/api/live") { lastLivePoll = Date.now(); jsonOut(res, liveState(url.searchParams.get("key") ?? "BTC|5", url.searchParams.get("slug") ?? "", Number(url.searchParams.get("since") ?? "0") || 0)); return; }
    if (req.method === "POST" && (url.pathname === "/api/order" || url.pathname === "/api/cancel" || url.pathname === "/api/arm" || url.pathname === "/api/tpsl" || url.pathname === "/api/pend")) {
      let b: any;
      try { b = await readBody(req); } catch { jsonOut(res, { ok: false, err: "плохой запрос" }); return; }
      if (url.pathname === "/api/arm") {
        if (!clobSvc) { jsonOut(res, { ok: false, err: "реал не включён: " + liveErr }); return; }
        armed = !!b.on; lastLivePoll = Date.now(); if (!armed) lPend.length = 0;
        console.log(`[dom] РЕАЛ ${armed ? "ВКЛЮЧЁН" : "выключен"} кнопкой`);
        jsonOut(res, { ok: true, armed });
        return;
      }
      const job = (): Promise<any> => (url.pathname === "/api/order" ? liveOrder(b) : url.pathname === "/api/tpsl" ? liveTpsl(b) : url.pathname === "/api/pend" ? livePend(b) : liveCancel(b));
      let p: Promise<any>;
      if (url.pathname === "/api/order" && b.kind === "chase") {
        try { jsonOut(res, startChase(b)); } catch (e) { jsonOut(res, { ok: false, err: (e as Error).message }); }
        return;
      } else if (url.pathname === "/api/order" && b.kind === "lim" && b.side === "BUY") { // не ждут очереди
        const q = job(); inflight.add(q); const done = (): void => { inflight.delete(q); }; q.then(done, done); p = q;
      } else if (url.pathname === "/api/order" && b.exit) {
        const id = tokKeyOf(b);
        if (exiting.has(id)) { jsonOut(res, { ok: false, err: "выход уже идёт, жди" }); return; }
        exiting.add(id); p = runTok(id, job); const done = (): void => { exiting.delete(id); }; p.then(done, done);
      } else if (url.pathname === "/api/cancel") p = Promise.allSettled([...inflight]).then(job);
      else p = runTok(tokKeyOf(b), job); // по одному токену — по очереди, Up и Down параллельно
      try { jsonOut(res, await p); }
      catch (e) { console.log("[dom] реал: отказ:", (e as Error).message); jsonOut(res, { ok: false, err: (e as Error).message }); }
      return;
    }
    if (url.pathname === "/dual") {
      res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" });
      res.end(`<!doctype html><meta charset="utf-8"><title>BTC + ETH</title><style>html,body{margin:0;height:100%;overflow:hidden;background:#0b1016}body{display:flex;flex-direction:row;gap:2px}iframe{border:0;flex:1 1 0;width:100%;height:100%;min-width:0;min-height:0}</style><iframe id="a"></iframe><iframe id="b"></iframe><script>var t=encodeURIComponent(new URLSearchParams(location.search).get("t")||"");try{document.body.style.flexDirection=localStorage.getItem("dualDir2")||"row"}catch(e){}a.src="/?embed=1&coin=BTC&t="+t;b.src="/?embed=2&coin=ETH&t="+t;[a,b].forEach(function(f){f.addEventListener("mouseenter",function(){f.contentWindow.focus()})})</script>`);
      return;
    }
    if (url.pathname === "/api/markets") {
      res.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" });
      res.end(JSON.stringify([...markets.values()].map((m) => ({ key: m.key, coin: m.short, w: m.w, closeMs: m.m.closeTimeMs }))));
      return;
    }
    if (url.pathname === "/api/px") {
      const short = (url.searchParams.get("sym") ?? "BTC").toUpperCase();
      if (!CLS.some((c) => c.short === short)) { res.writeHead(400); res.end("bad sym"); return; }
      res.writeHead(200, {
        "content-type": "text/event-stream; charset=utf-8",
        "cache-control": "no-cache, no-transform",
        connection: "keep-alive",
        "x-accel-buffering": "no",
      });
      res.write(": ok\n\n");
      const s = clS(short);
      const tw = s.tw.slice(-1800);
      const cli: PxClient = { res, short, ver: s.ver, twT: tw.length ? tw[tw.length - 1][0] : 0, lastSt: Date.now() };
      res.write("data: " + JSON.stringify({ hist: s.candles, tw, px: s.px, ts: s.ts, st: clStatus(short) }) + "\n\n");
      pxClients.add(cli);
      const stop = (): void => { pxClients.delete(cli); };
      req.on("close", stop);
      res.on("close", stop);
      res.on("error", stop);
      return;
    }
    if (url.pathname === "/api/hist") { jsonOut(res, lHist); return; }
    if (url.pathname === "/api/export") { void exportAll().then((j) => jsonOut(res, { ...j, windows: wins })); return; }
    if (url.pathname === "/api/mstat") { const q = (k: string): number => Number(url.searchParams.get(k) ?? "0"); jsonOut(res, mstat(url.searchParams.get("coin") ?? "BTC", q("left"), q("up"), q("dn"))); return; }
    if (url.pathname === "/api/livestream") {
      res.writeHead(200, { "content-type": "text/event-stream; charset=utf-8", "cache-control": "no-cache, no-transform", "x-accel-buffering": "no" });
      const key = url.searchParams.get("key") ?? "BTC|5", slug = url.searchParams.get("slug") ?? "";
      let since = Number(url.searchParams.get("since") ?? "0") || 0, last = "", at = 0;
      const iv = setInterval(() => {
        const j = liveState(key, slug, since);
        const sig = JSON.stringify([j.armed, j.pos, j.orders, j.pend, j.tpsl, j.bal, j.evMax, j.ordMs, j.eq, j.risk]);
        if (sig === last && Date.now() - at < 1000) return;
        last = sig; at = Date.now(); since = j.evMax;
        res.write("data: " + JSON.stringify(j) + "\n\n");
      }, 50);
      res.on("close", () => clearInterval(iv));
      return;
    }
    if (url.pathname === "/api/stream") {
      res.writeHead(200, {
        "content-type": "text/event-stream; charset=utf-8",
        "cache-control": "no-cache, no-transform",
        connection: "keep-alive",
        "x-accel-buffering": "no",
      });
      res.write(": ok\n\n");
      const st: Stream = { key: url.searchParams.get("key") ?? "BTC|5", pin: url.searchParams.get("slug") ?? "", slug: "", lastSeq: 0, sig: "", tick: 0, lastErr: 0, res };
      const run = (): void => { if (res.writableNeedDrain) { st.sk = (st.sk ?? 0) + 1; return; } try { streamTick(st); } catch (e) { console.log("[dom] ошибка потока:", (e as Error).message); } };
      flushers.add(run);
      const iv = setInterval(run, STREAM_MS);
      const stop = (): void => { clearInterval(iv); flushers.delete(run); };
      req.on("close", stop);
      res.on("close", stop);
      res.on("error", stop);
      return;
    }
    res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" });
    res.end(PAGE.replace("/*MOCK*/false", MOCK ? "true" : "false"));
  } catch (e) {
    try {
      res.writeHead(500, { "content-type": "text/plain; charset=utf-8" });
      res.end("ошибка: " + (e as Error).message);
    } catch { /* */ }
  }
});

process.on("uncaughtException", (e) => console.log("[dom] ошибка:", e.message));
process.on("unhandledRejection", (e) => console.log("[dom] ошибка:", (e as Error)?.message ?? e));

srv.listen(PORT, "0.0.0.0", () => {
  console.log(`[dom] Терминал Polymarket запущен на порту ${PORT}${MOCK ? " (ТЕСТОВЫЕ ДАННЫЕ)" : ""}. Открой публичную ссылку Railway${TOKEN ? " с ?t=<DOM_TOKEN>" : ""}.`);
});
await refreshMarkets();
connectWs();
connectCl();
connectCb();
void initLive();
console.log(`[dom] рынков найдено: ${markets.size} (окон в списке: ${mktAll.size})`);
setInterval(() => { void refreshMarkets().then(() => { connectWs(); prune(); }); }, 10_000);
if (MOCK) setInterval(mockStep, 100);
if (MOCK) setInterval(mockCl, 120);
