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
const CL_KEY = (process.env.CHAINLINK_API_KEY ?? "").trim();
const CL_TF = 300_000; // свечи 5 минут
const MOCK_BASE: Record<string, number> = { BTC: 50000, ETH: 3000, SOL: 150, XRP: 2.4, DOGE: 0.2 };
const CLS = COINS.map((c) => ({ short: c.short, bolt: c.short.toLowerCase() + "usd", rtds: c.short.toLowerCase() + "/usd" }));
const BOLT_MAP = new Map(CLS.map((c) => [c.bolt, c.short] as [string, string]));
const RTDS_MAP = new Map(CLS.map((c) => [c.rtds, c.short] as [string, string]));

interface Cndl { t: number; o: number; h: number; l: number; c: number }
interface ClSt { candles: Cndl[]; ticks: Array<[number, number]>; tw: Array<[number, number]>; twRealAt: number; twCov: number; px: number | null; ts: number; at: number; ver: number }
const clSt = new Map<string, ClSt>();
function clS(short: string): ClSt {
  let s = clSt.get(short);
  if (!s) { s = { candles: [], ticks: [], tw: [], twRealAt: 0, twCov: 0, px: null, ts: 0, at: 0, ver: 0 }; clSt.set(short, s); }
  return s;
}
let clMode = MOCK ? "mock" : "";
let clOpen = false, clTickAt = 0, clErr = "", clForceRtds = false;
let clSock: WebSocket | null = null, clPing: NodeJS.Timeout | null = null, clRetry: NodeJS.Timeout | null = null;

function pushTw(s: ClSt, t: number, v: number, ok = 1): void {
  const lt = s.tw[s.tw.length - 1];
  if (lt && t <= lt[0]) return;
  s.tw.push([t, v, ok] as any);
  while (s.tw.length > 2000) s.tw.shift();
}
/** Свой TWAP по тикам (если настоящий поток TWAP недоступен): среднее по времени за последние 60с. */
function localTwap(s: ClSt, now: number): { v: number; ok: number } | null {
  const t0 = now - 60_000;
  let area = 0, cov = 0;
  for (let i = 0; i < s.ticks.length; i++) {
    const a = Math.max(s.ticks[i][0], t0);
    // тик действует не дольше 5 с: дальше это дыра в данных, а не цена
    const b = Math.min(i + 1 < s.ticks.length ? s.ticks[i + 1][0] : now, s.ticks[i][0] + 5000);
    if (b > a) { area += s.ticks[i][1] * (b - a); cov += b - a; }
  }
  s.twCov = cov / 60_000;
  return cov > 0 ? { v: area / cov, ok: s.twCov >= 0.95 ? 1 : 0 } : null;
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
    if (tw !== null) pushTw(s, tms, tw.v, tw.ok);
  }
  s.ver++;
}
function clTw(short: string, v: number, tms: number): void {
  if (!(v > 0)) return;
  if (v > 1e15) v /= 1e18; // старый формат TWAP: целое с 18 знаками
  if (!(tms > 1e11)) tms = Date.now();
  const s = clS(short);
  s.twRealAt = Date.now(); s.twCov = 1;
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
function cbTick(short: string, px: number, t: number): void {
  const at = clTickAt, err = clErr;
  clTick("CB:" + short, px, t);
  clTickAt = at; clErr = err; // статус Chainlink не трогаем
}
async function seedCb(): Promise<void> {
  for (const c of COINS) {
    try {
      const r = await fetch(`https://api.exchange.coinbase.com/products/${c.short}-USD/candles?granularity=300`, { signal: AbortSignal.timeout(5000), headers: { "user-agent": "dom" } });
      const rows: any = await r.json();
      const s = clS("CB:" + c.short);
      const live = s.candles[0]?.t ?? Infinity;
      s.candles = [...rows.map((x: number[]) => ({ t: x[0] * 1000, l: x[1], h: x[2], o: x[3], c: x[4] })).reverse().filter((x: Cndl) => x.t < live).slice(-240), ...s.candles];
      s.ver++;
    } catch { /* без истории */ }
  }
}
function connectCb(): void {
  if (MOCK) return;
  if (!cbSock) void seedCb();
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
      cbTick(short, Number(j.price), Date.parse(j.time));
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
            { channel: "price.crypto", filter: { symbol: c.bolt, provider: "chainlink" } },
            { channel: "price.crypto.twap", filter: { symbol: c.bolt, window_seconds: 60, provider: "chainlink" } },
          ]),
        }));
        continue;
      }
      if (m.op === "error") {
        clErr = m.code === "chainlink_key_required" ? (CL_KEY ? "ключ Chainlink не принят: проверь CHAINLINK_API_KEY" : "нужен ключ Chainlink: задай CHAINLINK_API_KEY") : `PolyBolt: ${m.code}${m.channel ? " (" + m.channel + ")" : ""}`;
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
      sock.send(JSON.stringify({ op: "auth", rid: "a1", auth: { apiKey: PM_KEY, secret: PM_SECRET, passphrase: PM_PASS }, ...(CL_KEY ? { chainlink_api_key: CL_KEY } : {}) }));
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
  const cbOk = Date.now() - cbAt < 10_000;
  const ag = agOut.get(short);
  return { ag: ag && agFresh(short) ? { px: ag.px, n: ag.n, of: AG_TOTAL } : null, cb: cbOk ? (cbPx.get(short) ?? null) : null, twCov: Math.round(s.twCov * 100), mode: clMode || "—", ok: fresh, err: fresh ? "" : (clErr || "ждём данные от Polymarket…"), twReal: Date.now() - s.twRealAt < 8000, lag: s.at && s.ts ? Math.max(0, s.at - s.ts) : null };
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
    cbAt = now; cbPx.set(c.short, (s.px ?? base) * 1.0002);
    clTick(c.short, (s.px ?? base) * (1 + (Math.random() - 0.5) * 0.0005), now);
  }
}

function srcOf(short: string): string { return clStatus(short).ok ? short : (agFresh(short) ? "AG:" : "CB:") + short; }
interface PxClient { src?: string; res: http.ServerResponse; short: string; ver: number; twT: number; lastSt: number }
const pxClients = new Set<PxClient>();
// каждые 40 мс отдаём всем открытым графикам то, что изменилось (свеча, цена, новые точки TWAP)
setInterval(() => {
  const now = Date.now();
  for (const c of pxClients) {
    try {
      const src = srcOf(c.short), s = clS(src);
      if (c.res.writableNeedDrain) continue;
      const msg: any = {};
      let any = false;
      if (src !== c.src) { c.src = src; c.ver = s.ver; c.twT = s.tw.length ? s.tw[s.tw.length - 1][0] : 0; msg.hist = s.candles; msg.tw = s.tw.slice(-1800); msg.px = s.px; msg.src = src === c.short ? "cl" : "cb"; msg.ag = src.startsWith("AG:"); msg.st = clStatus(c.short); any = true; }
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

// ───── общая цена по биржам (только для графика и расчёта, когда нет Chainlink) ─────
// Берём спот на 6 биржах, USDT переводим в доллары, итог = медиана. Молчащая дольше 5 с биржа не считается.
const AG_TOTAL = 6, AG_MIN = 3;
const agSrc = new Map<string, { px: number; at: number; usdt: boolean }>(); // "биржа|монета"
const agOut = new Map<string, { px: number; n: number; at: number }>();
const agBusy = new Set<string>();
let usdtUsd = { v: 0, at: 0 };
function agPut(ex: string, short: string, bid: any, ask: any, usdt: boolean): void {
  const b = Number(bid), a = Number(ask);
  if (b > 0 && a >= b) agSrc.set(ex + "|" + short, { px: (a + b) / 2, at: Date.now(), usdt });
}
function agGet(id: string, url: string, fn: (j: any) => void): void {
  if (agBusy.has(id)) return; // прошлый запрос ещё не вернулся
  agBusy.add(id);
  void fetch(url, { signal: AbortSignal.timeout(2500), headers: { "user-agent": "dom" } })
    .then((r) => (r.ok ? r.json() : null)).then((j) => { if (j) fn(j); })
    .catch(() => undefined).finally(() => agBusy.delete(id));
}
const KR_PAIR: Record<string, [string, string]> = { BTC: ["XBTUSD", "XXBTZUSD"], ETH: ["ETHUSD", "XETHZUSD"], SOL: ["SOLUSD", "SOLUSD"], XRP: ["XRPUSD", "XXRPZUSD"], DOGE: ["XDGUSD", "XDGUSD"] };
function agPoll(shorts: string[]): void {
  agGet("kr", "https://api.kraken.com/0/public/Ticker?pair=USDTZUSD," + shorts.map((s) => KR_PAIR[s][0]).join(","), (j) => {
    const u = j.result?.USDTZUSD;
    if (u) usdtUsd = { v: (Number(u.a[0]) + Number(u.b[0])) / 2, at: Date.now() };
    for (const s of shorts) { const t = j.result?.[KR_PAIR[s][1]]; if (t) agPut("kr", s, t.b[0], t.a[0], false); }
  });
  for (const s of shorts) {
    agGet("bn|" + s, `https://data-api.binance.vision/api/v3/ticker/bookTicker?symbol=${s}USDT`, (j) => agPut("bn", s, j.bidPrice, j.askPrice, true));
    agGet("by|" + s, `https://api.bybit.com/v5/market/tickers?category=spot&symbol=${s}USDT`, (j) => { const t = j.result?.list?.[0]; if (t) agPut("by", s, t.bid1Price, t.ask1Price, true); });
    agGet("ok|" + s, `https://www.okx.com/api/v5/market/ticker?instId=${s}-USDT`, (j) => { const t = j.data?.[0]; if (t) agPut("ok", s, t.bidPx, t.askPx, true); });
    agGet("bs|" + s, `https://www.bitstamp.net/api/v2/ticker/${s.toLowerCase()}usd/`, (j) => agPut("bs", s, j.bid, j.ask, false));
  }
}
function agTick(short: string): void {
  const now = Date.now(), rate = now - usdtUsd.at < 60_000 ? usdtUsd.v : 0;
  const list: number[] = [];
  for (const ex of ["kr", "bn", "by", "ok", "bs"]) {
    const x = agSrc.get(ex + "|" + short);
    if (x && now - x.at < 5000 && (!x.usdt || rate > 0)) list.push(x.usdt ? x.px * rate : x.px);
  }
  const cb = cbPx.get(short); // Coinbase уже идёт своим потоком
  if (cb && now - cbAt < 5000) list.push(cb);
  if (list.length < AG_MIN) return;
  list.sort((x, y) => x - y);
  const m = list.length >> 1, px = list.length % 2 ? list[m] : (list[m - 1] + list[m]) / 2;
  agOut.set(short, { px, n: list.length, at: now });
  const s = clS("AG:" + short);
  if (!s.candles.length) s.candles = clS("CB:" + short).candles.map((c) => ({ ...c })); // история от Coinbase
  const at = clTickAt, err = clErr;
  clTick("AG:" + short, px, now);
  clTickAt = at; clErr = err; // статус Chainlink не трогаем
}
const agFresh = (short: string): boolean => Date.now() - (agOut.get(short)?.at ?? 0) < 10_000;
setInterval(() => {
  if (MOCK) return;
  const shorts = [...new Set([...pxClients].map((c) => c.short))];
  if (!shorts.length) return;
  agPoll(shorts);
  for (const s of shorts) agTick(s);
}, 1000);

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
.ttape{flex:none;height:24px;display:flex;gap:4px;align-items:center;overflow:hidden;white-space:nowrap;padding:0 6px;border-bottom:1px solid var(--line);font-size:11px;font-variant-numeric:tabular-nums}
.ttape span{flex:none;padding:1px 6px;border-radius:4px}
.ttape .b{color:var(--buy)}.ttape .s{color:var(--sell)}.ttape .big{font-weight:700;outline:1px solid var(--y)}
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
<div class="note" id="help">Левый Shift — вернуть центр обоих стаканов. <b>V + ЛКМ</b> по цене — отложенная покупка: когда ask дойдёт до этой цены (упадёт или вырастет), мгновенно купит по рынку выбранный объём; повторный V+ЛКМ на той же цене или Пробел — снять.  <b>ТВХ:</b> если часть позиции закрыта в плюс, зелёная зона и линия входа сдвигаются вниз на зафиксированную прибыль (точка безубытка по остатку).  Цифры <b>1–5</b> — готовые объёмы (двойной клик по кнопке объёма — поменять число). <b>Shift+Д</b> — выйти из «пыли»: если остаток меньше минимума биржи, докупит до минимума и продаст всё. <b>C + ЛКМ</b> по цене в стакане — тейк-профит (выше текущей цены) или стоп-лосс (ниже текущей, можно в плюс), повторный C+ЛКМ на той же цене снимает. Кнопки «◀ окно / окно ▶» листают окна (в т.ч. закрытое до резолва и будущие), «авто» — вернуться к идущему. Перегородка между стаканами меняет их ширину. 🔊 — звук входа/выхода. <b>Графики:</b> колесо по графику — ширина свечей; колесо по шкале цен справа — масштаб цены; тяни шкалу цен справа вверх/вниз — масштаб цены; тяни шкалу времени внизу влево/вправо — ширина свечей; тяни сам график — двигаешь по времени и цене; двойной клик или кнопка «авто» — вернуть как было. Перегородка между стаканами и графиками — ширина, полоска между двумя графиками — высота (двойной клик — сброс). Как в Tiger: красная зона — заявки на продажу, синяя — на покупку, светлые строки — лучшие цены, серая ячейка — последняя сделка. Оранжевая полоска — объём уровня; яркая оранжевая — плотность, фиолетовая — крупная плотность (пунктир через весь график + сколько она стоит). Слева летят пузыри сделок со скоростью ленты, размер = сколько съели; свежая сделка — квадрат, потом круг; пунктирная цепочка — путь цены. Панель слева сверху: проданный/купленный объём за окно и дельта. Колесо мыши — листать, C или двойной клик по графику — вернуть центр. <b>Бумажная торговля:</b> ЛКМ по бидам — лимитка на покупку, ПКМ по аскам — лимитка на продажу (в лонге выше входа это тейк-профит), ЛКМ по аскам — купить по рынку, ПКМ по бидам — продать по рынку, средняя кнопка или клик по метке заявки справа — снять заявку, Пробел — снять лимитки, Д — выйти из позы (для стакана под мышью, если мышь не на стакане — для обоих). Зелёная/красная полоса справа растягивается от цены входа до текущей цены. Объём сделки выбирается под стаканом. Кнопки «зона −/+» меняют яркость заливки прибыли/убытка. Внизу два свечных графика 5м: Chainlink (по нему Polymarket считает итог; оранжевая пунктирная — цена-цель) и Binance. Колесо мыши на графике — масштаб по времени.</div>
<script>
var COINS=["BTC","ETH","SOL","XRP","DOGE"];
var coin="BTC",win=5,auto=true,mode="tape",bscale=1,RH=16,pal="tiger",showProf=true,dmult=4,zoneA=0.3;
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
    C.askBand="#1d141a";C.askBest="#43202a";C.bidBand=tg?"#111c28":"#10211c";C.bidBest=tg?"#1d3a57":"#1a4434";C.spr="#0f1419";
    C.lab="255,255,255";C.ltBg="#9aa4ad";C.ltTx="#14181d";C.sp="#e0b341";
  }else{
    C.bg="#ffffff";C.grid="rgba(0,0,0,.07)";C.grid2="rgba(0,0,0,.16)";C.tx="#1b2430";C.mut="#7a8794";C.sizeT="#1b2430";C.priceT="#3b3216";
    C.askBand="#f2c4c4";C.askBest="#e58f8f";C.bidBand=tg?"#c4d6ea":"#bfe7d2";C.bidBest=tg?"#8fb4da":"#8ed2b0";C.spr="#f1f3f6";
    C.lab="27,36,48";C.ltBg="#555c63";C.ltTx="#ffffff";C.sp="#a87800";
  }
  C.bar="#34465c";C.bar1="#8a6a3c";C.bar2="#66528f";C.cyan="#19d3e6";C.rose="#ff9db0";C.hov=light?"rgba(0,0,0,.08)":"rgba(255,255,255,.10)";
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
  PAPER.log.unshift({t:Date.now(),tok:tok,side:side,px:p,sz:n,real:real,kind:kind});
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
function setSize(n){n=Math.floor((Number(String(n).replace(",","."))||0)*100)/100;if(n<0.01)return;PAPER.size=n;USD1=false;try{localStorage.setItem("usd1","0")}catch(e){}syncSize();psave()}
function syncSize(){["Up","Down"].forEach(function(t){var inp=el("sz"+t);if(document.activeElement!==inp)inp.value=PAPER.size;var cs=el("ch"+t).querySelectorAll(".chp");for(var i=0;i<cs.length;i++)cs[i].className="chp"+((cs[i].getAttribute("data-usd")?USD1:(!USD1&&Number(cs[i].getAttribute("data-n"))===PAPER.size))?" on":"")})}
function buildFoot(){
  ["Up","Down"].forEach(function(t){
    var h='<span class="mut">Объём</span><span class="chp" data-usd="1" title="клавиша 0 · клик по аскам покупает на $1">0·$1</span>';
    PRE.forEach(function(n,i){h+='<span class="chp" data-n="'+n+'" data-i="'+i+'" title="клавиша '+(i+1)+' · двойной клик — изменить">'+(i+1)+'·'+n+'</span>'});
    h+='<input type="number" min="0.01" step="any" id="sz'+t+'"><span class="mut">шт</span>';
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
var FAM="ui-monospace,SFMono-Regular,Menlo,Consolas,monospace";
function draw(tok,dt){
  var v=V[tok],c=v.c,W=c.parentNode.clientWidth,H=booksH(),dpr=window.devicePixelRatio||1;
  if(c.width!==Math.round(W*dpr)||c.height!==Math.round(H*dpr)){c.width=Math.round(W*dpr);c.height=Math.round(H*dpr);c.style.height=H+"px"}
  var ctx=c.getContext("2d");ctx.setTransform(dpr,0,0,dpr,0,0);
  var C=palette();ctx.fillStyle=C.bg;ctx.fillRect(0,0,W,H);
  var fs=Math.max(9,Math.min(12,RH-4));
  ctx.font=fs+"px "+FAM;ctx.textBaseline="middle";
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
    ctx.fillStyle=(q%10===0)?C.grid2:C.grid;ctx.fillRect(0,top+RH-1,W,1);
  }
  // бегущая вертикальная сетка: по ней видно скорость ленты
  var gs=150,goff=P%gs;
  for(var gx=bubW-goff;gx>0;gx-=gs){ctx.fillStyle=C.grid;ctx.fillRect(gx,0,1,H)}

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
  ctx.restore();ctx.font=fs+"px "+FAM;

  for(q=qHi;q>=qLo;q--){
    y=H/2-(q-v.cen)*RH;top=y-RH/2;
    // вспышка там, где только что прошла сделка
    var ztx=C.zt?(q>=v.ba?C.zt[0]:(q<=v.bb?C.zt[1]:C.sizeT)):null;
    var f=FL[tok][q];
    if(f){var fa=1-(nowMs-f.t)/500;if(fa>0){ctx.fillStyle="rgba("+(f.side==="BUY"?C.buy:C.sell)+","+(0.5*fa)+")";ctx.fillRect(vx0,top,W-vx0,RH)}else delete FL[tok][q]}
    // профиль: куплено / продано на цене за окно
    var e=pr[q];
    if(FPON&&showProf){if(e&&e[0]+e[1]>0)fpRow(ctx,tok,q,e,pfx,y,top,PROW,C)}
    else if(showProf&&e&&e[0]+e[1]>0){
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
    if(ts>0){ctx.fillStyle=ztx||C.sizeT;ctx.font=(trr>=1?"bold ":"")+fs+"px "+FAM;ctx.textAlign="left";ctx.fillText(k(ts),vx0+4,y);ctx.font=fs+"px "+FAM}
    // цена
    var isA=q===v.ba,isB=q===v.bb,lt=LT[tok],isL=lt&&lt.q===q;
    if(isL){ctx.fillStyle=C.ltBg;ctx.fillRect(prx+1,top,PRW-1,RH-1)}
    ctx.fillStyle=isL?C.ltTx:(ztx||C.priceT);ctx.font=((isA||isB||isL)?"bold ":"")+fs+"px "+FAM;ctx.textAlign="right";ctx.fillText(String(q),prx+PRW-6,y);ctx.font=fs+"px "+FAM;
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
    ctx.font="bold "+fs+"px "+FAM;ctx.fillStyle="#fff";ctx.textAlign="center";ctx.fillText((pp.n>0?"+":"-")+k(Math.abs(pp.n)),ox+OW/2,ya0);
    var dir=ym0<=ya0?-1:1,ty=ym0+dir*RH*0.95,ptx=money(pnl),pw2=ctx.measureText(ptx).width+8;
    ctx.fillStyle="rgba(0,0,0,.65)";ctx.fillRect(ox+OW/2-pw2/2,ty-RH/2+2,pw2,RH-4);
    ctx.fillStyle=pnl>=0?"#5cf0a8":"#ff8392";ctx.fillText(ptx,ox+OW/2,ty);
    ctx.font=fs+"px "+FAM;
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
      ctx.fillStyle="#04222a";ctx.font="bold "+fs+"px "+FAM;ctx.textAlign="center";ctx.fillText(tgx,ox+OW/2,oy);ctx.font=fs+"px "+FAM;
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
    ctx.fillStyle="#fff";ctx.font="bold "+fs+"px "+FAM;ctx.textAlign="center";ctx.fillText((o.side?(o.side==="SELL"?"мП ":"мК "):"V ×")+o.n,ox+OW/2,py);ctx.font=fs+"px "+FAM;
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
    if(b.r>=8){ctx.font="bold "+fs+"px "+FAM;ctx.fillStyle=C.btx?(b.side==="BUY"?C.btx[0]:C.btx[1]):"rgba(255,255,255,"+al+")";ctx.textAlign="center";ctx.fillText(k(b.sz),bx,by+0.5);ctx.font=fs+"px "+FAM}
  }

  // панель слева сверху: продано / куплено за окно, дельта, время до конца
  var buyT=0,sellT=0,qq;
  for(qq in pr){buyT+=pr[qq][0];sellT+=pr[qq][1]}
  var mxv=Math.max(buyT,sellT,1),pw=Math.min(140,bubW-30),tt2=buyT+sellT;
  ctx.font="bold "+fs+"px "+FAM;ctx.textAlign="left";
  ctx.fillStyle="rgba("+C.sell+",.35)";ctx.fillRect(8,8,Math.max(4,sellT/mxv*pw),14);
  ctx.fillStyle="rgba("+C.buy+",.35)";ctx.fillRect(8,26,Math.max(4,buyT/mxv*pw),14);
  ctx.fillStyle="#fff";ctx.fillText("прод "+k(sellT),12,15);ctx.fillText("куп "+k(buyT),12,33);
  var dl=tt2>0?(buyT-sellT)/tt2*100:0;
  ctx.fillStyle=dl>=0?"rgb("+C.buy+")":"rgb("+C.sell+")";ctx.fillText("Δ "+(dl>=0?"+":"")+dl.toFixed(1)+"%",8,52);
  if(M){var lf=Math.max(0,Math.round((M.closeMs-(nowMs+skew))/1000));ctx.fillStyle=C.tx;ctx.fillText(Math.floor(lf/60)+":"+pad(lf%60),8,68)}
  ctx.font=fs+"px "+FAM;
  // метки тейка/стопа слева от лесенки: [сколько будет] [*TP*/*SL*] — поверх пузырей
  if(v._pl&&v._pl.length){
    ctx.font="bold "+fs+"px "+FAM;ctx.textBaseline="middle";ctx.textAlign="center";
    v._pl.forEach(function(z){
      var w2=ctx.measureText(z[3]).width+12,w1=ctx.measureText(z[1]).width+12,x2=vx0-4-w2,x1=x2-4-w1;
      ctx.fillStyle="rgb(200,172,110)";ctx.beginPath();rrect(ctx,x2,z[0]-RH/2+1,w2,RH-2,3);ctx.fill();
      ctx.fillStyle=z[2]?"rgb(92,214,150)":"rgb(232,116,124)";ctx.beginPath();rrect(ctx,x1,z[0]-RH/2+1,w1,RH-2,3);ctx.fill();
      ctx.fillStyle="#1a1405";ctx.fillText(z[3],x2+w2/2,z[0]);ctx.fillText(z[1],x1+w1/2,z[0]);
    });
    ctx.font=fs+"px "+FAM;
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
    if(m.src){ch.src=m.src;ch.ag=!!m.ag;ch.have=false;ch.px=null}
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
  var ch=CH.cl;if(ch.src==="cb"||!ch.tw.length||!ch.c.length)return null;
  var t0=ch.c[ch.c.length-1].t,p=null,i,L=ch.tw[ch.tw.length-1];
  for(i=0;i<ch.tw.length;i++){if(ch.tw[i][0]>=t0){p=ch.tw[i];break}}
  var ok=!!p&&p[0]-t0<=5000&&p[2]!==0&&L[2]!==0;
  if(!p)p=L;
  var off=typeof PTB!=="undefined"&&PTB.v,tg=off?PTB.v:p[1];
  return{ptb:tg,last:L[1],diff:L[1]-tg,t0:t0,ok:off?L[2]!==0:ok};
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
  }
  if(!arr.length){ctx.fillStyle=C.mut;ctx.textAlign="left";ctx.fillText("ждём данные…",10,20);return}
  var AX=72,BH=20,TP=10,slot=ch.slot,plotW=W-AX,plotH=H-BH-TP,lastT=arr[arr.length-1].t;
  ch.xo=Math.max(-plotW*0.7,Math.min(Math.max(0,arr.length*slot-plotW*0.4),ch.xo));
  var xl=function(t){return plotW-3*slot+ch.xo-(lastT-t)/CTF*slot};
  var vis=[];for(i=0;i<arr.length;i++)if(xl(arr[i].t)>-slot)vis.push(arr[i]);
  ch.g={arr:arr,lastT:lastT,slot:slot,plotW:plotW,plotH:plotH,TP:TP};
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
  var UP="#24c87d",DN="#f05064";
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
    ctx.save();
    if(info){
      var pyy=yOf(info.ptb);ctx.setLineDash([2,3]);ctx.strokeStyle="#ff9a2e";ctx.lineWidth=1;ctx.beginPath();ctx.moveTo(xw,pyy);ctx.lineTo(plotW,pyy);ctx.stroke();ctx.setLineDash([]);
      ctx.fillStyle="#ff9a2e";ctx.fillRect(plotW,pyy-8,AX,16);ctx.fillStyle="#1a0f00";ctx.textAlign="left";ctx.fillText((info.ok?"PTB ":"PTB? ")+fmtP(info.ptb,hi),plotW+4,pyy);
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

  if(kind==="cl"&&ch.src==="cb"){ctx.font="bold 12px "+FAM;ctx.textAlign="left";ctx.fillStyle="#3f8fe8";ctx.fillText("Свечи: "+(ch.ag?"общая цена бирж":"Coinbase")+" (это НЕ Polymarket)",8,14);ctx.font="11px "+FAM}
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
  el("clT").textContent=(a.src==="cb"?(a.ag?"ОБЩАЯ ЦЕНА БИРЖ · ":"ГРАФИК COINBASE · "):"ГРАФИК CHAINLINK (Polymarket) · ")+coin;
  el("bnT").textContent="Binance "+coin+" фьюч";
  if(a.px)h='<b>'+fmtP(a.px,a.px)+'</b> ';
  if(info){var u=info.diff>=0;h+='<span class="'+(u?'pos':'neg')+'">'+(u?'+':'')+info.diff.toFixed(info.last>=100?2:4)+' → '+(u?'UP':'DOWN')+'</span> '+(info.ok?'':'<span class="neg">TWAP неполный</span> ')}
  h+=(st&&st.ok)?'<span class="pos" title="'+esc(st.mode)+'">●</span>':'<span class="neg">● '+esc((st&&st.err)||"нет данных")+'</span>';
  if(st&&st.ok)h+=' <span class="mut">'+esc(st.mode)+(st.lag==null?'':' · '+(st.lag/1000).toFixed(1)+' с')+'</span>';
  el("clS").innerHTML=h;
  var sb=el("srcBar");if(!sb){sb=document.createElement("div");sb.id="srcBar";sb.style.cssText="display:flex;gap:6px;flex:none;margin-bottom:6px;font-size:11px;white-space:nowrap;flex-wrap:wrap";el("charts").insertBefore(sb,el("charts").firstChild)}
  var live=!!(st&&st.ok),chip=function(n,role,px,okk,col){return '<span style="flex:1;padding:4px 8px;border-radius:8px;border:1px solid '+(okk?col:"var(--line)")+'"><b style="color:'+(okk?col:"var(--mut)")+'">● '+n+'</b> <span class="mut">'+role+'</span> <b>'+(px?fmtP(px,px):"—")+'</b>'+(okk?"":' <span class="neg">нет данных</span>')+'</span>'};
  sb.innerHTML=chip("Chainlink","расчёт",a.src==="cb"?null:a.px,live,"#24c87d")+(st&&st.ag?chip("Общая",st.ag.n+" из "+st.ag.of+" бирж",st.ag.px,true,"#3f8fe8"):chip("Coinbase","ориентир",st&&st.cb,!!(st&&st.cb),"#3f8fe8"))+chip("Binance","ориентир",b.px,b.ok&&now-b.wsAt<3000,"#e0b341");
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
var ONE={on:false,side:"Up"};
// ───── ADDON-v22: лента над стаканом, линейка, Кельтнер, пинбар, сигнальные уровни ─────
(function(){
  function get(k,d){try{var v=localStorage.getItem(k);return v===null?d:JSON.parse(v)}catch(e){return d}}
  function set(k,v){try{localStorage.setItem(k,JSON.stringify(v))}catch(e){}}
  var SIDES=["Up","Down"];

  // лента сделок: новые слева
  var TP={Up:[],Down:[]},box={},dirty=true;
  SIDES.forEach(function(t){var d=document.createElement("div");d.className="ttape";V[t].c.parentNode.insertBefore(d,V[t].c);box[t]=d});
  var oH=booksH;booksH=function(){return Math.max(150,oH()-24)};
  var oClear=clearAll;clearAll=function(){oClear();TP={Up:[],Down:[]};dirty=true};
  var oAdd=addTrades;addTrades=function(list,hist){
    oAdd(list,hist);
    list.forEach(function(a){
      var t=a[2]?"Down":"Up",q=Math.round(a[4]*100),buy=!!a[3];
      if(ONE.on&&t!==ONE.side){t=ONE.side;q=100-q;buy=!buy}
      var L=TP[t],p=L[0];
      if(p&&p.q===q&&p.buy===buy&&Math.abs(a[1]-p.t)<400){p.sz+=a[5];p.t=a[1]}else L.unshift({q:q,buy:buy,sz:a[5],t:a[1]});
      if(L.length>30)L.length=30;
    });
    dirty=true;
  };
  setInterval(function(){
    if(!dirty)return;dirty=false;
    SIDES.forEach(function(t){box[t].innerHTML=TP[t].map(function(x){return '<span class="'+(x.buy?"b":"s")+(x.sz>=500?" big":"")+'" title="'+hms(x.t)+'">'+(x.buy?"▲":"▼")+k(x.sz)+" @"+x.q+"</span>"}).join("")});
  },100);

  // Кельтнер (EMA 20 ± 2 ATR 10) и пинбар
  var IND=get("ind22",{cl:{kc:false,pin:false},bn:{kc:false,pin:false}});
  ["cl","bn"].forEach(function(n){
    var ref=el(n==="cl"?"lnCl":"lnBn");
    [["kc","кельтнер"],["pin","пинбар"]].forEach(function(z){
      var b=document.createElement("button");
      function show(){b.className="btn sm"+(IND[n][z[0]]?" on":"")}
      b.textContent=z[1];b.onclick=function(){IND[n][z[0]]=!IND[n][z[0]];set("ind22",IND);show()};
      show();ref.parentNode.insertBefore(b,ref);
    });
  });
  function calc(a){
    var ema=[],atr=[],i,c,tr;
    for(i=0;i<a.length;i++){
      c=a[i];tr=i?Math.max(c.h-c.l,Math.abs(c.h-a[i-1].c),Math.abs(c.l-a[i-1].c)):c.h-c.l;
      ema[i]=i?ema[i-1]+(c.c-ema[i-1])*2/21:c.c;
      atr[i]=i?atr[i-1]+(tr-atr[i-1])/10:tr;
    }
    return{ema:ema,atr:atr};
  }
  // пинбар: хвост >= 60% свечи, тело <= 30%, другой хвост <= 15%, хвост пробивает экстремум 3 свечей
  function pinbar(a,i,atr){
    var c=a[i],r=c.h-c.l;if(i<3||r<=0||r<atr*0.6)return 0;
    if(Math.abs(c.c-c.o)>r*0.3)return 0;
    var up=c.h-Math.max(c.o,c.c),dn=Math.min(c.o,c.c)-c.l,p=a.slice(i-3,i);
    if(dn>=r*0.6&&up<=r*0.15&&p.every(function(x){return c.l<x.l}))return 1;
    if(up>=r*0.6&&dn<=r*0.15&&p.every(function(x){return c.h>x.h}))return -1;
    return 0;
  }

  // линейка: зажать колесико и тянуть; любой клик убирает
  var RUL={};
  function toData(ch,e){var g=ch.g;return{t:g.lastT-(g.plotW-3*g.slot+ch.xo-e.offsetX)/g.slot*CTF,p:ch.y1-(e.offsetY-g.TP)/g.plotH*(ch.y1-ch.y0)}}
  ["cl","bn"].forEach(function(n){
    var ch=CH[n],c=ch.cv;
    c.addEventListener("mousedown",function(e){if(e.button===1)e.preventDefault()});
    c.addEventListener("pointerdown",function(e){
      if(e.button!==1){delete RUL[n];return}
      e.preventDefault();if(!ch.g)return;c.setPointerCapture(e.pointerId);
      var a=toData(ch,e);RUL[n]={a:a,b:a,drag:true};
    });
    c.addEventListener("pointermove",function(e){var r=RUL[n];if(r&&r.drag)r.b=toData(ch,e)});
    ["pointerup","pointercancel"].forEach(function(ev){c.addEventListener(ev,function(){if(RUL[n])RUL[n].drag=false})});
  });

  var oChart=drawChart;drawChart=function(n,dt){
    oChart(n,dt);
    var ch=CH[n],g=ch.g,r=RUL[n],o=IND[n];if(!g||!g.arr.length||(!r&&!o.kc&&!o.pin))return;
    var ctx=ch.cv.getContext("2d"),a=g.arr,i;
    var X=function(t){return g.plotW-3*g.slot+ch.xo-(g.lastT-t)/CTF*g.slot},Y=function(p){return g.TP+(ch.y1-p)/(ch.y1-ch.y0)*g.plotH};
    ctx.save();ctx.beginPath();ctx.rect(0,g.TP,g.plotW,g.plotH);ctx.clip();
    if(o.kc||o.pin){
      var m=calc(a);
      if(o.kc)[2,0,-2].forEach(function(mult){
        ctx.beginPath();ctx.strokeStyle=mult?"#19d3e6":"#b53df0";ctx.lineWidth=1.2;
        for(i=0;i<a.length;i++){var x=X(a[i].t)+g.slot/2,y=Y(m.ema[i]+mult*m.atr[i]);if(i)ctx.lineTo(x,y);else ctx.moveTo(x,y)}
        ctx.stroke();
      });
      // только закрытые свечи, чтобы метка не пропадала
      if(o.pin){ctx.font="bold 10px "+FAM;ctx.textAlign="center";ctx.textBaseline="middle";
        for(i=3;i<a.length-1;i++){
          var s=pinbar(a,i,m.atr[i]);if(!s)continue;
          ctx.globalAlpha=a[i].f?0.55:1;ctx.fillStyle=s>0?"#24c87d":"#f05064";
          ctx.fillText(s>0?"▲PB":"PB▼",X(a[i].t)+g.slot/2,s>0?Y(a[i].l)+9:Y(a[i].h)-9);
        }
        ctx.globalAlpha=1;
      }
    }
    if(r){
      var x1=X(r.a.t),y1=Y(r.a.p),x2=X(r.b.t),y2=Y(r.b.p),d=r.b.p-r.a.p;
      var col=d>=0?"36,200,125":"240,80,100";
      ctx.fillStyle="rgba("+col+",.16)";ctx.fillRect(x1,y1,x2-x1,y2-y1);
      ctx.strokeStyle="rgb("+col+")";ctx.lineWidth=1.5;ctx.beginPath();ctx.moveTo(x1,y1);ctx.lineTo(x2,y2);ctx.stroke();
      var txt=(d>=0?"+":"-")+fmtP(Math.abs(d),r.a.p)+"  "+(d/r.a.p*100).toFixed(3)+"%  "+Math.round((r.b.t-r.a.t)/CTF)+" св.";
      ctx.font="bold 11px "+FAM;ctx.textAlign="left";ctx.textBaseline="middle";
      var w=ctx.measureText(txt).width+10,lx=Math.max(2,Math.min(g.plotW-w-2,x2+8)),ly=Math.max(g.TP+10,Math.min(g.TP+g.plotH-10,y2));
      ctx.fillStyle="rgb("+col+")";ctx.fillRect(lx,ly-9,w,18);ctx.fillStyle="#04120c";ctx.fillText(txt,lx+5,ly);
    }
    ctx.restore();
  };

  // сигнальные уровни: навести на цену в стакане и нажать F (ещё раз — снять)
  var SIG=get("sig22",{}),mouseY={};
  function key(t){return coin+"|"+win+"|"+t}
  SIDES.forEach(function(t){V[t].c.addEventListener("mousemove",function(e){mouseY[t]=e.offsetY})});
  document.addEventListener("keydown",function(e){
    if(e.code!=="KeyF"||e.repeat||e.ctrlKey||e.metaKey||e.altKey||e.target.tagName==="INPUT"||e.target.tagName==="TEXTAREA")return;
    var t=HOV;if(!t||!V[t].have)return;e.preventDefault();
    var v=V[t],q=Math.max(1,Math.min(99,Math.round(v.cen+(v.Hc/2-mouseY[t])/RH))),L=SIG[key(t)]||(SIG[key(t)]=[]);
    var i=L.findIndex(function(s){return s.q===q});
    if(i>=0){L.splice(i,1);toast("Сигнал "+t+" "+q+"¢ снят")}
    else{L.push({q:q,up:q>=(v.bb+v.ba)/2,hit:0});toast("Сигнал "+t+" "+q+"¢ поставлен");beep("in")}
    set("sig22",SIG);
  });
  setInterval(function(){
    SIDES.forEach(function(t){var v=V[t];if(!v.have)return;
      (SIG[key(t)]||[]).forEach(function(s){
        if(s.hit||!(s.up?v.bb>=s.q:v.ba<=s.q))return;
        s.hit=Date.now();set("sig22",SIG);beep("tp");toast("🔔 "+coin+" "+t+": цена дошла до "+s.q+"¢");
      });
    });
  },100);
  var oDraw=draw;draw=function(t,dt){
    oDraw(t,dt);
    var v=V[t];if(!v.have)return;
    var ctx=v.c.getContext("2d"),W=v.c.clientWidth;
    (SIG[key(t)]||[]).forEach(function(s){
      var y=v.Hc/2-(s.q-v.cen)*RH;if(y<0||y>v.Hc)return;
      var blink=s.hit&&Date.now()-s.hit<4000&&Math.floor(Date.now()/250)%2;
      ctx.save();ctx.globalAlpha=s.hit&&Date.now()-s.hit>=4000?0.45:1;
      ctx.fillStyle=blink?"rgba(255,221,0,.5)":"rgba(255,221,0,.14)";ctx.fillRect(0,y-RH/2,W,RH);
      ctx.fillStyle="#ffd400";ctx.fillRect(0,y,W,1.5);ctx.fillRect(2,y-8,58,16);
      ctx.fillStyle="#1a1400";ctx.font="bold 11px "+FAM;ctx.textBaseline="middle";ctx.textAlign="left";ctx.fillText("F "+s.q+"¢",6,y);
      ctx.restore();
    });
  };
})();
// ───── ADDON-v23: footprint и статистика рынка ─────
var FPON=false,FPBIG=500,FPL={Up:{},Down:{}};
try{FPON=localStorage.getItem("fp24")==="1";FPBIG=Number(localStorage.getItem("fpbig"))||500}catch(e){}
var PROW0=PROWF;if(FPON)PROWF=EMB?104:148;
// строка уровня: продажи × покупки, дельта; подсветка при перевесе в 3 раза; ★ = крупные сделки
function fpRow(ctx,tok,q,e,x,y,top,w,C){
  var b=e[0],s=e[1],d=b-s,imb=b+s>=50?(b>=s*3?1:(s>=b*3?-1:0)):0,big=FPL[tok][q]||0;
  if(imb){ctx.fillStyle="rgba("+(imb>0?C.buy:C.sell)+",.18)";ctx.fillRect(x,top+1,w-2,RH-2)}
  ctx.textAlign="right";ctx.fillStyle=C.tx;
  var m=x+(EMB?w-6:w*0.64);ctx.fillText((big?"★":"")+k(s)+"×"+k(b),m,y);
  if(!EMB){ctx.fillStyle="rgb("+(d>=0?C.buy:C.sell)+")";ctx.fillText((d>=0?"+":"-")+k(Math.abs(d)),x+w-4,y)}
}
(function(){
  var SIDES=["Up","Down"],WIN=[5,15,60,300],TR,SM,since,side="Up",on=false;
  try{on=localStorage.getItem("ms24")==="1"}catch(e){}
  function put(n,v){try{localStorage.setItem(n,v)}catch(e){}}
  function reset(){TR={Up:[],Down:[]};SM={Up:[],Down:[]};FPL={Up:{},Down:{}};since=Date.now();HIT={Up:[0,0],Down:[0,0]};PEND=[];UND=[]}
  var HIT,PEND,UND,lastSig=0;
  reset();
  var oClear=clearAll;clearAll=function(){oClear();reset()};
  var oAdd=addTrades;addTrades=function(list,hist){
    oAdd(list,hist);
    list.forEach(function(a){var t=a[2]?"Down":"Up",q=Math.round(a[4]*100);TR[t].push({t:a[1],buy:!!a[3],sz:a[5]});if(a[5]>=FPBIG)FPL[t][q]=(FPL[t][q]||0)+1});
  };
  var box=document.createElement("div");box.className="box";box.id="mstat";el("charts").appendChild(box);
  box.innerHTML='<h3><span>Анализ рынка</span><span><button class="btn sm" id="msUp">Up</button> <button class="btn sm" id="msDn">Down</button></span></h3><div id="msB"></div>';
  el("msUp").onclick=function(){side="Up";render()};el("msDn").onclick=function(){side="Down";render()};
  var css=document.createElement("style");css.textContent="#mstat{flex:none!important;margin-top:8px}#msB table{width:100%;border-collapse:collapse;font-size:11px;font-variant-numeric:tabular-nums}#msB td{padding:1px 8px;text-align:right;border-bottom:1px solid var(--line)}#msB td:first-child{text-align:left;color:var(--mut)}";document.head.appendChild(css);
  function depth(m,best,dir){var s=0,i;for(i=0;i<5;i++)s+=m[best-dir*i]||0;return s}
  setInterval(function(){
    var now=Date.now();
    SIDES.forEach(function(t){
      var v=V[t];if(v.have){var b=depth(v.bid,v.bb,1),a=depth(v.ask,v.ba,-1);SM[t].push({t:now,sp:v.ba-v.bb,mid:(v.ba+v.bb)/2,liq:a+b,imb:a+b?(b-a)/(a+b)*100:0})}
      while(SM[t].length&&now-SM[t][0].t>302000)SM[t].shift();
      while(TR[t].length&&now+skew-TR[t][0].t>302000)TR[t].shift();
    });
    if(CH.bn.px)UND.push({t:now,p:CH.bn.px});while(UND.length&&now-UND[0].t>60000)UND.shift();
    SIDES.forEach(function(t){
      var v=V[t];if(!v.have)return;var pr=pressure(t);
      if(Math.abs(pr)>=25&&!PEND.some(function(x){return x.tok===t}))PEND.push({tok:t,t:now,mid:(v.ba+v.bb)/2,dir:pr>0?1:-1});
    });
    PEND=PEND.filter(function(x){if(now-x.t<10000)return true;var v=V[x.tok];if(v.have){HIT[x.tok][1]++;if(((v.ba+v.bb)/2-x.mid)*x.dir>0)HIT[x.tok][0]++}return false});
    banners();render();
  },500);
  function sign(x,d){return '<span class="'+(x>=0?"pos":"neg")+'">'+(x>=0?"+":"")+x.toFixed(d)+'</span>'}
  function calc(w){
    var now=Date.now(),sm=SM[side].filter(function(x){return now-x.t<=w*1000});
    var tr=TR[side].filter(function(x){return now+skew-x.t<=w*1000}),b=0,s=0;
    tr.forEach(function(x){if(x.buy)b+=x.sz;else s+=x.sz});
    var sec=Math.max(1,Math.min(w,(now-since)/1000)),r={rate:(tr.length/sec).toFixed(1),b:k(b),s:k(s),d:sign(b-s,0),sp:"—",imb:"—",vol:"—",rng:"—",liq:"—"};
    if(sm.length>1){
      var sp=0,im=0,sq=0,lo=99,hi=0,i;
      for(i=0;i<sm.length;i++){sp+=sm[i].sp;im+=sm[i].imb;lo=Math.min(lo,sm[i].mid);hi=Math.max(hi,sm[i].mid);if(i)sq+=Math.pow(sm[i].mid-sm[i-1].mid,2)}
      r.sp=(sp/sm.length).toFixed(1)+"¢";r.imb=sign(im/sm.length,0)+"%";r.vol=Math.sqrt(sq/(sm.length-1)).toFixed(2)+"¢";r.rng=(hi-lo).toFixed(1)+"¢";
      if(sm[0].liq)r.liq=sign((sm[sm.length-1].liq/sm[0].liq-1)*100,0)+"%";
    }
    return r;
  }
  var ROWS=[["Спред, средний","sp"],["Дисбаланс стакана (±5¢)","imb"],["Изменение ликвидности","liq"],["Сделок в секунду","rate"],["Покупки, шт","b"],["Продажи, шт","s"],["Дельта, шт","d"],["Волатильность (за 0.5с)","vol"],["Диапазон цены","rng"]];
  // давление: 50% дельта сделок за 15с, 30% дисбаланс стакана, 20% движение Binance за 5с
  function pressure(t){
    var now=Date.now(),b=0,s=0,im=0,n=0,mv=0;
    TR[t].forEach(function(x){if(now+skew-x.t<=15000){if(x.buy)b+=x.sz;else s+=x.sz}});
    SM[t].forEach(function(x){if(now-x.t<=15000){im+=x.imb;n++}});
    var u=UND.filter(function(x){return now-x.t<=5000});
    if(u.length>1)mv=Math.max(-100,Math.min(100,(u[u.length-1].p/u[0].p-1)*200000))*(t==="Up"?1:-1);
    return Math.round(0.5*(b+s?(b-s)/(b+s)*100:0)+0.3*(n?im/n:0)+0.2*mv);
  }
  function summary(){
    var pr=pressure(side),cvd=0,q,i,sq=0,h=HIT[side];
    for(q in PR[side])cvd+=PR[side][q][0]-PR[side][q][1];
    for(i=1;i<UND.length;i++)sq+=Math.pow((UND[i].p/UND[i-1].p-1)*100,2);
    var vol=UND.length>2?Math.sqrt(sq/(UND.length-1)).toFixed(4)+"%":"—";
    var big=TR[side].filter(function(x){return x.sz>=FPBIG}).slice(-3).reverse().map(function(x){return '<span class="'+(x.buy?"pos":"neg")+'">'+(x.buy?"▲":"▼")+k(x.sz)+'</span>'}).join(" ")||"нет";
    var word=pr>=25?'<b class="pos">▲ вверх</b>':(pr<=-25?'<b class="neg">▼ вниз</b>':'<b>нейтрально</b>');
    return '<div style="padding:6px 8px;line-height:1.7"><div>Давление рынка '+sign(pr,0)+' · сигнал на 10с: '+word+' <span class="mut">(сбылось '+h[0]+' из '+h[1]+')</span></div><div style="height:5px;background:var(--line);border-radius:3px;position:relative"><i style="position:absolute;top:0;bottom:0;background:'+(pr>=0?"var(--pos)":"var(--neg)")+';left:'+(pr>=0?50:50+pr/2)+'%;width:'+Math.abs(pr)/2+'%"></i></div><div>CVD окна '+sign(cvd,0)+' · волатильность актива '+vol+' · крупные '+big+'</div></div>';
  }
  var BN={};
  SIDES.forEach(function(t){var d=document.createElement("div");d.style.cssText="flex:none;height:58px;padding:4px 8px;border-bottom:1px solid var(--line);overflow:hidden;white-space:nowrap";V[t].c.parentNode.insertBefore(d,V[t].c.parentNode.children[1]);BN[t]=d});
  var oH=booksH;booksH=function(){return Math.max(150,oH()-58)};
  function banners(){
    SIDES.forEach(function(t){
      var v=V[t];if(!v.have){BN[t].innerHTML="";return}
      var pr=pressure(t),buy=Math.round((pr+100)/2),ch=Math.round((v.ba+v.bb)/2),h=HIT[t];
      var w=pr>=25?'<b class="pos">▲ ПОДОРОЖАЕТ</b>':(pr<=-25?'<b class="neg">▼ ПОДЕШЕВЕЕТ</b>':'<b class="mut">● НЕЯСНО</b>');
      BN[t].innerHTML='<div style="display:flex;justify-content:space-between;font-size:14px"><span>Шанс '+t+' по рынку <b>'+ch+'%</b></span><span>10 с: '+w+'</span></div>'+
        '<div style="display:flex;height:16px;margin:3px 0;border-radius:4px;overflow:hidden;font:bold 11px/16px system-ui;color:#fff"><span style="width:'+buy+'%;background:#1f9d66;padding-left:4px">'+(buy>=30?"ПОКУПАТЕЛИ "+buy+"%":buy+"%")+'</span><span style="flex:1;background:#c43d52;text-align:right;padding-right:4px">'+(buy<=70?"ПРОДАВЦЫ "+(100-buy)+"%":(100-buy)+"%")+'</span></div>'+
        '<div class="mut" style="font-size:10px">прогноз сбылся '+h[0]+' из '+h[1]+' раз</div>';
    });
  }
  function render(){
    box.style.display=on?"":"none";if(!on)return;
    el("msUp").className="btn sm"+(side==="Up"?" on":"");el("msDn").className="btn sm"+(side==="Down"?" on":"");
    var have=(Date.now()-since)/1000,c=WIN.map(calc);
    el("msB").innerHTML=summary()+"<table><tr><td></td>"+WIN.map(function(w){return "<td>"+(w<60?w+"с":w/60+"м")+(have<w?"*":"")+"</td>"}).join("")+"</tr>"+ROWS.map(function(r){return "<tr><td>"+r[0]+"</td>"+c.map(function(x){return "<td>"+x[r[1]]+"</td>"}).join("")+"</tr>"}).join("")+"</table>";
  }
  function btn(label,get,flip){var b=document.createElement("button");function show(){b.className="btn"+(get()?" on":"")}b.textContent=label;b.onclick=function(){flip();show()};show();el("acts").insertBefore(b,el("acts").firstChild);return b}
  btn("анализ",function(){return on},function(){on=!on;put("ms24",on?"1":"0");render()});
  var fb=btn("футпринт",function(){return FPON},function(){FPON=!FPON;put("fp24",FPON?"1":"0");PROWF=FPON?(EMB?104:148):PROW0});
  fb.title="правый клик — порог крупной сделки";
  fb.oncontextmenu=function(e){e.preventDefault();var n=Number(prompt("Крупная сделка от, шт:",FPBIG));if(n>0){FPBIG=n;put("fpbig",n);connect()}};
})();
// ───── ADDON-v24: цена-цель Polymarket ─────
var PTB={slug:"",v:null};
setInterval(function(){
  if(!M)return;var sl=M.slug;if(PTB.slug!==sl){PTB.slug=sl;PTB.v=null}
  if(PTB.v===null)fetch("/api/ptb?slug="+encodeURIComponent(sl)+"&t="+encodeURIComponent(tk),{cache:"no-store"}).then(function(r){return r.json()}).then(function(j){if(PTB.slug===sl&&j.ptb)PTB.v=j.ptb}).catch(function(){});
},3000);
// ───── ADDON-v25: крупные линии TWAP и цены-цели ─────
(function(){
  var o=drawChart;drawChart=function(n,dt){
    o(n,dt);
    var ch=CH[n],g=ch.g;if(n!=="cl"||!g||!ch.tw.length)return;
    var ctx=ch.cv.getContext("2d"),cb=ch.src==="cb",L=ch.tw[ch.tw.length-1];
    function line(p,col,dash,text,x){
      var y=g.TP+(ch.y1-p)/(ch.y1-ch.y0)*g.plotH,yy=Math.max(g.TP+9,Math.min(g.TP+g.plotH-9,y));
      ctx.save();ctx.setLineDash(dash);ctx.strokeStyle=col;ctx.lineWidth=2;ctx.beginPath();ctx.moveTo(0,yy);ctx.lineTo(g.plotW,yy);ctx.stroke();ctx.setLineDash([]);
      ctx.font="bold 11px "+FAM;ctx.textAlign="left";ctx.textBaseline="middle";
      var t=text+" "+fmtP(p,p)+(y<yy?" ↑":(y>yy?" ↓":"")),w=ctx.measureText(t).width+10;
      ctx.fillStyle=col;ctx.fillRect(x,yy-9,w,18);ctx.fillStyle="#14100a";ctx.fillText(t,x+5,yy);ctx.restore();
    }
    if(PTB.v)line(PTB.v,"#ff8a3d",[7,4],"ЦЕЛЬ Polymarket",Math.max(8,g.plotW*0.55));
  };
})();
// ───── ADDON-v26: расчётная вероятность, тренд-светофор, импульс Binance (только показывает, ордера не трогает) ─────
(function(){
  var HS=[],BS=[],ID="",TF={"1m":null,"5m":null,"15m":null},tfCoin="",tfAt=0,tfBusy=false,imp={at:0,d:0,px:0};

  // доля нормального распределения меньше x
  function ncdf(x){
    var t=1/(1+0.2316419*Math.abs(x)),d=0.3989423*Math.exp(-x*x/2);
    var p=d*t*(0.3193815+t*(-0.3565638+t*(1.781478+t*(-1.821256+t*1.330274))));
    return x>0?1-p:p;
  }
  // насколько сейчас прыгает цена: доля цены за корень из секунды
  function sigma(now){
    var i,a=CH.bn.c,sum=0,n=0,park=null,rv=null,last=null,q=0,m=0;
    for(i=Math.max(0,a.length-13);i<a.length-1;i++)if(a[i].l>0){sum+=Math.pow(Math.log(a[i].h/a[i].l),2)/2.7726;n++}
    if(n>=3)park=Math.sqrt(sum/n/300);
    for(i=0;i<HS.length;i++){
      var x=HS[i];if(now-x.t>180000)continue;
      if(!last){last=x;continue}
      var dt=(x.t-last.t)/1000;if(dt<5)continue;
      if(dt<8){q+=Math.pow(Math.log(x.p/last.p),2);m+=dt}
      last=x;
    }
    if(m>=60)rv=Math.sqrt(q/m);
    var s=rv!==null?Math.max(rv,park!==null?0.6*park:0):park;
    return s===null?null:Math.max(s,0.00001);
  }
  // средняя цена с момента from до сейчас (по времени); null, если начало пропущено
  function avgFrom(from,now){
    var i,area=0,cov=0;
    for(i=0;i<HS.length;i++){
      var a=Math.max(HS[i].t,from),b=Math.min(i+1<HS.length?HS[i+1].t:now,HS[i].t+5000);
      if(b>a){area+=HS[i].p*(b-a);cov+=b-a}
    }
    return cov>=(now-from)*0.9&&cov>0?area/cov:null;
  }
  // свежая ли цена: на Coinbase статус Chainlink всегда «плохой», поэтому смотрим на время последнего тика
  function fresh(){
    var a=CH.cl;
    return !!a.px&&(a.src==="cb"?Date.now()-a.tickAt<8000:!!(a.st&&a.st.ok));
  }
  // итог = средняя цена за последние 60 с окна против цены-цели
  function probUp(now){
    var a=CH.cl;
    if(!M||!NAV||NAV.state!=="live")return{why:"окно сейчас не идёт"};
    if(PTB.slug!==M.slug||!PTB.v)return{why:"нет цены-цели"};
    if(!fresh())return{why:"нет свежей цены"};
    var left=(M.closeMs-now)/1000,s=sigma(now),mean=a.px,sec;
    if(left<=0)return{why:"окно закончилось"};
    if(s===null)return{why:"собираю данные"};
    if(left>=60)sec=left-40; // (left-60) до начала усреднения + 60/3 внутри него
    else{
      var done=60-left,av=done>0.5?avgFrom(M.closeMs-60000,now):a.px;
      if(av===null)return{why:"нет начала последней минуты"};
      mean=(av*done+a.px*left)/60; // часть итога уже известна
      sec=left*left*left/10800;
    }
    // Coinbase немного расходится с Chainlink: у самой цели ему верить нельзя
    if(a.src==="cb"&&Math.abs(mean-PTB.v)<PTB.v*0.0003)return{why:"цена у самой цели, без Chainlink не понять"};
    var sd=s*a.px*Math.sqrt(sec),p=sd>0?ncdf((mean-PTB.v)/sd):(mean>=PTB.v?1:0);
    return{p:Math.max(1,Math.min(99,Math.round(p*100))),approx:a.src==="cb",by:a.ag?"общей цене бирж":"Coinbase"};
  }

  // тренд: EMA 9 против EMA 21 на 1м, 5м, 15м (Binance фьючерс)
  function loadTf(){
    if(tfCoin!==coin){tfCoin=coin;TF={"1m":null,"5m":null,"15m":null};tfAt=0;tfBusy=false}
    if(MOCKC||tfBusy||Date.now()-tfAt<5000)return;
    tfBusy=true;tfAt=Date.now();var c=coin;
    Promise.all(Object.keys(TF).map(function(iv){
      return fetch("https://fapi.binance.com/fapi/v1/klines?symbol="+c+"USDT&interval="+iv+"&limit=100")
        .then(function(r){return r.json()})
        .then(function(rows){if(c===coin&&rows.length>=21)TF[iv]={c:rows.map(function(r){return+r[4]}),at:Date.now()}})
        .catch(function(){});
    })).then(function(){if(c===coin)tfBusy=false});
  }
  function trend(iv){
    var x=TF[iv];if(!x||Date.now()-x.at>30000)return 0;
    var a=x.c,i,e9=a[0],e21=a[0];
    for(i=1;i<a.length;i++){
      var p=(i===a.length-1&&CH.bn.px)?CH.bn.px:a[i]; // последняя свеча — по живой цене
      e9+=(p-e9)*0.2;e21+=(p-e21)/11;
    }
    return e9>e21?1:-1;
  }

  var bar=document.createElement("div");bar.id="sigBar";
  bar.style.cssText="flex:none;display:flex;flex-wrap:wrap;gap:2px 14px;align-items:center;margin-bottom:6px;padding:5px 10px;border:1px solid var(--line);border-radius:8px;background:var(--panel);font-size:13px;font-variant-numeric:tabular-nums";
  el("charts").insertBefore(bar,el("charts").firstChild);

  setInterval(function(){
    var now=Date.now()+skew,id=coin+"|"+CH.cl.src;
    if(id!==ID){ID=id;HS=[];BS=[];imp={at:0,d:0,px:0}}
    loadTf();
    if(fresh())HS.push({t:now,p:CH.cl.px});
    while(HS.length&&now-HS[0].t>200000)HS.shift();
    if(CH.bn.px&&Date.now()-CH.bn.wsAt<3000)BS.push({t:now,p:CH.bn.px});else BS=[];
    while(BS.length&&now-BS[0].t>5200)BS.shift();

    // импульс: ход Binance за 5 с заметно больше обычного
    var s=sigma(now);
    if(s!==null&&BS.length>1&&now-BS[0].t>=3000){
      var d=BS[BS.length-1].p-BS[0].p,rel=Math.abs(d)/BS[0].p;
      if(rel>Math.max(2.5*s*Math.sqrt(5),0.0002))imp={at:now,d:d,px:BS[0].p};
    }

    var r=probUp(now),h="",v=V.Up,w=V.Down;
    if(r.why)h='<span class="mut" title="расчётная вероятность">Up ≈ — ('+r.why+')</span>';
    else{
      h='<b style="font-size:16px" class="'+(r.p>50?"pos":(r.p<50?"neg":""))+'" title="оценка по формуле, не гарантия">Up ≈ '+r.p+'%'+(r.approx?" (по "+r.by+", грубо)":"")+'</b>';
      if(v.have){
        h+='<span class="mut">рынок '+Math.round((v.bb+v.ba)/2)+'%</span>';
        if(!r.approx){
          // сравниваем с ask: по этой цене реально можно купить
          var eu=r.p-v.ba,ed=w.have?(100-r.p)-w.ba:-100;
          if(eu>=7)h+='<b class="upl">Up дешевле расчёта на '+eu+'¢</b>';
          else if(ed>=7)h+='<b class="dnl">Down дешевле расчёта на '+ed+'¢</b>';
        }
      }
    }
    var t=["1m","5m","15m"].map(trend),sum=t[0]+t[1]+t[2];
    h+='<span title="EMA 9 и 21, Binance">';
    ["1м","5м","15м"].forEach(function(n,i){h+=n+' <span class="'+(t[i]>0?"pos":(t[i]<0?"neg":"mut"))+'">●</span> '});
    h+='<b>'+(t.indexOf(0)>=0?"тренд: нет данных":(sum===3?"тренд вверх":(sum===-3?"тренд вниз":"тренда нет")))+'</b></span>';
    if(now-imp.at<4000)h+='<b class="'+(imp.d>0?"pos":"neg")+'">⚡ Binance '+(imp.d>0?"▲ +":"▼ −")+fmtP(Math.abs(imp.d),imp.px)+'</b>';
    bar.innerHTML=h;
  },250);
})();
// ───── ADDON-v27: один стакан (сверху вторая сторона, снизу выбранная). Только вид: клики и клавиши как были ─────
(function(){
  try{ONE.on=localStorage.getItem("one27")==="1";ONE.side=localStorage.getItem("one27s")==="Down"?"Down":"Up"}catch(e){}
  var css=document.createElement("style");
  css.textContent="body.one .grid{grid-template-columns:minmax(0,1fr) 0 0!important}body.one.oneDn .grid{grid-template-columns:0 0 minmax(0,1fr)!important}"+
    "body.one #vsp2,body.one:not(.oneDn) .grid>.box:nth-child(3),body.one.oneDn .grid>.box:nth-child(1){visibility:hidden;border:0;min-width:0}"+
    ".oneSw{display:none}body.one .oneSw{display:inline}.oneOth{color:#e0b341;font-weight:700}";
  document.head.appendChild(css);

  var heads={Up:V.Up.c.parentNode.querySelector("h3"),Down:V.Down.c.parentNode.querySelector("h3")},name={Up:heads.Up.firstChild,Down:heads.Down.firstChild},oth={},sws=[];
  ["Up","Down"].forEach(function(t){
    var w=document.createElement("span");w.className="oneSw";
    ["Up","Down"].forEach(function(s){
      var b=document.createElement("button");b.textContent=s.toUpperCase();b.onclick=function(){ONE.side=s;apply()};w.appendChild(b);sws.push([b,s]);
    });
    oth[t]=document.createElement("span");oth[t].className="oneOth oneSw";
    heads[t].insertBefore(oth[t],heads[t].lastChild);heads[t].insertBefore(w,heads[t].lastChild);
  });
  var tog=document.createElement("button");tog.textContent="один стакан";tog.onclick=function(){ONE.on=!ONE.on;apply()};el("acts").insertBefore(tog,el("acts").firstChild);
  function apply(){
    try{localStorage.setItem("one27",ONE.on?"1":"0");localStorage.setItem("one27s",ONE.side)}catch(e){}
    tog.className="btn"+(ONE.on?" on":"");
    document.body.classList.toggle("one",ONE.on);document.body.classList.toggle("oneDn",ONE.on&&ONE.side==="Down");
    name.Up.textContent=ONE.on?"▼ DOWN сверху · ▲ UP снизу · клики = UP":"▲ UP";
    name.Down.textContent=ONE.on?"▲ UP сверху · ▼ DOWN снизу · клики = DOWN":"▼ DOWN";
    sws.forEach(function(x){x[0].className="btn sm"+(x[1]===ONE.side?" on":"")});
    B.Up=[];B.Down=[];HOV=null;
  }

  // пузыри и вспышки: сделки второй стороны переносим на лестницу выбранной (цена 100−q, покупка становится продажей)
  var oAdd=addTrades;addTrades=function(list,hist){
    oAdd(list,hist);
    if(!ONE.on||hist)return;
    var nowS=Date.now()+skew,m=ONE.side;
    list.forEach(function(a){
      if((a[2]?"Down":"Up")===m)return;
      var q=100-Math.round(a[4]*100),side=a[3]?"SELL":"BUY",sz=a[5],L=B[m],b=null,j;
      var f=FL[m][q];if(f&&f.side===side&&Date.now()-f.t<450){f.sz+=sz;f.t=Date.now()}else FL[m][q]={t:Date.now(),side:side,sz:sz};
      LT[m]={q:q,side:side,t:Date.now()};
      for(j=L.length-1;j>=0&&j>=L.length-14;j--){var x=L[j];if(x.q===q&&x.side===side&&Math.abs(a[1]-x.tL)<400){b=x;break}}
      if(b){b.sz+=sz;b.n++;b.tL=a[1];b.u=Date.now()}
      else{var age=Math.min(800,Math.max(0,nowS-a[1]));L.push({q:q,side:side,sz:sz,n:1,tL:a[1],p0:P-age/1000*spd,r:2,u:Date.now()});if(L.length>600)L.shift()}
    });
  };

  var oDraw=draw;draw=function(t,dt){
    if(!ONE.on){oDraw(t,dt);return}
    if(t!==ONE.side)return;
    // объёмы по ценам складываем с двух сторон только на время рисования
    var own=PR[t],other=PR[t==="Up"?"Down":"Up"],sum={},q,c;
    for(q in own)sum[q]=[own[q][0],own[q][1]];
    for(q in other){c=100-Number(q);if(!sum[c])sum[c]=[0,0];sum[c][0]+=other[q][1];sum[c][1]+=other[q][0]}
    PR[t]=sum;oDraw(t,dt);PR[t]=own;
    // цена второй стороны рядом с ценой
    var v=V[t];if(!v.have)return;
    var ctx=v.c.getContext("2d");ctx.save();ctx.font="9px "+FAM;ctx.textAlign="left";ctx.textBaseline="middle";ctx.fillStyle=palette().mut;
    for(q=1;q<=99;q++){var y=v.Hc/2-(q-v.cen)*RH;if(y>-RH&&y<v.Hc+RH)ctx.fillText(String(100-q),v.prx+11,y)}
    ctx.restore();
  };

  // если по скрытой стороне есть позиция или заявки, это должно быть видно
  setInterval(function(){
    if(!ONE.on)return;
    var m=ONE.side,o=m==="Up"?"Down":"Up",S=PS(),h="";
    if(S){
      var p=S.pos[o],n=S.orders.filter(function(x){return x.tok===o}).length,pd=((REAL?LIVE.pend:S.pend)||[]).filter(function(x){return x.tok===o}).length;
      if(p&&p.n)h+=" поза "+Math.round(p.n*100)/100+" шт";
      if(n)h+=" лимиток "+n;
      if(pd)h+=" отложек "+pd;
      if(h)h="⚠ "+o.toUpperCase()+":"+h;
    }
    oth[m].textContent=h;
  },250);
  apply();
})();
// ───── ADDON-v28: мелкие свечи токена внутри текущего окна (кнопка «токен» на нижнем графике) ─────
(function(){
  var on=false,TF=5,T=[],VOL=[];
  try{on=localStorage.getItem("tok28")==="1";TF=Number(localStorage.getItem("tok28tf"))||5}catch(e){}
  function put(n,v){try{localStorage.setItem(n,v)}catch(e){}}
  function side(){return ONE.on?ONE.side:"Up"}
  var ref=el("lnBn"),wrap=ref.parentNode,first=wrap.firstChild,tfs=[];
  var btn=document.createElement("button");btn.textContent="токен";btn.title="свечи токена вместо Binance";wrap.insertBefore(btn,first);
  [[5,"5с"],[15,"15с"],[60,"1м"]].forEach(function(z){
    var b=document.createElement("button");b.textContent=z[1];b.onclick=function(){TF=z[0];put("tok28tf",TF);show()};wrap.insertBefore(b,first);tfs.push([b,z[0]]);
  });
  function show(){
    btn.className="btn sm"+(on?" on":"");
    tfs.forEach(function(x){x[0].style.display=on?"":"none";x[0].className="btn sm"+(x[1]===TF?" on":"")});
    ["bnS"].forEach(function(i){el(i).style.display=on?"none":""});
    Array.prototype.forEach.call(wrap.querySelectorAll("button"),function(b){
      if(b!==btn&&!tfs.some(function(x){return x[0]===b}))b.style.display=on?"none":"";
    });
  }
  btn.onclick=function(){on=!on;put("tok28",on?"1":"0");show()};show();

  // цены храним всегда как цену Up
  var oClear=clearAll;clearAll=function(){oClear();T=[];VOL=[]};
  var oAdd=addTrades;addTrades=function(list,hist){
    oAdd(list,hist);
    list.forEach(function(a){
      var p=a[2]?100-a[4]*100:a[4]*100;
      VOL.push([a[1],a[5]]);
      if(hist)T.push([a[1],p]); // то, что было до открытия страницы, берём из сделок
    });
    if(hist)T.sort(function(x,y){return x[0]-y[0]});
  };
  setInterval(function(){
    var v=V.Up;
    if(M&&NAV&&NAV.state==="live"&&v.have)T.push([Date.now()+skew,(v.bb+v.ba)/2]); // живая цена: середина стакана
    if(T.length>8000)T.splice(0,T.length-8000);
    if(VOL.length>20000)VOL.splice(0,VOL.length-20000);
  },200);

  var oDraw=drawChart;drawChart=function(n,dt){
    if(n!=="bn"||!on){oDraw(n,dt);return}
    var cv=CH.bn.cv,W=cv.clientWidth,Ht=cv.clientHeight,dpr=window.devicePixelRatio||1;if(!W||!Ht)return;
    if(cv.width!==Math.round(W*dpr)||cv.height!==Math.round(Ht*dpr)){cv.width=Math.round(W*dpr);cv.height=Math.round(Ht*dpr)}
    var ctx=cv.getContext("2d"),C=palette();
    ctx.setTransform(dpr,0,0,dpr,0,0);ctx.fillStyle=C.bg;ctx.fillRect(0,0,W,Ht);ctx.font="11px "+FAM;ctx.textBaseline="middle";ctx.textAlign="left";
    if(!M||!T.length){ctx.fillStyle=C.mut;ctx.fillText("ждём цены токена…",10,20);return}
    var dn=side()==="Down",AX=48,TP=10,BH=20,VH=36,pw=W-AX,ph=Ht-TP-BH-VH,len=M.closeMs-M.openMs,cnt=Math.ceil(len/(TF*1000)),slot=pw/cnt;
    var K=[],vol=[],i,k0,p,idx,lo=100,hi=0,maxV=1;
    for(i=0;i<T.length;i++){
      idx=Math.floor((T[i][0]-M.openMs)/(TF*1000));if(idx<0||idx>=cnt)continue;
      p=dn?100-T[i][1]:T[i][1];k0=K[idx];
      if(!k0)K[idx]={o:p,h:p,l:p,c:p};else{k0.h=Math.max(k0.h,p);k0.l=Math.min(k0.l,p);k0.c=p}
    }
    for(i=0;i<VOL.length;i++){idx=Math.floor((VOL[i][0]-M.openMs)/(TF*1000));if(idx<0||idx>=cnt)continue;vol[idx]=(vol[idx]||0)+VOL[i][1];if(vol[idx]>maxV)maxV=vol[idx]}
    K.forEach(function(x){lo=Math.min(lo,x.l);hi=Math.max(hi,x.h)});
    if(lo>hi){ctx.fillStyle=C.mut;ctx.fillText("ждём цены токена…",10,20);return}
    // шкала подстраивается под ход цены, но не уже 10¢
    var pad0=Math.max((hi-lo)*0.1,(10-(hi-lo))/2,1);lo=Math.max(0,lo-pad0);hi=Math.min(100,hi+pad0);
    var Y=function(q){return TP+(hi-q)/(hi-lo)*ph},step=Math.max(1,niceStep((hi-lo)/5)),g;
    for(g=Math.ceil(lo/step)*step;g<=hi;g+=step){ctx.fillStyle=C.grid;ctx.fillRect(0,Y(g),pw,1);ctx.fillStyle=C.mut;ctx.fillText(Math.round(g)+"¢",pw+6,Y(g))}
    if(lo<50&&hi>50){ctx.fillStyle=C.grid2;ctx.fillRect(0,Y(50),pw,1)}
    var lastC=null;
    for(i=0;i<cnt;i++){
      k0=K[i];var x=i*slot+slot/2,w=Math.max(1,slot*0.68);
      if(vol[i]){ctx.fillStyle=C.grid2;var vh=vol[i]/maxV*(VH-4);ctx.fillRect(x-w/2,Ht-BH-vh,w,vh)}
      if(!k0)continue;
      ctx.fillStyle=k0.c>=k0.o?"#24c87d":"#f05064";
      ctx.fillRect(Math.round(x)-0.5,Y(k0.h),1,Math.max(1,Y(k0.l)-Y(k0.h)));
      ctx.fillRect(x-w/2,Math.min(Y(k0.o),Y(k0.c)),w,Math.max(1,Math.abs(Y(k0.o)-Y(k0.c))));
      lastC=k0.c;
    }
    ctx.textAlign="center";ctx.fillStyle=C.mut;
    for(i=0;i<=len/60000;i+=(len>300000?3:1)){var tx=i*60000/len*pw;ctx.fillText(i+"м",Math.max(10,Math.min(pw-10,tx)),Ht-BH/2)}
    ctx.textAlign="left";
    // твоя цена входа
    var S=PS(),ps=S?S.pos[side()]:null;
    if(ps&&ps.n&&ps.avg>lo&&ps.avg<hi){
      var ey=Y(ps.avg);ctx.save();ctx.setLineDash([5,4]);ctx.strokeStyle="#ff9a2e";ctx.beginPath();ctx.moveTo(0,ey);ctx.lineTo(pw,ey);ctx.stroke();ctx.restore();
      ctx.fillStyle="#ff9a2e";ctx.fillText("вход "+ps.avg.toFixed(1)+"¢",6,ey-8);
    }
    if(lastC!==null){var yy=Y(lastC);ctx.fillStyle="#3f8fe8";ctx.fillRect(pw,yy-8,AX,16);ctx.fillStyle="#fff";ctx.fillText(Math.round(lastC)+"¢",pw+6,yy)}
  };
  var oUI=chartUI;chartUI=function(){oUI();if(on)el("bnT").textContent="Токен "+side().toUpperCase()+" "+coin};
})();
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
  const hist: Array<{ t: number; real: number }> = [], rl = new Map<string, number>();
  const add = (id: string, t: number, real: number): void => { hist.push({ t, real }); rl.set(id, (rl.get(id) ?? 0) + real); };
  for (const x of list) {
    const id = String(x.asset ?? ""), size = Number(x.size), usd = Number(x.usdcSize), t = Number(x.timestamp) * 1000;
    if (x.type === "TRADE" && x.side === "BUY") {
      const h = held.get(id) ?? { n: 0, cost: 0, rlp: 0, cond: String(x.conditionId), t };
      h.n += size; h.cost += usd; h.t = t; held.set(id, h);
    } else if (x.type === "REDEEM" && !id) {
      let cost = 0, last = "";
      for (const [k, h] of held) if (h.cond === String(x.conditionId)) { cost += h.cost; last = k; held.delete(k); }
      if (last) add(last, t, usd - cost);
    } else {
      const h = held.get(id);
      if (!h || !(size > 0)) continue;
      const take = Math.min(size, h.n), part = h.cost * take / h.n, real = usd * take / size - part;
      h.n -= take; h.cost -= part; h.rlp += real; add(id, t, real);
      if (h.n < 0.01) held.delete(id);
    }
  }
  for (const [id, h] of held) { const r = done.get(id); if (r !== undefined) { add(id, h.t, r * h.n - h.cost); held.delete(id); } } // сгоревшие/невыкупленные
  hist.sort((a, b) => a.t - b.t);
  return { hist, held, rl };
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
      conditionId: a.condition_id, eventSlug: a.event_slug, slug: a.slug, timestamp: a.timestamp,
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
interface LPend { id: number; slug: string; key: string; tok: "Up" | "Down"; tokenId: string; q: number; dir: "down" | "up"; n: number; side?: "BUY" | "SELL" }
const MIN_LIM = 5; // минимальная лимитка на бирже, шт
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
  const pend = lPend.filter((o) => mk && o.slug === mk.m.eventSlug).map((o) => ({ id: o.id, tok: o.tok, q: o.q, n: o.n, dir: o.dir, side: o.side }));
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
  const sellAll = b.side === "SELL"; // рыночная продажа: берём точное число акций (с дробной частью), иначе остаётся «хвост»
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
    if (side === "SELL") { const fr = freeShares(tokenId); if (fr < 0.01) throw new Error("нет свободных акций для продажи"); n = Math.floor(Math.min(nRaw, fr) * 100) / 100; if (n >= MIN_LIM) n = Math.floor(n); }
    // меньше минимума биржи: заявку держит терминал и по достижении цены бьёт по рынку
    if (n < MIN_LIM) {
      if (side === "BUY" && n * q / 100 < 1) throw new Error(`биржа не принимает покупку меньше $1: ${n} шт × ${q}¢`);
      lPend.push({ id: ++pendSeq, slug: mk.m.eventSlug, key: mk.key, tok, tokenId, q, n, side, dir: side === "BUY" ? "down" : "up" });
      return { ok: true, msg: `Малая лимитка ${tok} ${n} @ ${q}¢: по достижении цены уйдёт по рынку` };
    }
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
    const bid = bk && bk.b.length ? bk.b[0][0] : null;
    const px = o.side === "SELL" ? bid : ask;
    if (px === null) continue;
    if (!(o.dir === "down" ? px <= o.q : px >= o.q)) continue;
    drop();
    runTok(o.tokenId, () => liveOrder({ key: o.key, slug: o.slug, tok: o.tok, side: o.side ?? "BUY", kind: "mkt", n: o.n }))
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

// ───── цена-цель из открытого Gamma API (ключ не нужен) ─────
const ptbMemo = new Map<string, { v: number | null; at: number }>();
async function gammaMeta(slug: string): Promise<any> {
  const r = await fetch("https://gamma-api.polymarket.com/events?slug=" + encodeURIComponent(slug), { signal: AbortSignal.timeout(4000) });
  const j: any = await r.json();
  const m = j?.[0]?.eventMetadata;
  return typeof m === "string" ? JSON.parse(m) : m;
}
async function priceToBeat(slug: string): Promise<number | null> {
  const m = /^(.*-(5|15)m-)(\d+)$/.exec(slug);
  if (!m) return null;
  const c = ptbMemo.get(slug);
  if (c && (c.v !== null || Date.now() - c.at < 5000)) return c.v;
  ptbMemo.set(slug, { v: null, at: Date.now() });
  let v: number | null = null;
  try { v = Number((await gammaMeta(slug))?.priceToBeat) || null; } catch { /* */ }
  // цель окна = итоговая цена предыдущего окна
  if (v === null) try { v = Number((await gammaMeta(m[1] + (Number(m[3]) - Number(m[2]) * 60)))?.finalPrice) || null; } catch { /* */ }
  ptbMemo.set(slug, { v, at: Date.now() });
  return v;
}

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
    if (url.pathname === "/api/ptb") { jsonOut(res, { ptb: await priceToBeat(url.searchParams.get("slug") ?? "") }); return; }
    if (url.pathname === "/api/hist") { jsonOut(res, lHist); return; }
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
