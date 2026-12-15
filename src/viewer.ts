/**
 * «Polymarket Live» v23.1 — терминал-просмотр (стакан + лента + графики), как Tiger/cScalp, но для Polymarket.
 * Торговля: бумажная (в браузере, деньги не трогает) и РЕАЛ (только при DOM_LIVE=on + DOM_TOKEN + PRIVATE_KEY + FUNDER_ADDRESS и кнопке РЕАЛ).
 *
 * Запуск:        npx tsx src/viewer.ts            (нужны файлы viewer.ts, trade.ts, viewer.html — рядом)
 * Переменные:    PORT (Railway задаёт сам), DOM_TOKEN (если задан — открывать https://<домен>/?t=<токен>),
 *                DOM_MOCK=1 (выдуманные данные, чтобы посмотреть вид без Polymarket)
 *                по желанию: PM_API_KEY / PM_API_SECRET / PM_API_PASSPHRASE — настоящий Chainlink-поток Polymarket
 *
 * v23.1: конфляция теперь считает порог от реального RTT клиента (раньше порог 250 мс был меньше пинга
 *        Вьетнам—сервер ~300 мс, и канал работал по схеме «отправил — жди ack», отсюда паузы каждые ~0.5 с).
 *        Сверка с REST больше не считает расхождением то, что вызвано событиями, пришедшими во время запроса.
 */
import http from "node:http";
import fs from "node:fs";
import type { Socket } from "node:net";
import WebSocket, { WebSocketServer } from "ws";
import { createTrade } from "./trade.js";

const PORT = Number(process.env.PORT ?? 3000);
const TOKEN = process.env.DOM_TOKEN ?? "";
const MOCK = process.env.DOM_MOCK === "1";
const CLOB = (process.env.NEX_CLOB_URL ?? process.env.CLOB_HOST ?? "https://clob.polymarket.com").replace(/\/+$/, "");
const WS_URL = (process.env.NEX_WS_URL ?? "wss://ws-subscriptions-clob.polymarket.com").replace(/\/+$/, "") + "/ws/market";
const COINS = [
  { short: "BTC", name: "Bitcoin" }, { short: "ETH", name: "Ethereum" }, { short: "SOL", name: "Solana" },
  { short: "XRP", name: "XRP" }, { short: "DOGE", name: "Dogecoin" },
];
const TFS = [{ suffixes: ["up-or-down-5m"], minutes: 5 }, { suffixes: ["up-or-down-15m"], minutes: 15 }];
const TRADE_CAP = 3000;

// ───────────────────────── рынки ─────────────────────────
interface Mkt { key: string; coin: string; w: number; slug: string; title: string; openMs: number; closeMs: number; up: string; dn: string }
const mktAll = new Map<string, Mkt>();
let lists = new Map<string, Mkt[]>();
const keyOf = (c: string, w: number): string => `${c}|${w}`;
const PAST_KEEP_MS = 15 * 60_000, NEXT_KEEP = 3, GRACE_MS = 120_000;

function rebuildLists(found: Mkt[]): void {
  const now = Date.now();
  for (const m of found) mktAll.set(m.slug, m);
  for (const [slug, m] of [...mktAll]) if (m.closeMs < now - PAST_KEEP_MS) mktAll.delete(slug);
  const ls = new Map<string, Mkt[]>();
  for (const m of mktAll.values()) { const a = ls.get(m.key) ?? []; a.push(m); ls.set(m.key, a); }
  for (const [k, a] of ls) {
    a.sort((x, y) => x.closeMs - y.closeMs);
    let li = a.findIndex((m) => m.closeMs > now);
    if (li < 0) li = a.length - 1;
    const keep = a.filter((_, i) => i <= li + NEXT_KEEP);
    for (const m of a) if (!keep.includes(m)) mktAll.delete(m.slug);
    ls.set(k, keep);
  }
  lists = ls;
}

type Discover = (tfs: any) => Promise<any[]>;
let discover: Discover | null = null;
async function refreshMarkets(): Promise<void> {
  const now = Date.now();
  if (MOCK) {
    const found: Mkt[] = [];
    for (const c of COINS) for (const w of [5, 15]) {
      const step = w * 60_000, base = Math.floor(now / step) * step;
      for (let q = -1; q <= 3; q++) {
        const openMs = base + q * step, slug = `mock-${c.short}-${w}-${openMs}`;
        found.push({ key: keyOf(c.short, w), coin: c.short, w, slug, title: `${c.name} Up or Down (тест) ${new Date(openMs).toISOString().slice(11, 16)} UTC`, openMs, closeMs: openMs + step, up: slug + "-up", dn: slug + "-dn" });
      }
    }
    rebuildLists(found);
    return;
  }
  try {
    if (!discover) discover = (await import("./cryptoMarketDiscovery.js")).discoverCryptoUpDownMarkets as Discover;
    const all = await discover(TFS);
    const found: Mkt[] = [];
    for (const m of all) {
      const c = COINS.find((x) => x.name === m.coin);
      if (!c || (m.windowMinutes !== 5 && m.windowMinutes !== 15) || m.closeTimeMs < now - PAST_KEEP_MS) continue;
      found.push({ key: keyOf(c.short, m.windowMinutes), coin: c.short, w: m.windowMinutes, slug: m.eventSlug, title: m.title, openMs: m.closeTimeMs - m.windowMinutes * 60_000, closeMs: m.closeTimeMs, up: m.upTokenId, dn: m.downTokenId });
    }
    if (found.length) rebuildLists(found);
  } catch (e) { console.log("[v23] рынки не обновились:", (e as Error).message); }
}

function pick(key: string, pin: string, now: number): { mk: Mkt | null; nav: any } {
  const L = lists.get(key) ?? [];
  if (!L.length) return { mk: null, nav: null };
  let li = L.findIndex((m) => m.closeMs > now);
  if (li < 0) li = L.length - 1;
  let idx = li;
  const pi = pin ? L.findIndex((m) => m.slug === pin) : -1;
  if (pi >= 0) idx = pi;
  else if (li > 0 && L[li - 1].closeMs <= now && now - L[li - 1].closeMs < GRACE_MS) idx = li - 1; // окно кончилось — держим, пока не придёт резолв
  const mk = L[idx];
  return { mk, nav: { prev: idx > 0 ? L[idx - 1].slug : null, next: idx + 1 < L.length ? L[idx + 1].slug : null, state: mk.closeMs <= now ? "closed" : mk.openMs > now ? "future" : "live", pinned: pi >= 0 } };
}

// ───────────────────────── клиенты (браузеры) ─────────────────────────
interface Client {
  ws: WebSocket; key: string; pin: string; cur: Mkt | null; navSig: string; toks: Set<string>;
  q: Map<string, Map<number, number>>; snap: Set<string>; trades: any[][]; cq: Array<[number, number]>;
  seq: number; inflight: Array<[number, number]>; conf: boolean; confN: number; lastSend: number; lastCs: number; alive: boolean; coin: string;
  evSince: number; liveSig: string; liveAt: number;
  rtt: number; // сглаженный реальный RTT до браузера, мс (по ack)
}
const clients = new Set<Client>();
let sched = false;
function kick(): void { if (sched) return; sched = true; setImmediate(() => { sched = false; flushAll(); trade.onBook(); }); }

function emitDelta(tok: string, side: number, mills: number, size: number): void {
  for (const c of clients) {
    if (!c.toks.has(tok) || c.snap.has(tok)) continue;
    let m = c.q.get(tok);
    if (!m) { m = new Map(); c.q.set(tok, m); }
    m.set(side * 1000 + mills, size); // последнее значение уровня побеждает — очередь не растёт
  }
}
function emitSnap(tok: string): void { for (const c of clients) if (c.toks.has(tok)) { c.snap.add(tok); c.q.delete(tok); } }

// ───────────────────────── живой стакан (ядро) ─────────────────────────
interface LiveBook { bids: Map<number, number>; asks: Map<number, number>; seeded: boolean; lastEv: number; wsAt: number; bad: boolean; badSince: number; vAt: number; vBad: number; quirk: number; said?: { bb: number; ba: number } }
const books = new Map<string, LiveBook>();
const mills = (p: number): number => Math.round(p * 1000);
let resyncN = 0, wsOpen = false, wsSince = 0, lastRaw = 0, pmGap = { at: 0, ms: 0 };

function getBook(tok: string): LiveBook {
  let b = books.get(tok);
  if (!b) { b = { bids: new Map(), asks: new Map(), seeded: false, lastEv: 0, wsAt: 0, bad: false, badSince: 0, vAt: 0, vBad: 0, quirk: 0 }; books.set(tok, b); }
  return b;
}
function setSide(m: Map<number, number>, arr: any[] | undefined): void {
  m.clear();
  for (const o of arr ?? []) { const px = Number(o.price), sz = Number(o.size); if (px > 0 && px < 1 && sz > 0) m.set(mills(px), sz); }
}
function topMills(m: Map<number, number>, bid: boolean): number | null {
  let t: number | null = null;
  for (const k of m.keys()) if (t === null || (bid ? k > t : k < t)) t = k;
  return t;
}
const lvls = (m: Map<number, number>): number[][] => { const o: number[][] = []; for (const [k, v] of m) o.push([k, v]); return o; };

function applyBook(ev: any): void {
  const tok = String(ev.asset_id), lb = getBook(tok), now = Date.now();
  setSide(lb.bids, ev.bids); setSide(lb.asks, ev.asks);
  lb.seeded = true; lb.lastEv = lb.wsAt = now; lb.bad = false; lb.badSince = 0;
  emitSnap(tok);
}
function applyChange(c: any): boolean {
  const px = Number(c.price), sz = Number(c.size);
  if (!(px > 0 && px < 1) || !Number.isFinite(sz)) return false;
  const tok = String(c.asset_id), lb = getBook(tok), buy = String(c.side).toUpperCase() === "BUY", mm = mills(px);
  const side = buy ? lb.bids : lb.asks;
  if (sz > 0) side.set(mm, sz); else side.delete(mm);
  lb.lastEv = lb.wsAt = Date.now();
  emitDelta(tok, buy ? 0 : 1, mm, sz > 0 ? sz : 0);
  return true;
}

// Биржа в каждом price_change пишет свой лучший бид/аск. Не совпали дольше ~130 мс — стакан недостоверен, сверяем с REST.
function validateTop(tok: string, bb: number, ba: number): void {
  const lb = books.get(tok);
  if (!lb || MOCK) return;
  lb.said = { bb, ba };
  checkSaid(tok);
}
function checkSaid(tok: string): void {
  const lb = books.get(tok);
  if (!lb || !lb.said || !lb.seeded) return;
  const now = Date.now();
  if (lb.quirk > now) return;
  const { bb, ba } = lb.said;
  const eb = bb > 0 && bb < 1 ? mills(bb) : null, ea = ba > 0 && ba < 1 ? mills(ba) : null;
  const tb = topMills(lb.bids, true), ta = topMills(lb.asks, false);
  const crossed = tb !== null && ta !== null && tb >= ta;
  if (!crossed && tb === eb && ta === ea) { lb.badSince = 0; return; }
  if (!lb.badSince) { lb.badSince = now; setTimeout(() => checkSaid(tok), 140); return; }
  if (now - lb.badSince < 120) return;
  if (!lb.bad) { lb.bad = true; console.log(`[v23] стакан …${tok.slice(-6)} не совпал с лучшими ценами биржи (${bb}/${ba})`); }
  if (now - (verifyAt.get(tok) ?? 0) > 400) { verifyAt.set(tok, now); void verifyBook(tok); }
}

const vflight = new Map<string, Promise<void>>();
const verifyAt = new Map<string, number>();
function verifyBook(tok: string): Promise<void> {
  if (MOCK) return Promise.resolve();
  const ex = vflight.get(tok);
  if (ex) return ex;
  const p = doVerify(tok).finally(() => { vflight.delete(tok); });
  vflight.set(tok, p);
  return p;
}
async function doVerify(tok: string): Promise<void> {
  const lb = getBook(tok);
  const t0 = Date.now(), ev0 = lb.lastEv, wsRecent = t0 - lb.lastEv < 300;
  try {
    const r = await fetch(`${CLOB}/book?token_id=${tok}`, { signal: AbortSignal.timeout(3000) });
    if (!r.ok) throw new Error("http " + r.status);
    const ob: any = await r.json();
    const rb = new Map<number, number>(), ra = new Map<number, number>();
    setSide(rb, ob.bids); setSide(ra, ob.asks);
    const now = Date.now();
    const same = lb.seeded && topMills(rb, true) === topMills(lb.bids, true) && topMills(ra, false) === topMills(lb.asks, false);
    if (same) { lb.vAt = now; lb.vBad = 0; if (lb.bad) { lb.bad = false; lb.badSince = 0; lb.quirk = now + 5000; } return; }
    // v23.1: пока летел REST-запрос, по WebSocket пришли свежие события — сравнение устарело, пересборку не делаем
    if (lb.seeded && !lb.bad && lb.lastEv !== ev0) return;
    const wsSilent = lb.lastEv === ev0 && !wsRecent;
    if (lb.seeded && !lb.bad && !wsSilent && lb.vBad < 1) { lb.vBad++; return; } // WS шёл параллельно — нужно второе подтверждение
    const f = (v: number | null): string => (v === null ? "—" : String(v / 10));
    if (lb.seeded) console.log(`[v23] стакан …${tok.slice(-6)} разошёлся с биржей: у нас ${f(topMills(lb.bids, true))}/${f(topMills(lb.asks, false))}, на бирже ${f(topMills(rb, true))}/${f(topMills(ra, false))} — взял заново`);
    const was = lb.seeded;
    lb.bids = rb; lb.asks = ra;
    lb.seeded = true; lb.lastEv = lb.vAt = now; lb.vBad = 0; lb.bad = false; lb.badSince = 0;
    if (was) resyncN++;
    emitSnap(tok); kick();
  } catch { /* повторим на следующей сверке */ }
}
function touchToken(tok: string): void {
  if (MOCK) return;
  const lb = getBook(tok), now = Date.now();
  const gap = lb.bad || !lb.seeded ? 400 : 1000;
  if (now - (verifyAt.get(tok) ?? 0) < gap || vflight.has(tok)) return;
  verifyAt.set(tok, now);
  void verifyBook(tok);
}

// ───────────────────────── лента сделок ─────────────────────────
const trades = new Map<string, number[][]>(); // токен → [ts, buy, mills, size]
function pushTrade(tok: string, ts: number, buy: number, mm: number, sz: number): void {
  let a = trades.get(tok);
  if (!a) { a = []; trades.set(tok, a); }
  a.push([ts, buy, mm, sz]);
  if (a.length > TRADE_CAP) a.splice(0, a.length - TRADE_CAP);
  for (const c of clients) if (c.cur && c.toks.has(tok)) c.trades.push([tok === c.cur.up ? 0 : 1, buy, mm, sz, ts]);
}

// ───────────────────────── WebSocket Polymarket ─────────────────────────
let ws: WebSocket | null = null, wsPing: NodeJS.Timeout | null = null, wsTimer: NodeJS.Timeout | null = null, wsLastEvent = 0;
let subbed = new Set<string>();
let subGroup: { at: number; toks: string[] } | null = null;

function handleWsMessage(raw: string): void {
  if (raw === "PONG") return;
  const t = Date.now();
  if (lastRaw && t - lastRaw > 400 && t - wsSince > 3000) pmGap = { at: t, ms: t - lastRaw };
  lastRaw = t;
  let j: any;
  try { j = JSON.parse(raw); } catch { return; }
  for (const ev of Array.isArray(j) ? j : [j]) {
    const et = ev?.event_type;
    if (et === "book" && ev.asset_id) { applyBook(ev); wsLastEvent = t; }
    else if (et === "price_change") {
      const list: any[] = Array.isArray(ev.price_changes) ? ev.price_changes : [];
      const said = new Map<string, { bb: number; ba: number }>();
      for (const c of list) {
        if (!c?.asset_id) continue;
        applyChange(c);
        if (c.best_bid !== undefined && c.best_ask !== undefined) said.set(String(c.asset_id), { bb: Number(c.best_bid), ba: Number(c.best_ask) });
      }
      for (const [id, s] of said) validateTop(id, s.bb, s.ba);
      wsLastEvent = t;
    } else if (et === "last_trade_price" && ev.asset_id) {
      const px = Number(ev.price), sz = Number(ev.size);
      if (!(px > 0) || !(sz > 0)) continue;
      let ts = Number(ev.timestamp);
      if (!(ts > 1e11)) ts = t;
      wsLastEvent = t;
      pushTrade(String(ev.asset_id), ts, String(ev.side).toUpperCase() === "SELL" ? 0 : 1, mills(px), sz);
    }
  }
  kick();
}

function wantTokens(): Set<string> {
  const now = Date.now(), s = new Set<string>();
  for (const m of mktAll.values()) if (m.closeMs > now - GRACE_MS - 30_000) { s.add(m.up); s.add(m.dn); }
  for (const c of clients) for (const t of c.toks) s.add(t);
  return s;
}
function connectWs(): void {
  if (MOCK) return;
  const now = Date.now(), toks = [...wantTokens()];
  if (!toks.length) return;
  if (ws && wsOpen && ws.readyState === WebSocket.OPEN) {
    const fresh = toks.filter((t) => !subbed.has(t));
    if (fresh.length) { // новые токены дописываем в подписку — соединение не рвём, стаканы не стираем
      try { ws.send(JSON.stringify({ assets_ids: fresh, operation: "subscribe" })); for (const t of fresh) subbed.add(t); subGroup = subGroup ?? { at: now, toks: [] }; subGroup.toks.push(...fresh); } catch { /* */ }
    }
    if (subGroup) {
      const g = subGroup;
      if (g.toks.some((t) => (books.get(t)?.wsAt ?? 0) >= g.at)) subGroup = null;
      else if (now - g.at > 4000) { subGroup = null; console.log("[v23] дозаказ токенов не сработал — переподключаюсь целиком"); try { ws.terminate(); } catch { /* */ } return; }
    }
    const stale = [...subbed].filter((t) => !toks.includes(t));
    if (stale.length > 30) { try { ws.send(JSON.stringify({ assets_ids: stale, operation: "unsubscribe" })); for (const t of stale) { subbed.delete(t); books.delete(t); } } catch { /* */ } }
    return;
  }
  if (ws && ws.readyState === WebSocket.CONNECTING) return;
  subbed = new Set(toks); wsSince = now; subGroup = null;
  for (const b of books.values()) { b.bad = true; b.wsAt = 0; } // до нового снимка от биржи стаканам не верим (но и не стираем)
  if (ws) { const old = ws; try { old.removeAllListeners(); old.on("error", () => undefined); old.terminate(); } catch { /* */ } }
  if (wsPing) clearInterval(wsPing);
  wsOpen = false;
  const sock = new WebSocket(WS_URL, { perMessageDeflate: false, handshakeTimeout: 5000 });
  ws = sock;
  sock.on("open", () => {
    wsOpen = true;
    sock.send(JSON.stringify({ type: "market", assets_ids: toks }));
    wsPing = setInterval(() => { try { sock.send("PING"); } catch { /* */ } }, 10_000);
    console.log(`[v23] Polymarket подключён (${toks.length} токенов)`);
  });
  sock.on("message", (d) => handleWsMessage(d.toString()));
  const retry = (): void => {
    wsOpen = false;
    if (wsPing) clearInterval(wsPing);
    if (ws !== sock) return;
    for (const b of books.values()) b.bad = true;
    subbed.clear();
    if (wsTimer) clearTimeout(wsTimer);
    wsTimer = setTimeout(connectWs, 1000);
  };
  sock.on("close", retry);
  sock.on("error", () => { try { sock.close(); } catch { /* */ } });
}

// ───────────────────────── Chainlink (цена, по которой Polymarket считает итог) ─────────────────────────
const BOLT_URL = "wss://ws-live-v2.polymarket.com/ws";
const RTDS_URL = "wss://ws-live-data.polymarket.com";
let PM_KEY = process.env.PM_API_KEY ?? process.env.POLY_API_KEY ?? process.env.POLYMARKET_API_KEY ?? process.env.CLOB_API_KEY ?? "";
let PM_SECRET = process.env.PM_API_SECRET ?? process.env.POLY_API_SECRET ?? process.env.POLYMARKET_API_SECRET ?? process.env.CLOB_API_SECRET ?? process.env.CLOB_SECRET ?? "";
let PM_PASS = process.env.PM_API_PASSPHRASE ?? process.env.POLY_API_PASSPHRASE ?? process.env.POLYMARKET_API_PASSPHRASE ?? process.env.CLOB_API_PASSPHRASE ?? process.env.CLOB_PASS_PHRASE ?? "";
const CLS = COINS.map((c) => ({ short: c.short, bolt: c.short.toLowerCase() + "usd", rtds: c.short.toLowerCase() + "/usd" }));
const BOLT_MAP = new Map(CLS.map((c) => [c.bolt, c.short] as [string, string]));
const RTDS_MAP = new Map(CLS.map((c) => [c.rtds, c.short] as [string, string]));
interface ClSt { ticks: Array<[number, number]>; px: number | null; at: number }
const clSt = new Map<string, ClSt>();
const clS = (s: string): ClSt => { let x = clSt.get(s); if (!x) { x = { ticks: [], px: null, at: 0 }; clSt.set(s, x); } return x; };
let clMode = "", clOpen = false, clTickAt = 0, clForceRtds = false, clSock: WebSocket | null = null, clPing: NodeJS.Timeout | null = null;
let cbAt = 0;
const pmBy = new Map<string, number>(), cbPx = new Map<string, number>(), cbOff = new Map<string, number>();

function clTick(short: string, px: number, tms: number): void {
  if (!(px > 0)) return;
  if (!(tms > 1e11)) tms = Date.now();
  const s = clS(short), last = s.ticks[s.ticks.length - 1];
  if (last && (tms < last[0] || (tms === last[0] && px === last[1]))) return;
  s.ticks.push([tms, px]);
  if (s.ticks.length > 24000) s.ticks.splice(0, 4000);
  s.px = px; s.at = Date.now(); clTickAt = s.at;
  for (const c of clients) if (c.coin === short) c.cq.push([tms, px]);
  kick();
}
function clTickPm(short: string, px: number, tms: number): void {
  pmBy.set(short, Date.now());
  const cb = cbPx.get(short);
  if (cb && px > 0 && Date.now() - cbAt < 3000) cbOff.set(short, px - cb);
  clTick(short, px, tms);
}
function feedPts(short: string, p: any, fn: (s: string, v: number, t: number) => void): void {
  if (Array.isArray(p.data)) {
    for (const x of [...p.data].sort((a: any, b: any) => Number(a.timestamp) - Number(b.timestamp))) fn(short, Number(x.full_accuracy_value ?? x.value), Number(x.timestamp));
  } else fn(short, Number(p.full_accuracy_value ?? p.value ?? p.price), Number(p.timestamp));
}
function handleCl(raw: string, sock: WebSocket, bolt: boolean): void {
  if (!raw || raw === "PONG") return;
  let j: any;
  try { j = JSON.parse(raw); } catch { return; }
  for (const m of Array.isArray(j) ? j : [j]) {
    if (bolt) {
      if (m.op === "authed") { sock.send(JSON.stringify({ op: "subscribe", rid: "s1", subscriptions: CLS.map((c) => ({ channel: "price.crypto", filter: { symbol: c.bolt } })) })); continue; }
      if (m.op === "error") { if (m.code === "auth_invalid" || m.code === "auth_required") { clForceRtds = true; try { sock.close(); } catch { /* */ } } continue; }
      if (m.op) continue;
      const p = m.payload;
      if (!p || Array.isArray(p)) continue;
      const short = BOLT_MAP.get(String(p.symbol ?? "").toLowerCase());
      if (short && m.channel === "price.crypto") feedPts(short, p, clTickPm);
    } else {
      const p = m.payload;
      if (!p) continue;
      const short = RTDS_MAP.get(String(p.symbol ?? "").toLowerCase());
      if (short && m.topic === "crypto_prices_chainlink") feedPts(short, p, clTickPm);
    }
  }
}
function connectCl(): void {
  if (MOCK) return;
  const haveKeys = !!(PM_KEY && PM_SECRET && PM_PASS), bolt = haveKeys && !clForceRtds;
  clMode = bolt ? "Chainlink (PolyBolt)" : "Chainlink (RTDS)";
  const sock = new WebSocket(bolt ? BOLT_URL : RTDS_URL, { perMessageDeflate: false });
  clSock = sock;
  sock.on("open", () => {
    clOpen = true;
    if (bolt) sock.send(JSON.stringify({ op: "auth", rid: "a1", auth: { apiKey: PM_KEY, secret: PM_SECRET, passphrase: PM_PASS } }));
    else {
      sock.send(JSON.stringify({ action: "subscribe", subscriptions: CLS.map((c) => ({ topic: "crypto_prices_chainlink", type: "*", filters: JSON.stringify({ symbol: c.rtds }) })) }));
      clPing = setInterval(() => { try { sock.send("PING"); } catch { /* */ } }, 5000);
    }
    console.log(`[v23] ${clMode}: подключено`);
  });
  sock.on("message", (d) => { try { handleCl(d.toString(), sock, bolt); } catch { /* */ } });
  const retry = (): void => {
    clOpen = false;
    if (clPing) clearInterval(clPing);
    if (clSock !== sock) return;
    if (!bolt && haveKeys) clForceRtds = false;
    setTimeout(connectCl, 2500);
  };
  sock.on("close", retry);
  sock.on("error", () => { try { sock.close(); } catch { /* */ } });
}
/** Запасной источник: если Polymarket не отдаёт Chainlink — Coinbase USD, он очень близок к Chainlink. */
function connectCb(): void {
  if (MOCK) return;
  const map = new Map(COINS.map((c) => [c.short + "-USD", c.short] as [string, string]));
  const sock = new WebSocket("wss://ws-feed.exchange.coinbase.com", { perMessageDeflate: false });
  sock.on("open", () => sock.send(JSON.stringify({ type: "subscribe", product_ids: [...map.keys()], channels: ["ticker"] })));
  sock.on("message", (d) => {
    try {
      const j = JSON.parse(d.toString());
      if (j.type !== "ticker") return;
      const short = map.get(String(j.product_id));
      if (!short) return;
      cbAt = Date.now(); cbPx.set(short, Number(j.price));
      if (Date.now() - (pmBy.get(short) ?? 0) < 5000) return; // Polymarket жив — он главнее
      clTick(short, Number(j.price) + (cbOff.get(short) ?? 0), Date.parse(j.time));
    } catch { /* */ }
  });
  const iv = setInterval(() => { if (Date.now() - cbAt > 30_000) { try { sock.close(); } catch { /* */ } } }, 10_000);
  sock.on("close", () => { clearInterval(iv); setTimeout(connectCb, 3000); });
  sock.on("error", () => { try { sock.close(); } catch { /* */ } });
}
setInterval(() => { if (!MOCK && clOpen && clTickAt && Date.now() - clTickAt > 20_000) { try { clSock?.close(); } catch { /* */ } } }, 5000);
function clStatus(coin: string): [string, number] {
  const s = clS(coin), viaCb = !MOCK && Date.now() - (pmBy.get(coin) ?? 0) > 5000 && Date.now() - cbAt < 10_000;
  return [MOCK ? "тест" : viaCb ? "Coinbase USD (замена Chainlink)" : clMode || "—", s.at ? Date.now() - s.at : -1];
}

// ───────────────────────── торговля ─────────────────────────
const bestCents = (tok: string): { bb: number | null; ba: number | null } => {
  const lb = books.get(tok);
  if (!lb) return { bb: null, ba: null };
  const b = topMills(lb.bids, true), a = topMills(lb.asks, false);
  return { bb: b === null ? null : Math.min(99, Math.max(1, Math.floor(b / 10))), ba: a === null ? null : Math.min(99, Math.max(1, Math.ceil(a / 10))) };
};
const trade = createTrade({
  MOCK, CLOB, WS_BASE: WS_URL.replace(/\/ws\/market$/, ""),
  mkOf: (key, slug) => (slug ? mktAll.get(slug) : pick(key, "", Date.now()).mk) ?? undefined,
  bySlug: (slug) => mktAll.get(slug),
  allMkts: () => mktAll.values(),
  snap: (tok) => {
    const lb = books.get(tok);
    if (!lb || !lb.seeded || lb.bad) return undefined;
    const b = topMills(lb.bids, true), a = topMills(lb.asks, false);
    return { bid: b === null ? null : b / 1000, ask: a === null ? null : a / 1000, ageMs: Date.now() - Math.max(lb.lastEv, lb.vAt) };
  },
  bestC: bestCents,
  bids: (tok) => books.get(tok)?.bids,
  isBad: (tok) => !!books.get(tok)?.bad,
  ensure: async (tok) => {
    const lb = books.get(tok);
    if (MOCK && lb?.seeded) return;
    if (!lb || !lb.seeded || lb.bad) {
      await verifyBook(tok);
      const l2 = books.get(tok);
      if (!l2 || !l2.seeded) throw new Error("нет стакана по этому токену — подожди секунду");
      if (l2.bad) throw new Error("стакан недостоверен: данные потока расходятся с биржей. Ордер НЕ отправлен, повтори через секунду");
    }
  },
  onCreds: (cr) => { if (!(PM_KEY && PM_SECRET && PM_PASS)) { PM_KEY = cr.key; PM_SECRET = cr.secret; PM_PASS = cr.passphrase; clForceRtds = false; console.log("[v23] Chainlink: беру API-ключи от торгового доступа"); try { clSock?.close(); } catch { /* */ } } },
});

// ───────────────────────── отправка в браузер ─────────────────────────
let loopLag = 0, loopMax = 0, loopAt = Date.now();
setInterval(() => { const n = Date.now(); loopMax = Math.max(loopMax, n - loopAt - 50); loopAt = n; }, 50);
setInterval(() => { loopLag = loopMax; loopMax = 0; }, 1000);

function send(c: Client, o: any): void { try { c.ws.send(JSON.stringify(o)); } catch { /* */ } }

function switchMarket(c: Client, mk: Mkt, nav: any, now: number): void {
  c.cur = mk; c.coin = mk.coin; c.toks = new Set([mk.up, mk.dn]); c.q.clear(); c.snap = new Set([mk.up, mk.dn]); c.trades = []; c.cq = [];
  const th: number[][] = [];
  [mk.up, mk.dn].forEach((tok, i) => { for (const t of trades.get(tok) ?? []) if (t[0] >= mk.openMs - 5000) th.push([i, t[1], t[2], t[3], t[0]]); });
  th.sort((a, b) => a[4] - b[4]);
  c.navSig = JSON.stringify(nav);
  send(c, { t: "m", slug: mk.slug, open: mk.openMs, close: mk.closeMs, title: mk.title, coin: mk.coin, w: mk.w, nav, th: th.slice(-600) });
  { const ticks = clS(mk.coin).ticks, from = now - 50 * 60_000; let i = ticks.length; while (i > 0 && ticks[i - 1][0] >= from) i--; send(c, { t: "cl", coin: mk.coin, h: ticks.slice(i) }); }
  wsKick(mk);
}
function wsKick(mk: Mkt): void { touchToken(mk.up); touchToken(mk.dn); }

function flushClient(c: Client, now: number): void {
  if (c.ws.readyState !== WebSocket.OPEN) return;
  const pk = pick(c.key, c.pin, now);
  if (!pk.mk) { if (now - c.lastSend > 1000) { c.lastSend = now; send(c, { t: "err", msg: "рынок не найден (ещё грузится или такого окна сейчас нет)" }); } return; }
  if (!c.cur || c.cur.slug !== pk.mk.slug) switchMarket(c, pk.mk, pk.nav, now);
  else { const sig = JSON.stringify(pk.nav); if (sig !== c.navSig) { c.navSig = sig; send(c, { t: "nav", nav: pk.nav }); } }
  const cur = c.cur!;
  // Конфляция: канал реально встал. Порог зависит от измеренного RTT клиента (ack не может прийти быстрее RTT),
  // иначе при пинге 300 мс сервер считал бы канал «вставшим» постоянно.
  const rtt = Math.max(c.rtt, 50);
  const limit = Math.max(1500, rtt * 4);
  const lag = c.inflight.length ? now - c.inflight[0][1] : 0;
  if (lag > limit || c.inflight.length > 400 || c.ws.bufferedAmount > 512 * 1024) {
    if (!c.conf) { c.conf = true; c.confN++; }
    c.q.clear(); c.snap.add(cur.up); c.snap.add(cur.dn);
    if (c.trades.length > 600) c.trades.splice(0, c.trades.length - 600);
    if (c.cq.length > 600) c.cq.splice(0, c.cq.length - 600);
    return;
  }
  if (c.conf) {
    // выходим, как только очередь в пути рассосалась (не ждём полностью пустого списка)
    if (lag > rtt * 2 + 300 || c.ws.bufferedAmount > 64 * 1024) return;
    c.conf = false;
  }
  const out: any = { n: ++c.seq, ts: now };
  let any = false;
  if (c.snap.size) {
    out.s = [];
    for (const tok of c.snap) { const lb = books.get(tok); out.s.push([tok === cur.up ? 0 : 1, lb ? lvls(lb.bids) : [], lb ? lvls(lb.asks) : []]); }
    c.snap.clear(); any = true;
  }
  if (c.q.size) {
    const d: number[][] = [];
    for (const [tok, m] of c.q) { const i = tok === cur.up ? 0 : 1; for (const [k, sz] of m) d.push([i, k >= 1000 ? 1 : 0, k % 1000, sz]); }
    c.q.clear();
    if (d.length) { out.d = d; any = true; }
  }
  if (c.trades.length) { out.tr = c.trades; c.trades = []; any = true; }
  if (c.cq.length) { out.c = c.cq; c.cq = []; any = true; }
  if (!any && now - c.lastSend < 50) return; // пульс не чаще раза в 50 мс
  const lu = books.get(cur.up), ld = books.get(cur.dn);
  out.h = [Math.min(99999, now - Math.max(lu?.lastEv ?? 0, ld?.lastEv ?? 0)), lu?.bad ? 1 : 0, ld?.bad ? 1 : 0, loopLag, now - pmGap.at < 3000 ? pmGap.ms : 0, c.confN, resyncN];
  if (now - c.lastCs > 1000) { c.lastCs = now; out.cs = clStatus(cur.coin); }
  c.lastSend = now;
  c.inflight.push([out.n, now]);
  send(c, out);
}
function flushAll(): void { const now = Date.now(); for (const c of clients) { try { flushClient(c, now); } catch (e) { console.log("[v23] ошибка отправки:", (e as Error).message); } } }
setInterval(flushAll, 5);
setInterval(() => { // состояние торговли: позиции, лимитки, отложки, тейк/стоп, баланс, события — только когда изменилось (и раз в секунду для пульса)
  const now = Date.now();
  for (const c of clients) {
    if (!c.cur || c.ws.readyState !== WebSocket.OPEN) continue;
    const j = trade.liveFor(c.cur, c.evSince < 0 ? 1e12 : c.evSince);
    if (c.evSince < 0) c.evSince = j.evMax;
    const sig = JSON.stringify([j.armed, j.pos, j.orders, j.pend, j.tpsl, j.bal, j.evMax, j.ordMs, j.eq, j.on, j.err, j.real, j.rl]);
    if (sig === c.liveSig && now - c.liveAt < 1000) continue;
    c.liveSig = sig; c.liveAt = now; c.evSince = j.evMax;
    send(c, { t: "live", ...j });
  }
}, 50);
setInterval(() => { for (const c of clients) if (c.cur) wsKick(c.cur); }, 250);

function addClient(sock: WebSocket): void {
  const c: Client = { ws: sock, key: "BTC|5", pin: "", cur: null, navSig: "", toks: new Set(), q: new Map(), snap: new Set(), trades: [], cq: [], seq: 0, inflight: [], conf: false, confN: 0, lastSend: 0, lastCs: 0, alive: true, coin: "", evSince: -1, liveSig: "", liveAt: 0, rtt: 0 };
  clients.add(c);
  sock.on("pong", () => { c.alive = true; });
  sock.on("message", (d) => {
    let m: any;
    try { m = JSON.parse(d.toString()); } catch { return; }
    if (m.t === "a") {
      const n = Number(m.n), tn = Date.now();
      while (c.inflight.length && c.inflight[0][0] <= n) {
        const e = c.inflight.shift()!;
        if (e[0] === n) c.rtt = c.rtt ? c.rtt * 0.9 + (tn - e[1]) * 0.1 : tn - e[1]; // измеряем реальный RTT по ack
      }
    }
    else if (m.t === "ping") { trade.touch(); send(c, { t: "pong", p: m.p, ts: Date.now() }); }
    else if (m.t === "hist") send(c, { t: "hist", h: trade.histOut() });
    else if (m.t === "arm" || m.t === "order" || m.t === "cancel" || m.t === "tpsl" || m.t === "pend") {
      const id = m.id;
      void trade.handle(m.t, m).then((r) => { send(c, { t: "res", id, ...r }); }).catch((e: Error) => { send(c, { t: "res", id, ok: false, err: e.message }); });
    }
    else if (m.t === "sub") {
      const key = String(m.key ?? ""), [co, w] = key.split("|");
      if (COINS.some((x) => x.short === co) && (w === "5" || w === "15")) { c.key = key; c.pin = String(m.pin ?? ""); c.cur = null; }
    }
  });
  const gone = (): void => { clients.delete(c); };
  sock.on("close", gone); sock.on("error", gone);
}
setInterval(() => { for (const c of clients) { if (!c.alive) { try { c.ws.terminate(); } catch { /* */ } clients.delete(c); continue; } c.alive = false; try { c.ws.ping(); } catch { /* */ } } }, 10_000);

// ───────────────────────── тестовые данные ─────────────────────────
function mockStart(): void {
  interface St { bb: number; sz: number[]; heat: number }
  const st = new Map<string, St>();
  const BASE: Record<string, number> = { BTC: 98000, ETH: 3400, SOL: 190, XRP: 2.4, DOGE: 0.2 };
  const px = new Map<string, number>();
  const setLvl = (mk: Mkt, s: St, c: number, size: number): void => {
    s.sz[c] = size < 1 ? 0 : size;
    const bid = c <= s.bb;
    const z = (tok: string, price: number, side: string): void => { applyChange({ asset_id: tok, price, size: 0, side }); };
    z(mk.up, c / 100, bid ? "SELL" : "BUY"); z(mk.dn, (100 - c) / 100, bid ? "BUY" : "SELL"); // убрать «призрак» с другой стороны
    if (size < 1) { z(mk.up, c / 100, bid ? "BUY" : "SELL"); z(mk.dn, (100 - c) / 100, bid ? "SELL" : "BUY"); return; }
    applyChange({ asset_id: mk.up, price: c / 100, size, side: bid ? "BUY" : "SELL" });
    applyChange({ asset_id: mk.dn, price: (100 - c) / 100, size, side: bid ? "SELL" : "BUY" });
  };
  setInterval(() => {
    const now = Date.now();
    for (const mk of mktAll.values()) {
      if (mk.closeMs < now - 60_000) continue;
      let s = st.get(mk.slug);
      if (!s) {
        s = { bb: 35 + Math.floor(Math.random() * 30), sz: [], heat: 0.5 };
        st.set(mk.slug, s);
        const bu: any[] = [], au: any[] = [], bd: any[] = [], ad: any[] = [];
        for (let c = 1; c <= 99; c++) {
          const size = Math.round(30 + Math.random() * 250 * (c % 10 === 0 ? 2.5 : 1) * (Math.random() < 0.05 ? 4 : 1));
          s.sz[c] = size;
          if (c <= s.bb) { bu.push({ price: String(c / 100), size }); ad.push({ price: String((100 - c) / 100), size }); } else { au.push({ price: String(c / 100), size }); bd.push({ price: String((100 - c) / 100), size }); }
        }
        applyBook({ asset_id: mk.up, bids: bu, asks: au }); applyBook({ asset_id: mk.dn, bids: bd, asks: ad });
      }
      s.heat = Math.min(1, Math.max(0.1, s.heat + (Math.random() - 0.5) * 0.1));
      for (let i = 0; i < 3; i++) { const c = 2 + Math.floor(Math.random() * 97); setLvl(mk, s, c, Math.max(5, Math.round(s.sz[c] + (Math.random() - 0.5) * 80))); }
      const bb0 = s.bb;
      const nT = Math.random() < s.heat ? 1 + (Math.random() < 0.3 ? Math.floor(Math.random() * 4) : 0) : 0;
      for (let i = 0; i < nT; i++) {
        const buy = Math.random() < 0.5;
        let rem = Math.round(3 + Math.pow(Math.random(), 3) * (Math.random() < 0.08 ? 1500 : 300)), c = buy ? s.bb + 1 : s.bb, emptied = -1;
        while (rem > 0 && c >= 2 && c <= 98) {
          const take = Math.min(rem, s.sz[c]);
          if (take >= 1) {
            const sz = Math.round(take);
            if (Math.random() < 0.5) { pushTrade(mk.up, now, buy ? 1 : 0, c * 10, sz); } else { pushTrade(mk.dn, now, buy ? 0 : 1, (100 - c) * 10, sz); }
          }
          rem -= take;
          if (s.sz[c] - take < 1) { emptied = c; s.sz[c] = 0; if (buy) s.bb = c; c += buy ? 1 : -1; if (!buy) s.bb = c; } else { setLvl(mk, s, c, s.sz[c] - take); break; }
        }
        if (emptied >= 0) { s.bb = Math.min(96, Math.max(3, buy ? emptied : emptied - 1)); for (const cc of [s.bb, s.bb + 1]) setLvl(mk, s, cc, Math.round(30 + Math.random() * 200)); }
      }
      if (s.bb !== bb0) for (let cc = 1; cc <= 99; cc++) setLvl(mk, s, cc, s.sz[cc] >= 1 ? s.sz[cc] : (Math.abs(cc - s.bb) <= 1 ? 20 : 0)); // цена сдвинулась — перекладываем все уровни на правильную сторону
    }
    kick();
  }, 60);
  setInterval(() => {
    const now = Date.now();
    for (const c of COINS) {
      const base = BASE[c.short] ?? 100, p = (px.get(c.short) ?? base) * (1 + (Math.random() - 0.5) * 0.0004);
      px.set(c.short, p);
      const s = clS(c.short);
      if (!s.ticks.length) for (let i = 1800; i > 0; i--) s.ticks.push([now - i * 1000, base * (1 + Math.sin(i / 90) * 0.002)]);
      clTick(c.short, p, now);
    }
  }, 120);
}

// ───────────────────────── HTTP ─────────────────────────
const PAGE = fs.readFileSync(new URL("./viewer.html", import.meta.url), "utf8");
const srv = http.createServer((req, res) => {
  const url = new URL(req.url ?? "/", "http://x");
  if (url.pathname === "/health") { res.writeHead(200); res.end("ok"); return; }
  if (TOKEN && url.searchParams.get("t") !== TOKEN) { res.writeHead(403, { "content-type": "text/plain; charset=utf-8" }); res.end("Нужна ссылка с ?t=<токен>"); return; }
  res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" });
  res.end(PAGE.replace("/*MOCK*/false", MOCK ? "true" : "false"));
});
const wss = new WebSocketServer({ noServer: true, perMessageDeflate: false });
srv.on("upgrade", (req, socket, head) => {
  const url = new URL(req.url ?? "/", "http://x");
  if (url.pathname !== "/ws" || (TOKEN && url.searchParams.get("t") !== TOKEN)) { socket.destroy(); return; }
  (socket as Socket).setNoDelay(true); // без задержки Нейгла: каждое сообщение уходит сразу
  wss.handleUpgrade(req, socket, head, (w) => addClient(w));
});
process.on("uncaughtException", (e) => console.log("[v23] ошибка:", e.message));
process.on("unhandledRejection", (e) => console.log("[v23] ошибка:", (e as Error)?.message ?? e));
srv.listen(PORT, "0.0.0.0", () => console.log(`[v23.1] Polymarket Live на порту ${PORT}${MOCK ? " (ТЕСТОВЫЕ ДАННЫЕ)" : ""}${TOKEN ? ", нужен ?t=<DOM_TOKEN>" : ""}`));

await refreshMarkets();
if (MOCK) mockStart();
connectWs(); connectCl(); connectCb(); void trade.init();
console.log(`[v23] окон в списке: ${mktAll.size}`);
setInterval(() => { void refreshMarkets().then(() => connectWs()); }, 10_000);
setInterval(connectWs, 500);
setInterval(() => {
  if (!MOCK && ws && wsOpen && Date.now() - Math.max(wsLastEvent, wsSince) > 4000) { console.log("[v23] поток стакана замолчал — переподключаюсь"); try { ws.terminate(); } catch { /* */ } }
  const live = new Set<string>();
  for (const m of mktAll.values()) { live.add(m.up); live.add(m.dn); }
  for (const k of [...books.keys()]) if (!live.has(k) && ![...clients].some((c) => c.toks.has(k))) books.delete(k);
  for (const k of [...trades.keys()]) if (!live.has(k)) trades.delete(k);
}, 1000);
