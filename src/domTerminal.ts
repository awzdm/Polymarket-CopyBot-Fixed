/**
 * «Терминал Polymarket» v4 (+ бумажная торговля): живой стакан + лента + пузыри сделок, как в TigerTrade / cScalp, но по рынкам Polymarket.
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
import WebSocket from "ws";
import { discoverCryptoUpDownMarkets, type CryptoUpDownMarket, type TimeframeSpec } from "./cryptoMarketDiscovery.js";

const PORT = Number(process.env.PORT ?? 3000);
const TOKEN = process.env.DOM_TOKEN ?? "";
const MOCK = process.env.DOM_MOCK === "1";
const CLOB_HOST = "https://clob.polymarket.com";
const WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market";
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
const STREAM_MS = 100; // как часто шлём данные в браузер
const TRADE_CAP = 5000; // сколько сделок помним по токену

// ───────────────────────── рынки ─────────────────────────
interface Mkt { key: string; short: string; w: number; m: CryptoUpDownMarket; openMs: number }
let markets = new Map<string, Mkt>();

function keyOf(short: string, w: number): string { return `${short}|${w}`; }

async function refreshMarkets(): Promise<void> {
  if (MOCK) {
    const now = Date.now();
    const next = new Map<string, Mkt>();
    for (const c of COINS) for (const w of [5, 15]) {
      const step = w * 60 * 1000;
      const openMs = Math.floor(now / step) * step;
      const m: CryptoUpDownMarket = { coin: c.name, eventSlug: `mock-${c.short}-${w}-${openMs}`, title: `${c.name} Up or Down (тест) ${new Date(openMs).toISOString().slice(11, 16)} UTC`, windowMinutes: w, closeTimeMs: openMs + step, upTokenId: `mock-${c.short}-${w}-${openMs}-up`, downTokenId: `mock-${c.short}-${w}-${openMs}-down` };
      next.set(keyOf(c.short, w), { key: keyOf(c.short, w), short: c.short, w, m, openMs });
    }
    markets = next;
    return;
  }
  try {
    const all = await discoverCryptoUpDownMarkets(TFS);
    const now = Date.now();
    const next = new Map<string, Mkt>();
    for (const m of all) {
      const c = COINS.find((x) => x.name === m.coin);
      if (!c || (m.windowMinutes !== 5 && m.windowMinutes !== 15)) continue;
      if (m.closeTimeMs < now - 20_000) continue;
      const k = keyOf(c.short, m.windowMinutes);
      const cur = next.get(k);
      if (!cur || m.closeTimeMs < cur.m.closeTimeMs) next.set(k, { key: k, short: c.short, w: m.windowMinutes, m, openMs: m.closeTimeMs - m.windowMinutes * 60_000 });
    }
    if (next.size > 0) markets = next;
  } catch (e) {
    console.log("[dom] не удалось обновить рынки:", (e as Error).message);
  }
}

// ───────────────────────── живой стакан ─────────────────────────
// Цены храним в «милли» (0.523 → 523), чтобы не ловить ошибки float. Для браузера схлопываем в центы.
type Lvl = [number, number];
interface LiveBook { bids: Map<number, number>; asks: Map<number, number>; seeded: boolean; snap: boolean; ev: number; seedAt: number }
const books = new Map<string, LiveBook>();
const seeding = new Set<string>();

function getBook(tok: string): LiveBook {
  let b = books.get(tok);
  if (!b) { b = { bids: new Map(), asks: new Map(), seeded: false, snap: false, ev: 0, seedAt: 0 }; books.set(tok, b); }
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
  if (b.length && a.length && b[0][0] >= a[0][0]) { lb.snap = false; lb.seedAt = 0; } // стакан «перекрещен» = пропустили дельту, пересобираем
  return { b, a };
}

// ───────────────────────── лента сделок + стакан (WebSocket Polymarket) ─────────────────────────
interface Trade { seq: number; t: number; px: number; sz: number; side: "BUY" | "SELL"; tokenId: string }
const trades = new Map<string, Trade[]>();
let seqCounter = 0;
let ws: WebSocket | null = null;
let wsTokens = "";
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

function handleWsMessage(raw: string): void {
  if (raw === "PONG") return;
  let j: any;
  try { j = JSON.parse(raw); } catch { return; }
  const arr = Array.isArray(j) ? j : [j];
  for (const ev of arr) {
    const et = ev?.event_type;
    if (et === "book" && ev.asset_id) {
      const lb = getBook(String(ev.asset_id));
      setSide(lb.bids, ev.bids);
      setSide(lb.asks, ev.asks);
      lb.seeded = true; lb.snap = true; lb.seedAt = Date.now(); lb.ev++;
      wsLastEvent = Date.now();
    } else if (et === "price_change") {
      // новый формат: price_changes[{asset_id,price,size,side}], старый: asset_id + changes[{price,size,side}]
      const list: any[] = Array.isArray(ev.price_changes) ? ev.price_changes : Array.isArray(ev.changes) ? ev.changes.map((c: any) => ({ ...c, asset_id: ev.asset_id })) : [];
      for (const c of list) {
        if (!c?.asset_id) continue;
        const px = Number(c.price), sz = Number(c.size);
        if (!(px > 0 && px < 1) || !Number.isFinite(sz)) continue;
        const lb = getBook(String(c.asset_id));
        const side = String(c.side).toUpperCase() === "BUY" ? lb.bids : lb.asks;
        if (sz > 0) side.set(mills(px), sz); else side.delete(mills(px));
        lb.ev++;
      }
      wsLastEvent = Date.now();
    } else if (et === "last_trade_price") {
      const px = Number(ev.price), sz = Number(ev.size);
      if (!(px > 0) || !(sz > 0) || !ev.asset_id) continue;
      let t = Number(ev.timestamp);
      if (!(t > 1e11)) t = Date.now(); // секунды/пусто → сейчас
      wsLastEvent = Date.now();
      pushTrade({ t, px, sz, side: String(ev.side).toUpperCase() === "SELL" ? "SELL" : "BUY", tokenId: String(ev.asset_id) });
    }
  }
}

function connectWs(): void {
  if (MOCK) return;
  const toks: string[] = [];
  for (const mk of markets.values()) toks.push(mk.m.upTokenId, mk.m.downTokenId);
  toks.sort();
  const sig = toks.join(",");
  if (toks.length === 0 || sig === wsTokens) return;
  wsTokens = sig;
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
    wsTokens = ""; // заставит connectWs переподключиться
    if (wsTimer) clearTimeout(wsTimer);
    wsTimer = setTimeout(connectWs, 2000);
  };
  sock.on("close", retry);
  sock.on("error", () => { try { sock.close(); } catch { /* */ } });
}

function prune(): void {
  const live = new Set<string>();
  for (const mk of markets.values()) { live.add(mk.m.upTokenId); live.add(mk.m.downTokenId); }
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
  for (const mk of markets.values()) {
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

// ───────────────────────── поток в браузер (SSE) ─────────────────────────
interface Stream { key: string; slug: string; lastSeq: number; sig: string; tick: number; lastErr: number; res: http.ServerResponse }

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

function streamTick(st: Stream): void {
  const mk = markets.get(st.key);
  if (!mk) {
    if (Date.now() - st.lastErr > 1000) {
      st.lastErr = Date.now();
      st.res.write("data: " + JSON.stringify({ err: "рынок не найден (ещё грузится или такого окна сейчас нет)" }) + "\n\n");
    }
    return;
  }
  const reset = st.slug !== mk.m.eventSlug;
  if (reset) { st.slug = mk.m.eventSlug; st.lastSeq = 0; st.sig = ""; st.tick = 0; }
  const up = mk.m.upTokenId, dn = mk.m.downTokenId;
  touchToken(up); touchToken(dn);
  kickBinance(mk);

  const bs = binSnap.get(mk.key);
  const msg: any = {
    now: Date.now(), slug: mk.m.eventSlug, open: mk.openMs, close: mk.m.closeTimeMs, title: mk.m.title, coin: mk.short, w: mk.w,
    feed: { ws: MOCK ? true : wsOpen, last: wsLastEvent ? Math.round((Date.now() - wsLastEvent) / 1000) : null },
    bin: bs ? { px: bs.px, open: bs.openMs === mk.openMs ? bs.open : null } : null,
  };
  if (reset) msg.reset = true;

  const bu = aggBook(up), bd = aggBook(dn);
  const sig = JSON.stringify([bu, bd]);
  if (sig !== st.sig) {
    st.sig = sig;
    msg.up = bu ?? { b: [], a: [] };
    msg.down = bd ?? { b: [], a: [] };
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

  if (reset || st.tick % 5 === 0) msg.prof = { up: profile(up, mk.openMs), down: profile(dn, mk.openMs) };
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
body{padding:8px 12px}
.top{display:flex;flex-wrap:wrap;gap:6px 8px;align-items:center;margin-bottom:6px}
.btn{background:var(--panel);border:1px solid var(--line);color:var(--tx);padding:4px 9px;border-radius:5px;cursor:pointer;font:inherit}
.btn.on{background:var(--acc);border-color:var(--acc);color:#fff}
.sp{flex:1}.mut{color:var(--mut)}.upl{color:var(--upc)}.dnl{color:var(--dnc)}.pos{color:var(--pos)}.neg{color:var(--neg)}
.head{display:flex;flex-wrap:wrap;gap:4px 18px;align-items:baseline;margin-bottom:6px;padding:6px 10px;background:var(--panel);border:1px solid var(--line);border-radius:6px}
.head b{font-size:14px}
.grid{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr) 320px;gap:8px;align-items:start}
@media (max-width:1150px){.grid{grid-template-columns:minmax(0,1fr) minmax(0,1fr)}.tape{grid-column:1 / -1}}
@media (max-width:760px){.grid{grid-template-columns:minmax(0,1fr)}}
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
  <span class="sp"></span><span class="mut" id="stat"></span>
  <button class="btn" id="theme">☾/☀</button>
</div>
<div class="head" id="head">Загрузка…</div>
<div class="grid">
  <div class="box"><h3><span class="upl">▲ UP</span><span class="mut" id="upsum"></span></h3><canvas id="cUp"></canvas><div class="foot"><div class="frow" id="chUp"></div><div class="frow" id="posUp"></div><div class="frow"><button class="btn sm" id="exitUp">Выйти (Д)</button><button class="btn sm" id="cancelUp">Снять лимитки (пробел)</button><span class="mut" id="hintUp"></span></div></div></div>
  <div class="box"><h3><span class="dnl">▼ DOWN</span><span class="mut" id="dnsum"></span></h3><canvas id="cDn"></canvas><div class="foot"><div class="frow" id="chDown"></div><div class="frow" id="posDown"></div><div class="frow"><button class="btn sm" id="exitDown">Выйти (Д)</button><button class="btn sm" id="cancelDown">Снять лимитки (пробел)</button><span class="mut" id="hintDown"></span></div></div></div>
  <div class="box tape"><h3><span class="tabs"><button class="btn sm on" id="tabT">Лента</button><button class="btn sm" id="tabJ">Мои сделки</button></span><span class="mut" id="tapesum"></span></h3><div class="tapebox" id="tape"></div></div>
</div>
<div class="toast" id="toast"></div>
<div class="note">Как в Tiger: красная зона — заявки на продажу, синяя — на покупку, светлые строки — лучшие цены, серая ячейка — последняя сделка. Оранжевая полоска — объём уровня; яркая оранжевая — плотность, фиолетовая — крупная плотность (пунктир через весь график + сколько она стоит). Слева летят пузыри сделок со скоростью ленты, размер = сколько съели; свежая сделка — квадрат, потом круг; пунктирная цепочка — путь цены. Панель слева сверху: проданный/купленный объём за окно и дельта. Колесо мыши — листать, C или двойной клик по графику — вернуть центр. <b>Бумажная торговля:</b> ЛКМ по бидам — лимитка на покупку, ПКМ по аскам — лимитка на продажу (в лонге выше входа это тейк-профит), ЛКМ по аскам — купить по рынку, ПКМ по бидам — продать по рынку, средняя кнопка или клик по метке заявки справа — снять заявку, Пробел — снять лимитки, Д — выйти из позы (для стакана под мышью, если мышь не на стакане — для обоих). Зелёная/красная полоса справа растягивается от цены входа до текущей цены. Объём сделки выбирается под стаканом.</div>
<script>
var COINS=["BTC","ETH","SOL","XRP","DOGE"];
var coin="BTC",win=5,auto=true,mode="tape",bscale=1,RH=16,pal="tiger",showProf=true,dmult=4;
var PRW=62,VOLW=118,PROWF=64,OW=58,DMULTS=[2.5,4,6,10];
var qs=new URLSearchParams(location.search),tk=qs.get("t")||"";
try{var sv=JSON.parse(localStorage.getItem("domSel")||"{}");if(sv.coin)coin=sv.coin;if(sv.win)win=sv.win;if(sv.light)document.documentElement.classList.add("light");if(sv.mode)mode=sv.mode;if(sv.bscale)bscale=sv.bscale;if(sv.pal)pal=sv.pal;if(sv.rowh)RH=sv.rowh;if(sv.prof===false)showProf=false;if(sv.dmult)dmult=sv.dmult}catch(e){}

var PC={};
function palette(){
  var light=document.documentElement.classList.contains("light"),tg=(pal==="tiger"),key=(light?"L":"D")+(tg?"T":"G");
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
function save(){try{localStorage.setItem("domSel",JSON.stringify({coin:coin,win:win,mode:mode,bscale:bscale,pal:pal,rowh:RH,prof:showProf,dmult:dmult,light:document.documentElement.classList.contains("light")}))}catch(e){}}
function btn(label,on,fn){var b=document.createElement("button");b.className="btn"+(on?" on":"");b.textContent=label;b.onclick=fn;return b}
function fmt(n,d){return Number(n).toFixed(d)}
function k(n){n=Number(n);return n>=1000?(n/1000).toFixed(1)+"K":n.toFixed(n<10?1:0)}
function hms(t){var d=new Date(t);return pad(d.getHours())+":"+pad(d.getMinutes())+":"+pad(d.getSeconds())}
function rrect(ctx,x,y,w,h,r){ctx.moveTo(x+r,y);ctx.arcTo(x+w,y,x+w,y+h,r);ctx.arcTo(x+w,y+h,x,y+h,r);ctx.arcTo(x,y+h,x,y,r);ctx.arcTo(x,y,x+w,y,r);ctx.closePath()}
function ageTxt(ms){var s=Math.max(0,Math.round(ms/1000));return s<60?s+"с":Math.floor(s/60)+":"+pad(s%60)}

function drawBtns(){
  var c=el("coins");c.innerHTML="";COINS.forEach(function(x){c.appendChild(btn(x,x===coin,function(){coin=x;save();drawBtns();connect()}))});
  var w=el("wins");w.innerHTML="";[5,15].forEach(function(x){w.appendChild(btn(x+"м",x===win,function(){win=x;save();drawBtns();connect()}))});
  updBtns();
}
function updBtns(){
  el("bAuto").className="btn"+(auto?" on":"");el("bAuto").textContent="⌖ автоцентр: "+(auto?"вкл":"выкл");
  el("bMode").textContent="скорость: "+(mode==="tape"?"лента":"время");
  el("bPal").textContent="палитра: "+(pal==="tiger"?"синий/красный":"зелёный/красный");
  el("bProf").className="btn"+(showProf?" on":"");el("bProf").textContent="кластеры: "+(showProf?"вкл":"выкл");
  el("bDens").textContent="плотность ×"+dmult;
}
function recenter(){auto=true;["Up","Down"].forEach(function(t){var v=V[t];if(v.have)v.tgt=(v.bb+v.ba)/2});updBtns()}
el("theme").onclick=function(){document.documentElement.classList.toggle("light");applyPal();save();tapeDirty=true};
el("bAuto").onclick=function(){if(auto){auto=false;updBtns()}else recenter()};
el("bMode").onclick=function(){mode=mode==="tape"?"time":"tape";save();updBtns()};
el("bPal").onclick=function(){pal=pal==="tiger"?"green":"tiger";applyPal();save();updBtns();tapeDirty=true};
el("bProf").onclick=function(){showProf=!showProf;save();updBtns()};
el("bDens").onclick=function(){var i=DMULTS.indexOf(dmult);dmult=DMULTS[(i+1)%DMULTS.length];["Up","Down"].forEach(function(t){dens(V[t])});save();updBtns()};
el("bPlus").onclick=function(){bscale=Math.min(3,bscale*1.2);save()};
el("bMinus").onclick=function(){bscale=Math.max(0.4,bscale/1.2);save()};
el("bRp").onclick=function(){RH=Math.min(28,RH+2);save()};
el("bRm").onclick=function(){RH=Math.max(10,RH-2);save()};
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
try{var pj=JSON.parse(localStorage.getItem("paperV1")||"null");if(pj&&pj.keys){PAPER=pj;PAPER.log=PAPER.log||[];PAPER.size=PAPER.size||50;PAPER.real=PAPER.real||0;PAPER.nid=PAPER.nid||1}}catch(e){}
function psave(){try{localStorage.setItem("paperV1",JSON.stringify(PAPER))}catch(e){}}
function ensureS(){
  var kk=coin+"|"+win,S=PAPER.keys[kk];
  if(!S)S=PAPER.keys[kk]={slug:"",pos:{Up:{n:0,avg:0},Down:{n:0,avg:0}},rl:{Up:0,Down:0},orders:[],lastBin:null,mid:{Up:50,Down:50}};
  if(!S.mid)S.mid={Up:50,Down:50};if(!S.rl)S.rl={Up:0,Down:0};if(!S.orders)S.orders=[];
  return S;
}
function PS(){return PAPER.keys[coin+"|"+win]||null}
function money(x){return (x>=0?"+":"-")+"$"+Math.abs(x).toFixed(2)}
var toastT=null;
function toast(msg){var t=el("toast");t.textContent=msg;t.className="toast show";if(toastT)clearTimeout(toastT);toastT=setTimeout(function(){t.className="toast"},2400)}

// сделка: обновляем позицию (средняя цена, реализованный результат)
function applyFill(S,tok,side,p,n,kind){
  var ps=S.pos[tok],sign=side==="BUY"?1:-1,real=0;
  if(ps.n===0||(ps.n>0)===(sign>0)){var tot=Math.abs(ps.n)+n;ps.avg=(ps.avg*Math.abs(ps.n)+p*n)/tot;ps.n+=sign*n}
  else{
    var cl=Math.min(n,Math.abs(ps.n));
    real=cl*(ps.n>0?(p-ps.avg):(ps.avg-p))/100;
    ps.n+=sign*cl;var rest=n-cl;
    if(Math.abs(ps.n)<1e-9){ps.n=0;ps.avg=0}
    if(rest>1e-9){ps.n=sign*rest;ps.avg=p}
  }
  S.rl[tok]+=real;PAPER.real+=real;
  PAPER.log.unshift({t:Date.now(),tok:tok,side:side,px:p,sz:n,real:real,kind:kind});
  if(PAPER.log.length>300)PAPER.log.length=300;
  jDirty=true;psave();
}
// рыночный ордер: «едим» стакан по уровням, цена — средняя с проскальзыванием
function mktOrder(tok,side,n){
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
// лимитка: встаёт в очередь за теми, кто уже стоит на уровне
function placeLimit(tok,side,q,n){
  var S=PS(),v=V[tok];if(!S||!v.have||!M)return;
  var lvl=side==="BUY"?(v.bid[q]||0):(v.ask[q]||0);
  var ahead=(side==="BUY"?q<=v.bb:q>=v.ba)?lvl:0,ex=null,i;
  for(i=0;i<S.orders.length;i++){var o=S.orders[i];if(o.tok===tok&&o.side===side&&o.q===q){ex=o;break}}
  if(ex){ex.rem+=n;ex.sz+=n}else S.orders.push({id:PAPER.nid++,tok:tok,side:side,q:q,sz:n,rem:n,ahead:ahead});
  psave();
  toast("Лимитка "+(side==="BUY"?"на покупку ":"на продажу ")+tok+" "+n+" @ "+q+"¢"+(ahead>0?" · перед тобой "+k(ahead):""));
}
function hasOrder(S,tok,q){for(var i=0;i<S.orders.length;i++)if(S.orders[i].tok===tok&&S.orders[i].q===q)return true;return false}
function cancelAt(tok,q){var S=PS(),b=S.orders.length;S.orders=S.orders.filter(function(o){return !(o.tok===tok&&o.q===q)});if(S.orders.length<b){psave();toast("Лимитка снята")}}
function cancelTok(toks){var S=PS();if(!S)return;var b=S.orders.length;S.orders=S.orders.filter(function(o){return toks.indexOf(o.tok)<0});psave();toast(b-S.orders.length>0?"Снято лимиток: "+(b-S.orders.length):"Лимиток нет")}
function exitPos(toks){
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
  S.orders=[];S.rl={Up:0,Down:0};psave();
  if(did)toast("Окно закрылось — позиции рассчитаны по итогу");
}
function onClickBook(tok,e){
  var v=V[tok],S=PS();if(!v.have||!S||!M)return;
  var x=e.offsetX,y=e.offsetY;if(x<v.vx0)return;
  var q=Math.max(1,Math.min(99,Math.round(v.cen+(v.Hc/2-y)/RH))),n=PAPER.size;
  if(e.button===1){cancelAt(tok,q);return}
  if(x>=v.ox&&hasOrder(S,tok,q)){cancelAt(tok,q);return}
  if(e.button===0){if(q>=v.ba)mktOrder(tok,"BUY",n);else placeLimit(tok,"BUY",q,n)}
  else if(e.button===2){if(q<=v.bb)mktOrder(tok,"SELL",n);else placeLimit(tok,"SELL",q,n)}
}
// подвал под стаканом: объём, поза, результат
function setSize(n){n=Math.round(Number(n)||0);if(n<1)return;PAPER.size=n;syncSize();psave()}
function syncSize(){["Up","Down"].forEach(function(t){var inp=el("sz"+t);if(document.activeElement!==inp)inp.value=PAPER.size;var cs=el("ch"+t).querySelectorAll(".chp");for(var i=0;i<cs.length;i++)cs[i].className="chp"+(Number(cs[i].getAttribute("data-n"))===PAPER.size?" on":"")})}
function buildFoot(){
  ["Up","Down"].forEach(function(t){
    var h='<span class="mut">Объём</span>';
    [10,25,50,100,250,500].forEach(function(n){h+='<span class="chp" data-n="'+n+'">'+n+'</span>'});
    h+='<input type="number" min="1" step="1" id="sz'+t+'"><span class="mut">шт</span>';
    el("ch"+t).innerHTML=h;
    el("ch"+t).addEventListener("click",function(e){var n=e.target.getAttribute&&e.target.getAttribute("data-n");if(n)setSize(n)});
    el("sz"+t).addEventListener("input",function(){setSize(this.value)});
    el("exit"+t).onclick=function(){exitPos([t])};
    el("cancel"+t).onclick=function(){cancelTok([t])};
  });
  el("tabT").onclick=function(){tabJ=false;tapeDirty=true;el("tabT").className="btn sm on";el("tabJ").className="btn sm"};
  el("tabJ").onclick=function(){tabJ=true;jDirty=true;el("tabJ").className="btn sm on";el("tabT").className="btn sm"};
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
      h='Поза: <b class="'+(p.n>0?'buy':'sell')+'">'+(p.n>0?'+':'')+Math.round(p.n)+' шт</b> @ '+p.avg.toFixed(1)+'¢ · нереал <b class="'+(un>=0?'pos':'neg')+'">'+money(un)+'</b> · реал '+money(rl)+' · итого <b class="'+(tt>=0?'pos':'neg')+'">'+money(tt)+'</b>';
    }
    if(no)h+=' · лимиток '+no;
    el("pos"+t).innerHTML=h;
    var hh="ЛКМ/ПКМ по стакану — торговля";
    if(HOV===t&&v.hq!=null&&v.have)hh=v.hq+"¢ ×"+PAPER.size+": "+(v.hq>=v.ba?"ЛКМ купить по рынку · ПКМ лимит продажа":(v.hq<=v.bb?"ЛКМ лимит покупка · ПКМ продать по рынку":"ЛКМ лимит покупка · ПКМ лимит продажа"))+" · СКМ снять";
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
  if(e.code==="Space"){e.preventDefault();cancelTok(HOV?[HOV]:["Up","Down"]);return}
  if(kk==="д"||kk==="d"||e.code==="KeyD"){e.preventDefault();exitPos(HOV?[HOV]:["Up","Down"]);return}
  if(e.code==="KeyC")recenter();
});
document.addEventListener("keyup",function(e){if(e.code==="Space")e.preventDefault()});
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
function onMsg(m){
  if(m.err){el("head").textContent=m.err;return}
  skew=m.now-Date.now();
  var S=PS();
  if(S&&m.slug){
    if(S.slug&&S.slug!==m.slug)paperSettle(S);
    S.slug=m.slug;
    if(m.bin&&m.bin.px&&m.bin.open)S.lastBin={px:m.bin.px,open:m.bin.open};
  }
  if(m.reset)clearAll();
  M={title:m.title,coin:m.coin,openMs:m.open,closeMs:m.close};BIN=m.bin;FEED=m.feed;
  if(m.up)setBook("Up",m.up);
  if(m.down)setBook("Down",m.down);
  if(m.prof){PR.Up=toMap(m.prof.up);PR.Down=toMap(m.prof.down)}
  if(m.tr&&m.tr.length)addTrades(m.tr,!!m.hist);
}
var es=null;
function connect(){
  if(es){es.close();es=null}
  clearAll();M=null;ensureS();
  es=new EventSource("/api/stream?key="+encodeURIComponent(coin+"|"+win)+"&t="+encodeURIComponent(tk));
  es.onmessage=function(e){try{onMsg(JSON.parse(e.data))}catch(x){}};
  es.onerror=function(){el("stat").textContent="нет связи с сервером, переподключаюсь…"};
}

// ───── рисование ─────
var FAM="ui-monospace,SFMono-Regular,Menlo,Consolas,monospace";
function draw(tok,dt){
  var v=V[tok],c=v.c,W=c.parentNode.clientWidth,H=Math.max(320,window.innerHeight-268),dpr=window.devicePixelRatio||1;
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
  var az=1-Math.exp(-dt/65),q,y,top,curMax=1,curP=1,pr=PR[tok];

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
    if(ts>0){ctx.fillStyle=C.sizeT;ctx.font=(trr>=1?"bold ":"")+fs+"px "+FAM;ctx.textAlign="left";ctx.fillText(k(ts),vx0+4,y);ctx.font=fs+"px "+FAM}
    // цена
    var isA=q===v.ba,isB=q===v.bb,lt=LT[tok],isL=lt&&lt.q===q;
    if(isL){ctx.fillStyle=C.ltBg;ctx.fillRect(prx+1,top,PRW-1,RH-1)}
    ctx.fillStyle=isL?C.ltTx:C.priceT;ctx.font=((isA||isB||isL)?"bold ":"")+fs+"px "+FAM;ctx.textAlign="right";ctx.fillText(String(q),prx+PRW-6,y);ctx.font=fs+"px "+FAM;
    if(isL){var la=1-(nowMs-lt.t)/1500;if(la>0){ctx.fillStyle="rgba("+(lt.side==="BUY"?C.buy:C.sell)+","+la+")";ctx.beginPath();ctx.arc(prx+6,y,3,0,6.2832);ctx.fill()}}
  }
  // наведение мыши
  if(v.hq!=null&&v.hx>=vx0){var hy=H/2-(v.hq-v.cen)*RH;ctx.fillStyle=C.hov;ctx.fillRect(vx0,hy-RH/2,W-vx0,RH)}
  // наша поза: зелёная/красная зона растягивается от цены входа до текущей цены
  var S=PS(),pp=S?S.pos[tok]:null;
  if(S&&pp&&pp.n!==0){
    var mk=pp.n>0?v.bb:v.ba,pnl=pp.n*(mk-pp.avg)/100,ya0=H/2-(pp.avg-v.cen)*RH,ym0=H/2-(mk-v.cen)*RH,zc=pnl>=0?"36,200,125":"240,70,85";
    var zt=Math.min(ya0,ym0),zh=Math.max(2,Math.abs(ya0-ym0));
    ctx.fillStyle="rgba("+zc+",.10)";ctx.fillRect(0,zt,vx0,zh);
    ctx.fillStyle="rgba("+zc+",.72)";ctx.fillRect(ox,zt,OW,zh);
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
    ctx.lineWidth=1.2;ctx.strokeStyle="rgba(255,255,255,"+(0.55*al)+")";ctx.stroke();
    if(b.r>=8){ctx.font="bold "+fs+"px "+FAM;ctx.fillStyle="rgba(255,255,255,"+al+")";ctx.textAlign="center";ctx.fillText(k(b.sz),bx,by+0.5);ctx.font=fs+"px "+FAM}
  }

  // панель слева сверху: продано / куплено за окно, дельта, время до конца
  var buyT=0,sellT=0,qq;
  for(qq in pr){buyT+=pr[qq][0];sellT+=pr[qq][1]}
  var mxv=Math.max(buyT,sellT,1),pw=Math.min(140,bubW-30),tt2=buyT+sellT;
  ctx.font="bold "+fs+"px "+FAM;ctx.textAlign="left";
  ctx.fillStyle="rgba("+C.sell+",.9)";ctx.fillRect(8,8,Math.max(4,sellT/mxv*pw),14);
  ctx.fillStyle="rgba("+C.buy+",.9)";ctx.fillRect(8,26,Math.max(4,buyT/mxv*pw),14);
  ctx.fillStyle="#fff";ctx.fillText("прод "+k(sellT),12,15);ctx.fillText("куп "+k(buyT),12,33);
  var dl=tt2>0?(buyT-sellT)/tt2*100:0;
  ctx.fillStyle=dl>=0?"rgb("+C.buy+")":"rgb("+C.sell+")";ctx.fillText("Δ "+(dl>=0?"+":"")+dl.toFixed(1)+"%",8,52);
  if(M){var lf=Math.max(0,Math.round((M.closeMs-(nowMs+skew))/1000));ctx.fillStyle=C.tx;ctx.fillText(Math.floor(lf/60)+":"+pad(lf%60),8,68)}
  ctx.font=fs+"px "+FAM;
}

var lastT=performance.now();
function frame(now){
  var dt=Math.min(120,Math.max(1,now-lastT));lastT=now;
  var nowS=Date.now()+skew;
  while(arr.length&&nowS-arr[0]>2000)arr.shift();
  rateG=arr.length/2; // сделок в секунду за последние 2с
  // скорость пузырей: чем больше сделок в секунду — тем быстрее летят (~38 px на сделку)
  var target=mode==="tape"?Math.min(520,45+rateG*38):30;
  spd+=(target-spd)*(1-Math.exp(-dt/300));
  P+=spd*dt/1000;
  draw("Up",dt);draw("Down",dt);
  requestAnimationFrame(frame);
}

// ───── шапка и лента (редко, 4 раза в секунду) ─────
function ui(){
  var now=Date.now()+skew,i,t,C=palette();
  if(M){
    var left=Math.max(0,Math.round((M.closeMs-now)/1000));
    var pct=(BIN&&BIN.px&&BIN.open)?(BIN.px/BIN.open-1)*100:null;
    el("head").innerHTML='<b>'+esc(M.title)+'</b>'+
      '<span>до конца <b>'+Math.floor(left/60)+':'+pad(left%60)+'</b></span>'+
      '<span>Binance '+esc(M.coin)+' <b>'+(BIN&&BIN.px?fmt(BIN.px,BIN.px<10?4:2):'—')+'</b>'+(pct===null?'':' <b class="'+(pct>=0?'pos':'neg')+'">'+(pct>=0?'+':'')+fmt(pct,3)+'%</b> <span class="mut">от открытия окна</span>')+'</span>';
  }
  var vv={Up:[0,0],Down:[0,0]};
  for(i=0;i<tape.length;i++){t=tape[i];if(now-t.t<=60000)vv[t.tok][t.side==="BUY"?0:1]+=t.px*t.sz}
  if(!tabJ)el("tapesum").textContent="60с: Up К $"+k(vv.Up[0])+" П $"+k(vv.Up[1])+" · Down К $"+k(vv.Down[0])+" П $"+k(vv.Down[1]);
  if(!tabJ&&tapeDirty){
    tapeDirty=false;var th="",mx=1,rows=Math.min(tape.length,160);
    for(i=0;i<rows;i++)if(tape[i].sz>mx)mx=tape[i].sz;
    for(i=0;i<rows;i++){t=tape[i];var u=t.px*t.sz,bg=u>=100?"big2":(u>=25?"big1":""),w=Math.max(3,Math.min(100,Math.sqrt(t.sz/mx)*100)),cc=t.side==="BUY"?C.buy:C.sell;
      th+='<div class="tr '+bg+'"><i class="bar" style="width:'+w.toFixed(0)+'%;background:rgba('+cc+',.30)"></i><span class="t">'+hms(t.t)+'</span><span class="chip '+t.tok+'">'+t.tok+'</span><span class="'+(t.side==="BUY"?"buy":"sell")+'">'+(t.side==="BUY"?"КУП":"ПРОД")+'</span><span class="px">'+Math.round(t.px*100)+'¢</span><span class="sz">'+k(t.sz)+(t.n>1?'<small>×'+t.n+'</small>':'')+'</span><span class="usd">$'+k(u)+'</span></div>'}
    el("tape").innerHTML=th||'<div class="note">Сделок в этом окне пока нет'+((FEED&&!FEED.ws)?' (лента Polymarket не подключена)':'')+'</div>';
  }
  ["Up","Down"].forEach(function(tk2){var v=V[tk2];if(v.have)el(tk2==="Up"?"upsum":"dnsum").textContent="bid "+v.bb+" · ask "+v.ba+" · спред "+(v.ba-v.bb)+"¢"});
  if(FEED)el("stat").textContent="Polymarket: "+(FEED.ws?"подключено"+(FEED.last!==null?" ("+FEED.last+"с назад)":""):"нет связи")+" · лента "+rateG.toFixed(1)+" сд/с · бумага: "+money(PAPER.real);
  footUI();
}

buildFoot();applyPal();drawBtns();connect();setInterval(ui,250);requestAnimationFrame(frame);
</script></body></html>`;

// ───────────────────────── сервер ─────────────────────────
const srv = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url ?? "/", "http://x");
    if (TOKEN && url.searchParams.get("t") !== TOKEN && url.pathname !== "/health") {
      res.writeHead(403, { "content-type": "text/plain; charset=utf-8" });
      res.end("Нужна ссылка с ?t=<токен>");
      return;
    }
    if (url.pathname === "/health") { res.writeHead(200); res.end("ok"); return; }
    if (url.pathname === "/api/markets") {
      res.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" });
      res.end(JSON.stringify([...markets.values()].map((m) => ({ key: m.key, coin: m.short, w: m.w, closeMs: m.m.closeTimeMs }))));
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
      const st: Stream = { key: url.searchParams.get("key") ?? "BTC|5", slug: "", lastSeq: 0, sig: "", tick: 0, lastErr: 0, res };
      const iv = setInterval(() => {
        try { streamTick(st); } catch (e) { console.log("[dom] ошибка потока:", (e as Error).message); }
      }, STREAM_MS);
      const stop = (): void => { clearInterval(iv); };
      req.on("close", stop);
      res.on("close", stop);
      res.on("error", stop);
      return;
    }
    res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" });
    res.end(PAGE);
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
console.log(`[dom] рынков найдено: ${markets.size}`);
setInterval(() => { void refreshMarkets().then(() => { connectWs(); prune(); }); }, 10_000);
if (MOCK) setInterval(mockStep, 100);
