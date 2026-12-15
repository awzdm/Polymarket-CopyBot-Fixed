/**
 * Торговое ядро v23 (реальные деньги). Перенесено из v21 + защиты цены из патча v22.
 * Включается ТОЛЬКО если заданы: DOM_LIVE=on, DOM_TOKEN, PRIVATE_KEY, FUNDER_ADDRESS (те же, что у бота).
 * Даже тогда ордера уходят, только когда в браузере нажата кнопка «РЕАЛ» (двойное нажатие).
 * Лимит одного ордера — DOM_MAX_USD (по умолчанию $10). Нет сигнала от страницы 60 с — реал сам выключается.
 * Без этих переменных работает бумажная торговля (она целиком в браузере) — деньги не трогаются.
 */
import WebSocket from "ws";

export interface TMkt { key: string; coin: string; slug: string; openMs: number; closeMs: number; up: string; dn: string }
export interface Deps {
  MOCK: boolean; CLOB: string; WS_BASE: string;
  mkOf(key: string, slug: string): TMkt | undefined;
  bySlug(slug: string): TMkt | undefined;
  allMkts(): Iterable<TMkt>;
  snap(tok: string): { bid: number | null; ask: number | null; ageMs: number } | undefined; // доллары
  bestC(tok: string): { bb: number | null; ba: number | null };                              // центы
  bids(tok: string): Map<number, number> | undefined;                                        // сырой стакан, «милли»
  ensure(tok: string): Promise<void>;
  isBad(tok: string): boolean;
  onCreds?(c: { key: string; secret: string; passphrase: string }): void;
}

interface LOrd { id: string; slug: string; tokenId: string; tok: "Up" | "Down"; key: string; side: "BUY" | "SELL"; q: number; sz: number; matched: number; closeMs: number; fails: number }
interface LPend { id: number; slug: string; key: string; tok: "Up" | "Down"; tokenId: string; q: number; dir: "down" | "up"; n: number }
interface Chase { slug: string; key: string; tok: "Up" | "Down"; tokenId: string; n: number; done: number; cap: number; o: LOrd | null; busy: boolean; dead: boolean; fails: number; last: number; moves: number }

export function createTrade(d: Deps) {
  const LIVE_ENV = process.env.DOM_LIVE === "on";
  const TOKEN = process.env.DOM_TOKEN ?? "";
  const MAX_USD = Number(process.env.DOM_MAX_USD ?? "10");
  const MAX_DEV = Number(process.env.DOM_MAX_DEV ?? "3"); // на сколько центов экран может отличаться от биржи, чтобы ордер ушёл
  const SLIP = Number(process.env.DOM_SLIP ?? "3");       // на сколько центов выше увиденного ask можно переплатить
  const IS_PROD = d.CLOB.replace(/\/+$/, "") === "https://clob.polymarket.com";
  const DATA_V2 = "https://data-api.polymarket.com/v2";
  const FUNDER = process.env.FUNDER_ADDRESS ?? process.env.PROFILE_ADDRESS ?? "";
  const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));
  const seenOf = (x: any): number | null => { const v = Math.round(Number(x)); return Number.isFinite(v) && v >= 1 && v <= 99 ? v : null; };

  let clobSvc: any = null;
  let sideEnum: any = { BUY: "BUY", SELL: "SELL" };
  let liveErr = LIVE_ENV ? "подключаюсь к бирже…" : "выключено (задай DOM_LIVE=on)";
  let armed = false, lastPoll = 0;
  const lOrders: LOrd[] = [];
  const lPos = new Map<string, { n: number; avg: number; rlp?: number }>(); // avg — в долях (0..1); rlp — зафиксировано $ по текущей позиции
  const lRl = new Map<string, number>();
  let lReal = 0;
  const lHist: Array<{ t: number; real: number }> = [];
  const resolved = new Map<string, number>();
  const settled = new Set<string>();
  const lastFillAt = new Map<string, number>();
  const lPend: LPend[] = [];
  const lTrig = new Map<string, { tp: number | null; sl: number | null; tok: "Up" | "Down"; key: string; slug: string }>();
  const chases = new Map<string, Chase>();
  const exiting = new Set<string>();
  const inflight = new Set<Promise<any>>();
  const tokQ = new Map<string, Promise<unknown>>();
  interface LEv { id: number; kind: string; msg: string }
  const lEvents: LEv[] = [];
  let evSeq = 0, pendSeq = 0, balUsd: number | null = null, posVal: number | null = null;
  let lastOrdMs: number | null = null, lastMktMs: number | null = null, lastLimMs: number | null = null;
  const pushEv = (kind: string, msg: string): void => { lEvents.push({ id: ++evSeq, kind, msg }); while (lEvents.length > 50) lEvents.shift(); };

  /** Ордера по одному токену идут строго по очереди, по разным (Up и Down) — одновременно. */
  function runTok<T>(tokKey: string, fn: () => Promise<T>): Promise<T> {
    const prev = tokQ.get(tokKey) ?? Promise.resolve();
    const p = prev.then(fn, fn);
    tokQ.set(tokKey, p.catch(() => undefined));
    return p;
  }
  function tokKeyOf(b: any): string {
    const mk = d.mkOf(String(b.key ?? ""), String(b.slug ?? ""));
    if (!mk) return "x";
    return b.tok === "Down" ? mk.dn : mk.up;
  }

  // ───── учёт позиций ─────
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
    if (Math.abs(p.n) < 0.01) { p.n = 0; p.avg = 0; p.rlp = 0; }
    lPos.set(tokenId, p);
    if (p.n === 0) lTrig.delete(tokenId);
    lReal += real;
    lRl.set(tokenId, (lRl.get(tokenId) ?? 0) + real);
    if (real !== 0) lHist.push({ t: Date.now(), real });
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
  /** Финрез и цену входа считаем из реальных сделок Polymarket. */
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
    for (const [id, h] of held) { const r = done.get(id); if (r !== undefined) { add(id, h.t, r * h.n - h.cost); held.delete(id); } }
    hist.sort((a, b) => a.t - b.t);
    return { hist, held, rl };
  }
  let actBusy = false;
  async function syncActivity(): Promise<void> {
    if (!clobSvc || d.MOCK || !IS_PROD || !FUNDER || actBusy) return;
    actBusy = true;
    try {
      const r = await fetch(DATA_V2 + "/activity?user=" + FUNDER + "&type=TRADE,REDEEM&limit=500", { signal: AbortSignal.timeout(5000) });
      if (!r.ok) { console.log("[v23] activity v2: http " + r.status); return; }
      const body: any = await r.json();
      const rows = (body.data ?? []).map((a: any) => ({ type: a.type, side: a.side, size: a.size, usdcSize: a.usdc_size, asset: a.token_id ?? "", conditionId: a.condition_id, eventSlug: a.event_slug, slug: a.slug, timestamp: a.timestamp }));
      const x = replay(rows, resolved);
      lHist.length = 0; lHist.push(...x.hist);
      lRl.clear(); for (const [k, v] of x.rl) lRl.set(k, v);
      for (const [id, h] of x.held) { const p = lPos.get(id); if (p && p.n > 0 && Math.abs(p.n - h.n) < 0.02) { p.avg = h.cost / h.n; p.rlp = h.rlp; } }
    } catch { /* */ } finally { actBusy = false; }
  }
  async function syncBal(): Promise<void> {
    if (!clobSvc) return;
    if (d.MOCK) { balUsd = 40; return; }
    try {
      const r: any = await clobSvc.client.getBalanceAllowance({ asset_type: "COLLATERAL" });
      const v = Number(r?.balance);
      if (Number.isFinite(v)) balUsd = v / 1e6;
    } catch { /* */ }
  }
  let posSyncOk = false;
  /** Позиции берём и с самой биржи: после перезапуска или покупки вне терминала их можно продать кнопкой Д. */
  async function syncPositions(): Promise<void> {
    if (!clobSvc || d.MOCK || !IS_PROD || !FUNDER) return;
    try {
      const arr: any[] = [];
      let cursor = "";
      for (let page = 0; page < 10; page++) {
        const u = DATA_V2 + "/positions?user=" + FUNDER + (cursor ? "&cursor=" + encodeURIComponent(cursor) : "&status=OPEN&filter_type=TOKENS&filter_amount=0.01&limit=500");
        const r = await fetch(u, { signal: AbortSignal.timeout(5000) });
        if (!r.ok) { console.log("[v23] positions v2: http " + r.status); return; }
        const body: any = await r.json();
        for (const p of body.data ?? []) arr.push({ asset: p.token_id, size: p.current_size, avgPrice: p.avg_price, curPrice: p.current_price, currentValue: p.current_value, redeemable: p.redeemable });
        cursor = body.pagination?.next_cursor ?? "";
        if (!cursor) break;
      }
      if (cursor) return;
      const known = new Set<string>();
      for (const m of d.allMkts()) { known.add(m.up); known.add(m.dn); }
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
        if (x.redeemable && (cur === 0 || cur === 1)) { if (held && held.n > 0) applyL(id, "SELL", cur, held.n); settled.add(id); continue; }
        if (Date.now() - (lastFillAt.get(id) ?? 0) < 15_000) continue; // свежую сделку не перетираем — API отстаёт
        const loc = lPos.get(id);
        if (!loc || loc.n <= 0 || Math.abs(loc.n - size) > 0.005) lPos.set(id, { n: size, avg: loc && loc.n > 0 ? loc.avg : (avg > 0 && avg < 1 ? avg : 0.5), rlp: loc && loc.n > 0 ? loc.rlp : 0 });
      }
      for (const [id, p] of [...lPos]) if (p.n > 0 && known.has(id) && !seen.has(id) && Date.now() - (lastFillAt.get(id) ?? 0) > 20_000) { lPos.set(id, { n: 0, avg: 0 }); lTrig.delete(id); }
      if (!posSyncOk) { posSyncOk = true; console.log("[v23] позиции синхронизируются со счётом Polymarket"); }
    } catch { /* */ }
  }

  function fakeClob(): any {
    let id = 1;
    const od = new Map<string, any>();
    return {
      client: {},
      getApiCreds: () => ({ key: "", secret: "", passphrase: "" }),
      async placeLimitOrder(p: any) { const px = p.side === "BUY" ? Math.min(0.99, p.price + 0.01) : Math.max(0.01, p.price - 0.01); const sh = p.size; return { status: "matched", filledSize: String(sh * px), filledUsdc: String(sh), orderId: "t" + id++ }; },
      async placeGtcLimitOrder() { const o = "g" + id++; od.set(o, { size_matched: "0", status: "LIVE" }); return { status: "live", orderId: o }; },
      async getOrder(o: string) { return od.get(o) ?? { size_matched: "0", status: "CANCELED" }; },
      async cancelOrders(ids: string[]) { for (const o of ids) od.set(o, { size_matched: "0", status: "CANCELED" }); return {}; },
    };
  }
  function connectUser(): void {
    const c = clobSvc.getApiCreds();
    const sock = new WebSocket(d.WS_BASE + "/ws/user");
    let ping: NodeJS.Timeout | null = null;
    sock.on("open", () => {
      sock.send(JSON.stringify({ type: "user", auth: { apiKey: c.key, secret: c.secret, passphrase: c.passphrase } }));
      ping = setInterval(() => { try { sock.send("PING"); } catch { /* */ } }, 10_000);
      console.log("[v23] личный поток ордеров подключён");
    });
    sock.on("message", (m) => {
      try {
        const j = JSON.parse(m.toString());
        for (const e of Array.isArray(j) ? j : [j]) {
          if (e.event_type !== "order") continue;
          const o = lOrders.find((x) => x.id === e.id);
          if (!o) continue;
          const mm = Number(e.size_matched ?? 0);
          if (mm > o.matched) {
            applyL(o.tokenId, o.side, o.q / 100, mm - o.matched);
            pushEv(o.side === "BUY" ? "in" : "out", `Лимитка исполнена: ${o.tok} ${(mm - o.matched).toFixed(2)} @ ${o.q}¢`);
            o.matched = mm;
          }
          if (e.type === "CANCELLATION" || o.matched >= o.sz - 1e-9) lOrders.splice(lOrders.indexOf(o), 1);
        }
      } catch { /* PONG */ }
    });
    sock.on("close", () => { if (ping) clearInterval(ping); setTimeout(connectUser, 1000); });
    sock.on("error", () => { try { sock.close(); } catch { /* */ } });
  }
  async function init(): Promise<void> {
    if (!LIVE_ENV) return;
    if (!TOKEN) { liveErr = "реал отказан: задай DOM_TOKEN (иначе любой, кто знает ссылку, сможет торговать твоими деньгами) и открывай ?t=<токен>"; console.log("[v23] " + liveErr); return; }
    if (d.MOCK) { clobSvc = fakeClob(); liveErr = ""; void syncBal(); console.log("[v23] РЕАЛ в тестовом режиме: фейковая биржа"); return; }
    const miss = ["PRIVATE_KEY"].filter((k) => !process.env[k]);
    if (!process.env.FUNDER_ADDRESS && !process.env.PROFILE_ADDRESS) miss.push("FUNDER_ADDRESS");
    if (miss.length) { liveErr = "не заданы переменные: " + miss.join(", "); console.log("[v23] реал: " + liveErr); return; }
    try {
      const { ClobService } = await import("./clob.js");
      const { createLogger } = await import("./logger.js");
      const cc: any = await import("@polymarket/clob-client-v2");
      sideEnum = cc.Side;
      const k = process.env.CLOB_API_KEY, sc = process.env.CLOB_API_SECRET, ps = process.env.CLOB_API_PASSPHRASE;
      clobSvc = await ClobService.init({
        host: d.CLOB, rpcUrl: process.env.RPC_URL, chainId: Number(process.env.CHAIN_ID ?? "137"), privateKey: process.env.PRIVATE_KEY!,
        signatureType: Number(process.env.SIGNATURE_TYPE ?? "1"), funderAddress: process.env.FUNDER_ADDRESS ?? process.env.PROFILE_ADDRESS,
        apiCreds: k && sc && ps ? { key: k, secret: sc, passphrase: ps } : undefined,
      }, (createLogger as any)(false));
      liveErr = "";
      (clobSvc as any).client.resolveTransactionsHashes = async (r: unknown) => r;
      connectUser();
      try { const cr = clobSvc.getApiCreds?.(); if (cr?.key && cr?.secret && cr?.passphrase) d.onCreds?.(cr); } catch { /* */ }
      void syncBal();
      console.log("[v23] РЕАЛ: подключено к бирже (ордера пойдут только после кнопки РЕАЛ в браузере)");
    } catch (e) {
      liveErr = "не подключился к бирже: " + (e as Error).message;
      console.log("[v23] реал: " + liveErr);
    }
  }
  setInterval(() => { void syncBal(); }, 5000);
  setInterval(() => { if (clobSvc) void syncPositions(); }, 4000);
  setInterval(() => { void syncActivity(); }, 2000);
  // прогрев метаданных рынка: первый ордер не ходит за ними
  const warmSeen = new Map<string, number>();
  setInterval(() => {
    if (!clobSvc || d.MOCK) return;
    const ids: string[] = [];
    for (const [slug, t] of warmSeen) { if (Date.now() - t > 10 * 60_000) { warmSeen.delete(slug); continue; } const mk = d.bySlug(slug); if (mk) ids.push(mk.up, mk.dn); }
    if (ids.length) void Promise.resolve(clobSvc.warmMeta?.(ids)).catch(() => undefined);
  }, 15_000);
  function warm(mk: TMkt): void {
    if (!clobSvc || d.MOCK || warmSeen.has(mk.slug)) { warmSeen.set(mk.slug, Date.now()); return; }
    warmSeen.set(mk.slug, Date.now());
    void Promise.resolve(clobSvc.warmMeta?.([mk.up, mk.dn])).catch(() => undefined);
  }

  /** Состояние для страницы: позиции, лимитки, отложки, тейк/стоп, баланс, события. */
  function liveFor(mk: TMkt | null, since: number): any {
    const pos: any = { Up: { n: 0, avg: 0 }, Down: { n: 0, avg: 0 } };
    const rl: any = { Up: 0, Down: 0 };
    const tpsl: any = { Up: { tp: null, sl: null }, Down: { tp: null, sl: null } };
    if (mk) for (const t of ["Up", "Down"] as const) {
      const id = t === "Up" ? mk.up : mk.dn, p = lPos.get(id);
      if (p && Math.abs(p.n) >= 0.01) pos[t] = { n: p.n, avg: p.avg * 100, rlp: p.rlp ?? 0 };
      rl[t] = lRl.get(id) ?? 0;
      const tr = lTrig.get(id); if (tr) tpsl[t] = { tp: tr.tp, sl: tr.sl };
    }
    const orders = lOrders.filter((o) => mk && o.slug === mk.slug).map((o) => ({ id: o.id, tok: o.tok, side: o.side, q: o.q, sz: o.sz, rem: Math.max(0, o.sz - o.matched) }));
    const pend = lPend.filter((o) => mk && o.slug === mk.slug).map((o) => ({ id: o.id, tok: o.tok, q: o.q, n: o.n, dir: o.dir }));
    return { eq: balUsd !== null && posVal !== null ? balUsd + posVal : null, bal: balUsd, pend, on: !!clobSvc, armed, maxUsd: MAX_USD, err: liveErr, real: lReal, pos, rl, orders, tpsl, ordMs: lastOrdMs, mktMs: lastMktMs, limMs: lastLimMs, evMax: evSeq, events: lEvents.filter((e) => e.id > since) };
  }
  const histOut = (): Array<{ t: number; real: number }> => lHist;

  function freeShares(tokenId: string): number {
    const p = lPos.get(tokenId);
    const held = p && p.n > 0 ? p.n : 0;
    const locked = lOrders.filter((o) => o.tokenId === tokenId && o.side === "SELL").reduce((a, o) => a + (o.sz - o.matched), 0);
    return Math.max(0, held - locked);
  }

  // ───── ордера ─────
  async function liveOrder(b: any): Promise<any> {
    const t0 = Date.now();
    try { const r = await liveOrderRaw(b); r.msg += ` ⏱ ${Date.now() - t0} мс`; console.log(`[v23] ордер ${b.side} ${b.kind} ${b.tok}: ${Date.now() - t0} мс`); return r; }
    catch (e) { throw new Error((e as Error).message + ` ⏱ ${Date.now() - t0} мс`); }
  }
  async function liveOrderRaw(b: any): Promise<any> {
    if (!clobSvc) throw new Error("реал не включён: " + liveErr);
    if (!armed) throw new Error("реал выключен — нажми кнопку РЕАЛ");
    const key = String(b.key ?? "");
    const mk = d.mkOf(key, String(b.slug ?? ""));
    if (!mk) throw new Error("рынок не найден");
    const tOrd0 = Date.now();
    const tok: "Up" | "Down" = b.tok === "Down" ? "Down" : "Up";
    const tokenId = tok === "Up" ? mk.up : mk.dn;
    const side: "BUY" | "SELL" = b.side === "SELL" ? "SELL" : "BUY";
    const nRaw = Number(b.n);
    let n = Math.floor(nRaw);
    const sellAll = b.side === "SELL" && b.kind !== "lim"; // рыночная продажа: точное число акций (с дробной частью), иначе остаётся «хвост»
    if (!sellAll && (!(n >= 1) || n > 5000)) throw new Error("плохой объём");
    if (!(b.side === "SELL") && mk.closeMs <= Date.now()) throw new Error("окно уже закрыто — переключись «▶» или «авто»");
    if (!b.exit) await d.ensure(tokenId); // выход не задерживаем, остальное — только по достоверному стакану
    const bc = d.bestC(tokenId), bestBid = bc.bb, bestAsk = bc.ba;
    const sd = sideEnum[side];
    const seenAsk = seenOf(b.seenAsk), seenBid = seenOf(b.seenBid); // цены, которые человек видел на экране в момент клика
    if (!b.exit && b.kind !== "lim") {
      if (side === "BUY" && seenAsk !== null && bestAsk !== null && Math.abs(seenAsk - bestAsk) > MAX_DEV)
        throw new Error(`на экране ask ${seenAsk}¢, на бирже сейчас ${bestAsk}¢ — вход ОТМЕНЁН (расхождение больше ${MAX_DEV}¢)`);
      if (side === "SELL" && seenBid !== null && bestBid !== null && Math.abs(seenBid - bestBid) > MAX_DEV)
        throw new Error(`на экране bid ${seenBid}¢, на бирже сейчас ${bestBid}¢ — продажа ОТМЕНЕНА (расхождение больше ${MAX_DEV}¢). Для срочного выхода жми Д`);
    }
    if (b.kind === "lim") {
      const q = Math.round(Number(b.q));
      if (!(q >= 1 && q <= 99)) throw new Error("плохая цена");
      if (side === "BUY" && bestAsk !== null && q >= bestAsk) throw new Error(`лимитка ${q}¢ пересекает спред (ask на бирже ${bestAsk}¢) — не выставлена, иначе она купила бы по рынку`);
      if (side === "SELL" && bestBid !== null && q <= bestBid) throw new Error(`лимитка ${q}¢ пересекает спред (bid на бирже ${bestBid}¢) — не выставлена, иначе она продала бы по рынку`);
      if (side === "BUY" && n * q / 100 > MAX_USD) throw new Error(`лимит ордера $${MAX_USD}: ${n} шт × ${q}¢ = $${(n * q / 100).toFixed(2)}`);
      if (side === "SELL") { const fr = freeShares(tokenId); if (fr < 1) throw new Error("нет свободных акций для продажи"); n = Math.min(n, Math.floor(fr)); }
      const r = await clobSvc.placeGtcLimitOrder({ tokenId, side: sd, price: q / 100, size: n, offsetPct: 0, allowBelowMin: true });
      if (!r.orderId) throw new Error("биржа не вернула номер ордера");
      lOrders.push({ id: r.orderId, slug: mk.slug, tokenId, tok, key, side, q, sz: n, matched: 0, closeMs: mk.closeMs, fails: 0 });
      lastOrdMs = lastLimMs = Date.now() - tOrd0;
      return { ok: true, msg: `Лимитка ${side === "BUY" ? "на покупку" : "на продажу"} ${tok} ${n} @ ${q}¢ выставлена` };
    }
    // рыночная покупка на сумму в долларах
    if (side === "BUY" && Number(b.usd) > 0) {
      const usdB = Number(b.usd);
      if (usdB < 1) throw new Error("биржа не принимает рыночную покупку меньше $1");
      if (usdB > MAX_USD) throw new Error(`лимит ордера $${MAX_USD}`);
      let lastU = "нет аска в стакане";
      for (let k = 0; k < 4; k++) {
        const snap = d.snap(tokenId);
        const ask = snap?.ask ?? (d.bestC(tokenId).ba !== null ? d.bestC(tokenId).ba! / 100 : null);
        if (ask === null) break;
        try {
          const r = await clobSvc.placeLimitOrder({ tokenId, side: sd, price: ask, size: usdB / ask, maxSlippagePct: 0.5, maxBuyPrice: Math.min(0.99, ((seenAsk ?? Math.round(ask * 100)) + SLIP) / 100), priceAtCap: true, cleanAmount: true, allowBelowMin: true, snapshot: snap });
          const f = resolveFill(Number(r?.filledSize ?? 0), Number(r?.filledUsdc ?? 0), ask);
          if (f.sh <= 0) throw new Error("не исполнилось");
          applyL(tokenId, "BUY", f.avg, f.sh);
          lastOrdMs = lastMktMs = Date.now() - tOrd0;
          return { ok: true, msg: `Куплено ${tok} на $${(f.sh * f.avg).toFixed(2)}: ${f.sh.toFixed(2)} шт @ ${(f.avg * 100).toFixed(1)}¢`, fill: { px: f.avg * 100, n: f.sh } };
        } catch (e) {
          lastU = (e as Error).message;
          if (!/no orders|not.*match|fully filled|liquidity|не исполнилось|FAK/i.test(lastU)) break; // при неясной ошибке не повторяем, чтобы не купить дважды
          await sleep(40);
        }
      }
      throw new Error("не купилось: " + lastU);
    }
    if (side === "BUY") {
      // «no orders found to match» бывает, когда цена ушла на тик между стаканом и биржей — берём свежий ask и пробуем снова
      const capP = Math.min(99, (seenAsk ?? bestAsk ?? 98) + SLIP) / 100; // потолок цены: увиденный ask + проскальзывание, а не 99¢
      let remainingB = n, got = 0, spent = 0, lastE = "";
      for (let k = 0; k < 7 && remainingB >= 1; k++) {
        const askx = d.bestC(tokenId).ba ?? (k === 0 ? bestAsk : null);
        if (askx === null || askx === undefined) { lastE = "нет аска в стакане"; await sleep(120); continue; }
        if (remainingB * Math.min(99, askx + 3 + k) / 100 > MAX_USD) { if (got > 0) break; throw new Error(`лимит ордера $${MAX_USD}: ${remainingB} шт × ~${askx}¢ — уменьши объём`); }
        try {
          const r = await clobSvc.placeLimitOrder({ tokenId, side: sd, price: askx / 100, size: remainingB, maxSlippagePct: 0.5, maxBuyPrice: capP, priceAtCap: true, allowBelowMin: true, snapshot: d.snap(tokenId) });
          const f = resolveFill(Number(r?.filledSize ?? 0), Number(r?.filledUsdc ?? 0), askx / 100);
          if (f.sh <= 0) throw new Error("не исполнилось");
          applyL(tokenId, "BUY", f.avg, f.sh);
          got += f.sh; spent += f.sh * f.avg; remainingB -= f.sh;
        } catch (e) {
          lastE = (e as Error).message;
          if (/no orders|not.*match|fully filled|liquidity|не исполнилось|FAK/i.test(lastE)) { await sleep(40); continue; }
          break;
        }
      }
      if (got > 0) {
        lastOrdMs = lastMktMs = Date.now() - tOrd0;
        const part = remainingB >= 1 ? ` · докупить не удалось ${remainingB.toFixed(0)} шт (${lastE})` : "";
        return { ok: true, msg: `Куплено ${tok} ${got.toFixed(2)} @ ${(spent / got * 100).toFixed(1)}¢${part}`, fill: { px: spent / got * 100, n: got } };
      }
      throw new Error("не купилось: " + (lastE || "нет ответа"));
    }
    // ── рыночная продажа / выход ──
    if (b.exit) chaseKill(b, null);
    if (b.exit && lOrders.some((o) => o.tokenId === tokenId)) await liveCancel({ key: b.key, slug: b.slug, tok: b.tok }).catch(() => null); // снимаем лимитки сразу, чтобы акции не были заняты
    const have = lPos.get(tokenId);
    if (!have || have.n < 0.01) throw new Error("нет позиции по этому токену (ни в сделках терминала, ни на счёте Polymarket)");
    let remaining = Math.min(Number.isFinite(nRaw) && nRaw > 0 ? nRaw : have.n, have.n);
    let sold = 0, usd = 0, lastErr = "", minErr = false, toppedUp = false;
    const MINSZ = 5;
    for (let k = 0; (k < 14 || Date.now() - tOrd0 < 10_000) && k < 70 && remaining >= 0.01; k++) {
      const ref = Math.max(0.01, (d.bestC(tokenId).bb ?? bestBid ?? 1) / 100);
      const sz = Math.floor(remaining * 100) / 100; // у биржи точность продажи — 2 знака
      if (sz < 0.01) break;
      try {
        const r = await clobSvc.placeLimitOrder({ tokenId, side: sd, price: ref, size: sz, maxSlippagePct: 99, allowBelowMin: true, snapshot: d.snap(tokenId) });
        const f = resolveFill(Number(r?.filledSize ?? 0), Number(r?.filledUsdc ?? 0), ref);
        if (f.sh <= 0) throw new Error("не исполнилось");
        applyL(tokenId, "SELL", f.avg, f.sh);
        sold += f.sh; usd += f.sh * f.avg; remaining -= f.sh;
      } catch (e) {
        lastErr = (e as Error).message;
        if (/balance|allowance/i.test(lastErr)) {
          const m = /balance[^0-9]*(\d{4,})/i.exec(lastErr);
          const actual = m ? Number(m[1]) / 1e6 : 0;
          if (actual > 0 && actual < sz && Date.now() - tOrd0 > 4000) { const p0 = lPos.get(tokenId); if (p0) p0.n = actual; remaining = Math.min(remaining, actual); continue; }
          await sleep(150); // токены после покупки приходят на счёт не сразу
        } else if (/minimum|min size|lower than|too small|below/i.test(lastErr)) {
          minErr = true;
          if (b.topup && !toppedUp) { // «пыль»: остаток меньше минимума — докупаем недостающее и продаём всё одним ордером
            toppedUp = true;
            const ask3 = d.bestC(tokenId).ba;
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
              await sleep(2500);
              continue;
            }
          }
          break;
        } else if (/no orders|not.*match|fully filled|liquidity|не исполнилось/i.test(lastErr)) {
          await sleep(80);
        } else break;
      }
    }
    if (sold > 0) {
      lastOrdMs = lastMktMs = Date.now() - tOrd0;
      const left = remaining >= 0.01 ? ` · ОСТАЛОСЬ ${remaining.toFixed(2)} (${lastErr || "не хватило ликвидности"}) — нажми Д ещё раз` : "";
      return { ok: true, msg: `Продано ${tok} ${sold.toFixed(2)} @ ${(usd / sold * 100).toFixed(1)}¢${left}`, fill: { px: usd / sold * 100, n: sold } };
    }
    throw new Error("продажа не прошла: " + lastErr + (minErr && !b.topup ? " · остаток меньше минимума биржи: нажми Shift+Д — докупит до минимума и продаст" : ""));
  }

  // ── «вход лимиткой в спред»: стоим лучшим бидом и переставляемся, пока не нальют ──
  function chaseEnd(c: Chase, kind: string, why: string): void {
    chases.delete(c.tokenId);
    pushEv(kind, `В спред ${c.tok}: ${why} · налито ${(c.done + (c.o?.matched ?? 0)).toFixed(2)} из ${c.n}, перестановок ${c.moves}`);
  }
  /** Лучший чужой бид в центах (свою заявку не считаем, иначе будем перебивать сами себя). */
  function otherBid(c: Chase): number | null {
    let best: number | null = null;
    for (const [k, v] of d.bids(c.tokenId) ?? []) {
      const q = Math.floor(k / 10);
      const own = c.o && c.o.q === q ? c.o.sz - c.o.matched : 0;
      if (v - own > 0.5 && (best === null || q > best)) best = q;
    }
    return best;
  }
  async function chaseStep(c: Chase): Promise<void> {
    if (c.busy || !chases.has(c.tokenId)) return;
    if (d.isBad(c.tokenId)) return;
    const mk = d.bySlug(c.slug);
    const stop = c.dead || !armed || !mk || mk.closeMs <= Date.now();
    const ask = d.bestC(c.tokenId).ba, bid = otherBid(c);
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
      c.o = { id: r.orderId, slug: c.slug, tokenId: c.tokenId, tok: c.tok, key: c.key, side: "BUY", q: target, sz: left, matched: 0, closeMs: mk!.closeMs, fails: 0 };
      lOrders.push(c.o); c.moves++; c.fails = 0;
    } catch (e) {
      c.last = Date.now();
      if (++c.fails >= 3) chaseEnd(c, "err", `остановился: ${(e as Error).message.slice(0, 90)}. ПРОВЕРЬ лимитки`);
    } finally { c.busy = false; }
  }
  function checkChases(): void { for (const c of chases.values()) void chaseStep(c); }
  function startChase(b: any): any {
    if (!clobSvc) throw new Error("реал не включён");
    if (!armed) throw new Error("реал выключен — нажми кнопку РЕАЛ");
    const mk = d.mkOf(String(b.key ?? ""), String(b.slug ?? ""));
    if (!mk || mk.closeMs <= Date.now()) throw new Error("окно закрыто или не найдено");
    const tok: "Up" | "Down" = b.tok === "Down" ? "Down" : "Up";
    const tokenId = tok === "Up" ? mk.up : mk.dn;
    const n = Math.floor(Number(b.n)), add = Math.round(Number(b.cap) || 0);
    if (!(n >= 1) || n > 5000) throw new Error("плохой объём");
    const ask = d.bestC(tokenId).ba;
    if (ask === null) throw new Error("нет аска в стакане");
    if (n * ask / 100 > MAX_USD) throw new Error(`лимит ордера $${MAX_USD}`);
    const old = chases.get(tokenId);
    if (old && !old.dead) throw new Error("уже набираю на этой стороне (пробел — снять)");
    if (old) throw new Error("прошлый набор ещё снимается, нажми ещё раз");
    chases.set(tokenId, { slug: mk.slug, key: mk.key, tok, tokenId, n, done: 0, cap: add > 0 ? Math.min(99, ask + add) : 0, o: null, busy: false, dead: false, fails: 0, last: 0, moves: 0 });
    checkChases();
    return { ok: true, msg: `Набираю ${tok} ${n} шт в спред` };
  }
  function chaseKill(b: any, q: number | null): number {
    const mk = d.mkOf(String(b.key ?? ""), String(b.slug ?? ""));
    let k = 0;
    for (const c of chases.values()) if (mk && c.slug === mk.slug && (!b.tok || c.tok === b.tok) && (q === null || c.o?.q === q)) { c.dead = true; k++; }
    return k;
  }

  async function liveCancel(b: any): Promise<any> {
    if (!clobSvc) throw new Error("реал не включён");
    const q = b.q === undefined ? null : Math.round(Number(b.q));
    const mkc = d.mkOf(String(b.key ?? ""), String(b.slug ?? ""));
    const killed = chaseKill(b, q);
    const sel = lOrders.filter((o) => mkc && o.slug === mkc.slug && (!b.tok || o.tok === b.tok) && (q === null || o.q === q));
    const pr = lPend.filter((o) => mkc && o.slug === mkc.slug && (!b.tok || o.tok === b.tok) && (q === null || o.q === q));
    for (const o of pr) lPend.splice(lPend.indexOf(o), 1);
    if (!sel.length) return { ok: true, count: pr.length + killed };
    try { await clobSvc.cancelOrders(sel.map((o) => o.id)); } catch (e) { if (!/not found|cancel|matched|no order|does not exist/i.test((e as Error).message)) throw new Error("не отменилось: " + (e as Error).message); }
    for (const o of sel) { const i = lOrders.indexOf(o); if (i >= 0) lOrders.splice(i, 1); }
    void reconcile(sel); // ответ сразу, исполнения досчитываем в фоне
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
      } catch { if (++o.fails >= 20) { const i = lOrders.indexOf(o); if (i >= 0) lOrders.splice(i, 1); } }
    }));
  }
  let reconciling = false;
  setInterval(() => {
    if (armed && Date.now() - lastPoll > 60_000) { armed = false; lPend.length = 0; console.log("[v23] РЕАЛ выключен: от страницы нет сигнала 60 с (закрыта/уснула вкладка/нет сети)"); }
    if (clobSvc && lOrders.length) {
      for (const o of [...lOrders]) if (Date.now() > o.closeMs + 30_000) { const i = lOrders.indexOf(o); if (i >= 0) lOrders.splice(i, 1); }
      if (!reconciling) { reconciling = true; void reconcile([...lOrders]).finally(() => { reconciling = false; }); }
    }
  }, 2000);

  // ── отложки: когда ask дойдёт до цены — покупка по рынку ──
  async function livePend(b: any): Promise<any> {
    if (!clobSvc) throw new Error("реал не включён");
    if (!armed) throw new Error("реал выключен — нажми кнопку РЕАЛ");
    const mk = d.mkOf(String(b.key ?? ""), String(b.slug ?? ""));
    if (!mk) throw new Error("рынок не найден");
    if (mk.closeMs <= Date.now()) throw new Error("окно уже закрыто");
    const tok: "Up" | "Down" = b.tok === "Down" ? "Down" : "Up";
    const tokenId = tok === "Up" ? mk.up : mk.dn;
    const q = Math.round(Number(b.q)), n = Math.floor(Number(b.n));
    if (!(q >= 1 && q <= 99)) throw new Error("плохая цена");
    if (!(n >= 1) || n > 5000) throw new Error("плохой объём");
    if (n * (q + 3) / 100 > MAX_USD) throw new Error(`лимит ордера $${MAX_USD}: ${n} шт × ${q}¢ — уменьши объём`);
    const ex = lPend.findIndex((o) => o.slug === mk.slug && o.tok === tok && o.q === q);
    if (ex >= 0) { lPend.splice(ex, 1); return { ok: true, removed: true }; }
    const ask = d.bestC(tokenId).ba;
    lPend.push({ id: ++pendSeq, slug: mk.slug, key: mk.key, tok, tokenId, q, n, dir: ask !== null && q > ask ? "up" : "down" });
    return { ok: true, removed: false };
  }
  setInterval(() => {
    if (!clobSvc || !armed || lPend.length === 0) return;
    for (const o of [...lPend]) {
      const mk = d.bySlug(o.slug);
      const drop = (): void => { const i = lPend.indexOf(o); if (i >= 0) lPend.splice(i, 1); };
      if (!mk || mk.closeMs <= Date.now()) { drop(); continue; }
      if (d.isBad(o.tokenId)) continue;
      const ask = d.bestC(o.tokenId).ba;
      if (ask === null) continue;
      if (!(o.dir === "down" ? ask <= o.q : ask >= o.q)) continue;
      drop();
      runTok(o.tokenId, () => liveOrder({ key: o.key, slug: o.slug, tok: o.tok, side: "BUY", kind: "mkt", n: o.n }))
        .then((r: any) => pushEv("in", `ОТЛОЖКА сработала (${o.q}¢): ${r.msg}`))
        .catch((e: Error) => pushEv("err", `Отложка ${o.q}¢ не купила: ${e.message}`));
    }
  }, 100);

  // ── тейк-профит / стоп-лосс ──
  async function liveTpsl(b: any): Promise<any> {
    if (!clobSvc) throw new Error("реал не включён");
    if (!armed) throw new Error("реал выключен — нажми кнопку РЕАЛ");
    const mk = d.mkOf(String(b.key ?? ""), String(b.slug ?? ""));
    if (!mk) throw new Error("рынок не найден");
    const tok: "Up" | "Down" = b.tok === "Down" ? "Down" : "Up";
    const tokenId = tok === "Up" ? mk.up : mk.dn;
    const p = lPos.get(tokenId);
    if (!p || p.n < 0.01) throw new Error("нет позиции — тейк/стоп ставится на открытую покупку");
    const kind = b.kind === "sl" ? "sl" : "tp";
    const q = b.q === null || b.q === undefined ? null : Math.round(Number(b.q));
    if (q !== null && !(q >= 1 && q <= 99)) throw new Error("плохая цена");
    const bidT = d.bestC(tokenId).bb;
    if (q !== null && bidT !== null && kind === "tp" && q <= bidT) throw new Error("тейк должен быть выше текущего bid " + bidT + "¢");
    if (q !== null && bidT !== null && kind === "sl" && q >= bidT) throw new Error("стоп должен быть ниже текущего bid " + bidT + "¢ (цена уже ушла)");
    const t = lTrig.get(tokenId) ?? { tp: null, sl: null, tok, key: mk.key, slug: mk.slug };
    t[kind] = q;
    if (t.tp === null && t.sl === null) lTrig.delete(tokenId); else lTrig.set(tokenId, t);
    return { ok: true };
  }
  function checkTriggers(): void {
    if (!clobSvc || !armed || lTrig.size === 0) return;
    for (const [tokenId, t] of [...lTrig]) {
      const p = lPos.get(tokenId);
      if (!p || p.n <= 0) { lTrig.delete(tokenId); continue; }
      const bid = d.bestC(tokenId).bb;
      if (bid === null || d.isBad(tokenId)) continue;
      const hit = t.tp !== null && bid >= t.tp ? "tp" : (t.sl !== null && bid <= t.sl ? "sl" : null);
      if (!hit || exiting.has(tokenId)) continue;
      lTrig.delete(tokenId);
      exiting.add(tokenId);
      liveOrder({ key: t.key, slug: t.slug, tok: t.tok, side: "SELL", kind: "mkt", n: p.n, exit: true }) // exit: сначала снимет лимитки, чтобы акции не были заняты
        .finally(() => exiting.delete(tokenId))
        .then((r: any) => { pushEv(hit, `${hit === "tp" ? "ТЕЙК-ПРОФИТ" : "СТОП-ЛОСС"} сработал: ${r.msg}`); })
        .catch((e: Error) => {
          pushEv("err", `${hit === "tp" ? "Тейк" : "Стоп"} не сработал: ${e.message}`);
          const mk = d.bySlug(t.slug);
          if (mk && mk.closeMs > Date.now()) setTimeout(() => { if (!lTrig.has(tokenId)) lTrig.set(tokenId, t); }, 200); // пробуем снова
        });
    }
  }
  /** Вызывается на каждое обновление стакана и по таймеру-подстраховке. */
  function onBook(): void { checkTriggers(); checkChases(); }
  setInterval(onBook, 100);

  /** Сообщение от страницы. Возвращает ответ. */
  async function handle(type: string, b: any): Promise<any> {
    lastPoll = Date.now();
    if (type === "arm") {
      if (!clobSvc) return { ok: false, err: "реал не включён: " + liveErr };
      armed = !!b.on; if (!armed) lPend.length = 0;
      console.log(`[v23] РЕАЛ ${armed ? "ВКЛЮЧЁН" : "выключен"} кнопкой`);
      return { ok: true, armed };
    }
    const mkx = d.mkOf(String(b.key ?? ""), String(b.slug ?? ""));
    if (mkx) warm(mkx);
    const job = (): Promise<any> => (type === "order" ? liveOrder(b) : type === "tpsl" ? liveTpsl(b) : type === "pend" ? livePend(b) : liveCancel(b));
    try {
      if (type === "order" && b.kind === "chase") return startChase(b);
      if (type === "order" && b.kind === "lim" && b.side === "BUY") { const q = job(); inflight.add(q); const done = (): void => { inflight.delete(q); }; q.then(done, done); return await q; } // не ждёт очереди
      if (type === "order" && b.exit) {
        const id = tokKeyOf(b);
        if (exiting.has(id)) return { ok: false, err: "выход уже идёт, жди" };
        exiting.add(id);
        const p = runTok(id, job); const done = (): void => { exiting.delete(id); }; p.then(done, done);
        return await p;
      }
      if (type === "cancel") return await Promise.allSettled([...inflight]).then(job);
      return await runTok(tokKeyOf(b), job); // по одному токену — по очереди, Up и Down параллельно
    } catch (e) { console.log("[v23] реал: отказ:", (e as Error).message); return { ok: false, err: (e as Error).message }; }
  }

  return { init, handle, liveFor, histOut, onBook, touch: (): void => { lastPoll = Date.now(); }, warm, isArmed: (): boolean => armed };
}
