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
