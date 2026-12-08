/**
 * «Терминал Polymarket»: живой стакан (все цены) + лента сделок + сделки по уровням цены, как в TigerTrade/ATAS, но по рынкам Polymarket.
 * Отдельный сервер — НИЧЕГО не покупает и не трогает торгового бота.
 *
 * Запуск вместо бота (Railway → Settings → Deploy → Custom Start Command):   npx tsx src/domTerminal.ts
 * Вернуть бота: поставить прежнюю команду запуска (в package.json она называется "start").
 *
 * Переменные (необязательно):
 *   PORT       — порт (Railway задаёт сам)
 *   DOM_TOKEN  — если задать, страница открывается только по ссылке  https://<домен>/?t=<DOM_TOKEN>
 *   DOM_MOCK=1 — тестовый режим с выдуманными данными (для проверки внешнего вида без Polymarket)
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
      const m: CryptoUpDownMarket = { coin: c.name, eventSlug: `mock-${c.short}-${w}-${openMs}`, title: `${c.name} Up or Down (тест) ${new Date(openMs).toISOString().slice(11, 16)} UTC`, windowMinutes: w, closeTimeMs: openMs + step, upTokenId: `mock-${c.short}-${w}-up`, downTokenId: `mock-${c.short}-${w}-down` };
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

// ───────────────────────── стакан ─────────────────────────
type Lvl = [number, number];
interface Book { bids: Lvl[]; asks: Lvl[]; at: number }
const bookCache = new Map<string, Book>();

async function fetchBook(tokenId: string): Promise<Book | null> {
  const c = bookCache.get(tokenId);
  if (c && Date.now() - c.at < 700) return c;
  try {
    const r = await fetch(`${CLOB_HOST}/book?token_id=${tokenId}`, { signal: AbortSignal.timeout(4000) });
    if (!r.ok) return c ?? null;
    const ob: any = await r.json();
    const conv = (arr: any[]): Lvl[] => {
      const out: Lvl[] = [];
      for (const o of arr ?? []) {
        const px = Number(o.price), sz = Number(o.size);
        if (Number.isFinite(px) && Number.isFinite(sz) && sz > 0) out.push([px, sz]);
      }
      return out;
    };
    const b: Book = { bids: conv(ob.bids).sort((a, z) => z[0] - a[0]), asks: conv(ob.asks).sort((a, z) => a[0] - z[0]), at: Date.now() };
    bookCache.set(tokenId, b);
    return b;
  } catch {
    return c ?? null;
  }
}

// ───────────────────────── лента сделок (WebSocket Polymarket) ─────────────────────────
interface Trade { t: number; px: number; sz: number; side: "BUY" | "SELL"; tokenId: string }
const trades = new Map<string, Trade[]>();
let ws: WebSocket | null = null;
let wsTokens = "";
let wsOpen = false;
let wsLastEvent = 0;
let wsTimer: NodeJS.Timeout | null = null;
let wsPing: NodeJS.Timeout | null = null;

function pushTrade(tr: Trade): void {
  let a = trades.get(tr.tokenId);
  if (!a) { a = []; trades.set(tr.tokenId, a); }
  a.push(tr);
  if (a.length > 600) a.splice(0, a.length - 600);
}

function handleWsMessage(raw: string): void {
  if (raw === "PONG") return;
  let j: any;
  try { j = JSON.parse(raw); } catch { return; }
  const arr = Array.isArray(j) ? j : [j];
  for (const ev of arr) {
    if (ev?.event_type !== "last_trade_price") continue;
    const px = Number(ev.price), sz = Number(ev.size);
    if (!(px > 0) || !(sz > 0) || !ev.asset_id) continue;
    let t = Number(ev.timestamp);
    if (!(t > 1e11)) t = Date.now(); // секунды/пусто → сейчас
    wsLastEvent = Date.now();
    pushTrade({ t, px, sz, side: String(ev.side).toUpperCase() === "SELL" ? "SELL" : "BUY", tokenId: String(ev.asset_id) });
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
    console.log(`[dom] лента Polymarket подключена (${toks.length} токенов)`);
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

// ───────────────────────── тестовые данные ─────────────────────────
const mockMid = new Map<string, number>();
function mockBook(tokenId: string): Book {
  let mid = mockMid.get(tokenId) ?? 0.4 + Math.random() * 0.3;
  mid = Math.min(0.95, Math.max(0.05, mid + (Math.random() - 0.5) * 0.02));
  mockMid.set(tokenId, mid);
  const bids: Lvl[] = [], asks: Lvl[] = [];
  const b0 = Math.round(mid * 100) / 100;
  for (let i = 0; i < 40; i++) {
    const pb = Math.round((b0 - i * 0.01) * 100) / 100;
    if (pb >= 0.01) bids.push([pb, Math.round(20 + Math.random() * 400 * (i % 7 === 3 ? 4 : 1))]);
    const pa = Math.round((b0 + 0.01 + i * 0.01) * 100) / 100;
    if (pa <= 0.99) asks.push([pa, Math.round(20 + Math.random() * 400 * (i % 9 === 5 ? 4 : 1))]);
  }
  return { bids, asks, at: Date.now() };
}
function mockTrades(): void {
  for (const mk of markets.values()) for (const tok of [mk.m.upTokenId, mk.m.downTokenId]) {
    if (Math.random() < 0.5) {
      const mid = mockMid.get(tok) ?? 0.5;
      pushTrade({ t: Date.now(), px: Math.round((mid + (Math.random() - 0.5) * 0.04) * 100) / 100, sz: Math.round(5 + Math.random() * Math.random() * 600), side: Math.random() < 0.5 ? "BUY" : "SELL", tokenId: tok });
    }
  }
}

// ───────────────────────── API ─────────────────────────
async function stateFor(key: string): Promise<any> {
  const mk = markets.get(key);
  if (!mk) return { ok: false, error: "рынок не найден (ещё грузится или такого окна сейчас нет)" };
  const up = mk.m.upTokenId, down = mk.m.downTokenId;
  const [bu, bd, bin] = await Promise.all([
    MOCK ? Promise.resolve(mockBook(up)) : fetchBook(up),
    MOCK ? Promise.resolve(mockBook(down)) : fetchBook(down),
    binanceFor(mk.short, mk.w, mk.openMs),
  ]);
  const tr: any[] = [];
  for (const [tok, nm] of [[up, "Up"], [down, "Down"]] as const) {
    for (const t of trades.get(tok) ?? []) if (t.t >= mk.openMs - 5000) tr.push({ t: t.t, tok: nm, side: t.side, px: t.px, sz: t.sz });
  }
  tr.sort((a, b) => b.t - a.t);
  return {
    ok: true,
    now: Date.now(),
    market: { title: mk.m.title, coin: mk.short, w: mk.w, openMs: mk.openMs, closeMs: mk.m.closeTimeMs },
    books: { up: bu ? { bids: bu.bids, asks: bu.asks } : null, down: bd ? { bids: bd.bids, asks: bd.asks } : null },
    trades: tr.slice(0, 400),
    bin,
    feed: { ws: MOCK ? true : wsOpen, lastEventSec: wsLastEvent ? Math.round((Date.now() - wsLastEvent) / 1000) : null },
  };
}

function listMarkets(): any[] {
  return [...markets.values()].map((m) => ({ key: m.key, coin: m.short, w: m.w, closeMs: m.m.closeTimeMs }));
}

// ───────────────────────── страница ─────────────────────────
const PAGE = String.raw`<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Терминал Polymarket</title>
<style>
:root{--bg:#0b1016;--panel:#10161d;--line:#1d2733;--tx:#d6dde6;--mut:#6f7c8b;--g:#24c87d;--r:#f05064;--y:#e0b341;--acc:#3f8fe8}
:root.light{--bg:#eef1f5;--panel:#fff;--line:#d9e0e8;--tx:#1b2430;--mut:#7a8794;--g:#0d8a52;--r:#c0283f;--y:#a87800;--acc:#1a6fd0}
*{box-sizing:border-box}html,body{margin:0;background:var(--bg);color:var(--tx);font:12px/1.35 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
body{padding:8px 12px}
.top{display:flex;flex-wrap:wrap;gap:6px 10px;align-items:center;margin-bottom:6px}
.btn{background:var(--panel);border:1px solid var(--line);color:var(--tx);padding:4px 10px;border-radius:5px;cursor:pointer;font:inherit}
.btn.on{background:var(--acc);border-color:var(--acc);color:#fff}
.sp{flex:1}.mut{color:var(--mut)}.up{color:var(--g)}.dn{color:var(--r)}
.head{display:flex;flex-wrap:wrap;gap:4px 18px;align-items:baseline;margin-bottom:6px;padding:6px 10px;background:var(--panel);border:1px solid var(--line);border-radius:6px}
.head b{font-size:14px}
.grid{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr) 300px;gap:8px;align-items:start}
@media (max-width:1150px){.grid{grid-template-columns:minmax(0,1fr) minmax(0,1fr)}.tape{grid-column:1 / -1}}
@media (max-width:760px){.grid{grid-template-columns:minmax(0,1fr)}}
.box{background:var(--panel);border:1px solid var(--line);border-radius:6px;overflow:hidden}
.box h3{margin:0;padding:5px 10px;font-size:12px;border-bottom:1px solid var(--line);display:flex;justify-content:space-between;gap:8px}
canvas{display:block;width:100%}
.tapebox{height:calc(100vh - 150px);min-height:300px;overflow:auto}
.tr{display:flex;gap:6px;align-items:center;padding:2px 8px;border-bottom:1px solid var(--line)}
.tr .t{color:var(--mut);width:58px}.tr .px{width:34px;text-align:right}.tr .sz{width:54px;text-align:right}.tr .usd{width:50px;text-align:right}
.chip{display:inline-block;border-radius:8px;font-size:10px;width:38px;text-align:center}
.chip.Up{background:rgba(36,200,125,.18);color:var(--g)}.chip.Down{background:rgba(240,80,100,.18);color:var(--r)}
.buy{color:var(--g)}.sell{color:var(--r)}
.big1{background:rgba(224,179,65,.10)}.big2{background:rgba(224,179,65,.22);font-weight:700}
.note{padding:6px 10px;color:var(--mut);font-size:11px}
</style></head><body>
<div class="top">
  <span id="coins"></span><span id="wins"></span>
  <span class="sp"></span><span class="mut" id="stat"></span>
  <button class="btn" id="theme">☾/☀</button>
</div>
<div class="head" id="head">Загрузка…</div>
<div class="grid">
  <div class="box"><h3><span class="up">▲ UP</span><span class="mut" id="upsum"></span></h3><canvas id="cUp"></canvas></div>
  <div class="box"><h3><span class="dn">▼ DOWN</span><span class="mut" id="dnsum"></span></h3><canvas id="cDn"></canvas></div>
  <div class="box tape"><h3><span>Лента сделок</span><span class="mut" id="tapesum"></span></h3><div class="tapebox" id="tape"></div></div>
</div>
<div class="note">Как в терминале: сверху заявки на продажу (красные), снизу на покупку (зелёные), между ними спред. Слева от цен летят сделки шариками: зелёный — купили по рынку, красный — продали; размер шарика = объём в $. Цены без заявок остаются пустыми.</div>
<script>
var COINS=["BTC","ETH","SOL","XRP","DOGE"],coin="BTC",win=5;
var RH=17,LADW=178,PRW=46,WINMS=90000;
var qs=new URLSearchParams(location.search),tk=qs.get("t")||"";
var S=null,skew=0;
var views={Up:{c:document.getElementById("cUp"),hi:null,key:""},Down:{c:document.getElementById("cDn"),hi:null,key:""}};
try{var sv=JSON.parse(localStorage.getItem("domSel")||"{}");if(sv.coin)coin=sv.coin;if(sv.win)win=sv.win;if(sv.light)document.documentElement.classList.add("light")}catch(e){}
function esc(s){return String(s).replace(/[&<>]/g,function(c){return{"&":"&amp;","<":"&lt;",">":"&gt;"}[c]})}
function save(){try{localStorage.setItem("domSel",JSON.stringify({coin:coin,win:win,light:document.documentElement.classList.contains("light")}))}catch(e){}}
function btn(label,on,fn){var b=document.createElement("button");b.className="btn"+(on?" on":"");b.textContent=label;b.onclick=fn;return b}
function drawBtns(){var c=document.getElementById("coins");c.innerHTML="";COINS.forEach(function(x){c.appendChild(btn(x,x===coin,function(){coin=x;views.Up.hi=null;views.Down.hi=null;save();drawBtns();tick()}))});
 var w=document.getElementById("wins");w.innerHTML="";[5,15].forEach(function(x){w.appendChild(btn(x+"м",x===win,function(){win=x;views.Up.hi=null;views.Down.hi=null;save();drawBtns();tick()}))})}
document.getElementById("theme").onclick=function(){document.documentElement.classList.toggle("light");save()};
function fmt(n,d){return Number(n).toFixed(d)}
function k(n){n=Number(n);return n>=1000?(n/1000).toFixed(1)+"K":n.toFixed(n<10?1:0)}
function cents(p){return Math.round(p*100)}
function hms(t){var d=new Date(t);return String(d.getHours()).padStart(2,"0")+":"+String(d.getMinutes()).padStart(2,"0")+":"+String(d.getSeconds()).padStart(2,"0")}
function cols(){var l=document.documentElement.classList.contains("light");
 return l?{bg:"#ffffff",alt:"#f6f8fa",grid:"#e3e8ee",tx:"#1b2430",mut:"#8a96a3",ask:"#f4c2cb",bid:"#bfe7d2",askT:"#8f1c2e",bidT:"#0b5d38",buy:"13,138,82",sell:"192,40,63",sp:"#a87800"}
   :{bg:"#10161d",alt:"#121a22",grid:"#1c2733",tx:"#d6dde6",mut:"#6f7c8b",ask:"#5a2330",bid:"#17432f",askT:"#ff9aa9",bidT:"#74e6ad",buy:"36,200,125",sell:"240,80,100",sp:"#e0b341"}}
function draw(tok){
  var v=views[tok],c=v.c;if(!S||!S.books)return;
  var book=tok==="Up"?S.books.up:S.books.down;
  var W=c.parentNode.clientWidth,avail=Math.max(380,window.innerHeight-205),rows=Math.max(15,Math.floor(avail/RH)),H=rows*RH,dpr=window.devicePixelRatio||1;
  if(c.width!==Math.round(W*dpr)||c.height!==Math.round(H*dpr)){c.width=Math.round(W*dpr);c.height=Math.round(H*dpr);c.style.height=H+"px"}
  var ctx=c.getContext("2d");ctx.setTransform(dpr,0,0,dpr,0,0);
  var C=cols();ctx.fillStyle=C.bg;ctx.fillRect(0,0,W,H);
  if(!book){ctx.fillStyle=C.mut;ctx.font="12px monospace";ctx.fillText("нет данных стакана",10,20);return}
  var bid={},ask={},i,mx=1;
  book.bids.forEach(function(l){var q=cents(l[0]);bid[q]=(bid[q]||0)+l[1]});
  book.asks.forEach(function(l){var q=cents(l[0]);ask[q]=(ask[q]||0)+l[1]});
  var bb=book.bids.length?cents(book.bids[0][0]):0,ba=book.asks.length?cents(book.asks[0][0]):100;
  var mid=(bb+ba)/2;
  if(v.hi===null||mid>v.hi-rows*0.3||mid<v.hi-rows*0.7){v.hi=Math.round(mid+rows/2)}
  var hi=Math.min(99,Math.max(rows,v.hi));v.hi=hi;var lo=hi-rows+1;
  for(i=lo;i<=hi;i++){mx=Math.max(mx,bid[i]||0,ask[i]||0)}
  var bubW=W-LADW,px0=bubW,vx0=bubW+PRW,vw=LADW-PRW-4;
  var now=Date.now()+skew;
  ctx.font="11px ui-monospace,Menlo,Consolas,monospace";ctx.textBaseline="middle";
  for(i=0;i<rows;i++){
    var q=hi-i,y=i*RH;
    if(q%5===0){ctx.fillStyle=C.grid;ctx.fillRect(0,y+RH-1,W,1)}else if(i%2){ctx.fillStyle=C.alt;ctx.fillRect(0,y,W,RH)}
    ctx.fillStyle=C.mut;ctx.textAlign="right";ctx.fillText(String(q),px0+PRW-6,y+RH/2);
    var isAsk=ask[q]>0&&q>=ba,isBid=bid[q]>0&&q<=bb;
    if(isAsk||isBid){var s2=isAsk?ask[q]:bid[q],bw=Math.max(2,s2/mx*vw);
      ctx.fillStyle=isAsk?C.ask:C.bid;ctx.fillRect(vx0,y+1,bw,RH-2);
      ctx.fillStyle=isAsk?C.askT:C.bidT;ctx.textAlign="left";ctx.fillText(k(s2),vx0+4,y+RH/2)}
    if(q===ba||q===bb){ctx.fillStyle=C.tx;ctx.textAlign="right";ctx.fillText(String(q),px0+PRW-6,y+RH/2)}
  }
  var ys=(hi-ba)*RH+RH,yb=(hi-bb)*RH;ctx.fillStyle=C.sp;ctx.globalAlpha=.55;ctx.fillRect(0,ys-0.5,W,1);if(yb>ys){ctx.fillRect(0,yb-0.5,W,1)}ctx.globalAlpha=1;
  ctx.fillStyle=C.grid;ctx.fillRect(px0,0,1,H);
  for(var tt=15;tt<WINMS/1000;tt+=15){var gx=bubW-tt*1000/WINMS*bubW;ctx.fillStyle=C.grid;ctx.fillRect(gx,0,1,H);ctx.fillStyle=C.mut;ctx.textAlign="left";ctx.fillText("-"+tt+"с",gx+3,H-7)}
  S.trades.forEach(function(t){
    if(t.tok!==tok)return;var age=now-t.t;if(age<0)age=0;if(age>WINMS)return;
    var q=cents(t.px);if(q<lo||q>hi)return;
    var u=t.px*t.sz,r=Math.min(RH*0.95,Math.max(3,2.5+Math.sqrt(u)*0.75)),x=bubW-age/WINMS*bubW,y=(hi-q)*RH+RH/2,col=t.side==="BUY"?C.buy:C.sell,al=1-0.7*age/WINMS;
    ctx.beginPath();ctx.arc(x,y,r,0,6.2832);ctx.fillStyle="rgba("+col+","+(0.55*al)+")";ctx.fill();ctx.lineWidth=1;ctx.strokeStyle="rgba("+col+","+al+")";ctx.stroke();
    if(r>=9){ctx.fillStyle="rgba(255,255,255,"+al+")";ctx.textAlign="center";ctx.fillText(k(u),x,y+0.5)}
  });
  document.getElementById(tok==="Up"?"upsum":"dnsum").textContent="bid "+bb+" · ask "+ba+" · спред "+(ba-bb)+"¢";
}
function frame(){draw("Up");draw("Down");setTimeout(function(){requestAnimationFrame(frame)},60)}
function tick(){
  fetch("/api/state?key="+coin+"|"+win+"&t="+encodeURIComponent(tk)).then(function(r){return r.json()}).then(function(s){
    if(!s.ok){document.getElementById("head").textContent=s.error||"нет данных";return}
    S=s;skew=s.now-Date.now();
    var m=s.market,left=Math.max(0,Math.round((m.closeMs-s.now)/1000));
    var pct=(s.bin&&s.bin.px&&s.bin.open)?(s.bin.px/s.bin.open-1)*100:null;
    document.getElementById("head").innerHTML='<b>'+esc(m.title)+'</b>'+
      '<span>до конца <b>'+Math.floor(left/60)+':'+String(left%60).padStart(2,"0")+'</b></span>'+
      '<span>Binance '+esc(m.coin)+' <b>'+(s.bin&&s.bin.px?fmt(s.bin.px,s.bin.px<10?4:2):'—')+'</b>'+(pct===null?'':' <b class="'+(pct>=0?'up':'dn')+'">'+(pct>=0?'+':'')+fmt(pct,3)+'%</b> <span class="mut">от открытия окна</span>')+'</span>';
    var key=coin+"|"+win+"|"+m.openMs;if(views.Up.key!==key){views.Up.key=key;views.Up.hi=null;views.Down.hi=null}
    var now=s.now,v={Up:[0,0],Down:[0,0]};
    s.trades.forEach(function(t){if(now-t.t<=60000){v[t.tok][t.side==="BUY"?0:1]+=t.px*t.sz}});
    document.getElementById("tapesum").textContent="60с: Up В $"+k(v.Up[0])+" П $"+k(v.Up[1])+" · Down В $"+k(v.Down[0])+" П $"+k(v.Down[1]);
    var th="";s.trades.slice(0,160).forEach(function(t){var u=t.px*t.sz,bg=u>=100?"big2":(u>=25?"big1":"");
      th+='<div class="tr '+bg+'"><span class="t">'+hms(t.t)+'</span><span class="chip '+t.tok+'">'+t.tok+'</span><span class="'+(t.side==="BUY"?"buy":"sell")+'">'+(t.side==="BUY"?"КУП":"ПРОД")+'</span><span class="px">'+cents(t.px)+'¢</span><span class="sz">'+k(t.sz)+'</span><span class="usd">$'+k(u)+'</span></div>'});
    document.getElementById("tape").innerHTML=th||'<div class="note">Сделок в этом окне пока нет'+((s.feed&&!s.feed.ws)?' (лента Polymarket не подключена)':'')+'</div>';
    document.getElementById("stat").textContent="лента Polymarket: "+((s.feed&&s.feed.ws)?"подключена"+(s.feed.lastEventSec!==null?" ("+s.feed.lastEventSec+"с назад)":""):"нет связи");
  }).catch(function(){document.getElementById("stat").textContent="нет связи с сервером"});
}
drawBtns();tick();setInterval(tick,1000);frame();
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
      res.end(JSON.stringify(listMarkets()));
      return;
    }
    if (url.pathname === "/api/state") {
      const s = await stateFor(url.searchParams.get("key") ?? "BTC|5");
      res.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" });
      res.end(JSON.stringify(s));
      return;
    }
    res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" });
    res.end(PAGE);
  } catch (e) {
    res.writeHead(500, { "content-type": "text/plain; charset=utf-8" });
    res.end("ошибка: " + (e as Error).message);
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
setInterval(() => { void refreshMarkets().then(connectWs); }, 10_000);
if (MOCK) setInterval(mockTrades, 700);
