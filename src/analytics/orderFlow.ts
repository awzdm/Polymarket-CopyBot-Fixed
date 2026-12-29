export type FlowSide = "BUY" | "SELL";
export interface FlowTrade {
  at: number;
  price: number;
  size: number;
  side: FlowSide;
}
export interface FlowLevel {
  price: number;
  size: number;
}
export interface FlowBook {
  bids: FlowLevel[];
  asks: FlowLevel[];
}
export interface OrderFlowSnapshot {
  at: number;
  spread: number | null;
  mid: number | null;
  bidDepth: number;
  askDepth: number;
  imbalance: number;
  delta60s: number;
  delta5m: number;
  cvd60s: number;
  cvd5m: number;
  largeTrades60s: number;
  largeBuyUsd60s: number;
  largeSellUsd60s: number;
  pulledBidUsd: number;
  pulledAskUsd: number;
  bidDepthDelta10s: number;
  askDepthDelta10s: number;
  bidDepthDelta30s: number;
  askDepthDelta30s: number;
  bidDepthDelta60s: number;
  askDepthDelta60s: number;
  historySamples: number;
  pressure: number;
}

const clamp = (n: number, lo: number, hi: number): number => Math.max(lo, Math.min(hi, n));
const usd = (levels: FlowLevel[]): number => levels.reduce((sum, l) => sum + l.price * l.size, 0);

/**
 * Per-token order-flow analytics. This is observational only: none of its
 * outputs are used to place, size, or cancel orders.
 */
export class OrderFlowTracker {
  private readonly tape = new Map<string, FlowTrade[]>();
  private readonly books = new Map<string, { bids: FlowLevel[]; asks: FlowLevel[]; at: number; signature: string }>();
  private readonly pulled = new Map<string, { bidUsd: number; askUsd: number; at: number }>();
  private readonly depthHistory = new Map<string, Array<{ at: number; bidUsd: number; askUsd: number }>>();
  private readonly bookHistory = new Map<string, Array<{ at: number; bids: FlowLevel[]; asks: FlowLevel[] }>>();

  private readonly largeTradeUsd: number;
  private readonly maxTrades: number;
  private readonly retentionMs: number;

  constructor(largeTradeUsd = 500, maxTrades = 6000, retentionMs = 10 * 60_000) {
    this.largeTradeUsd = largeTradeUsd;
    this.maxTrades = maxTrades;
    this.retentionMs = retentionMs;
  }

  ingest(tokenId: string, trade: FlowTrade): void {
    if (!tokenId || !Number.isFinite(trade.price) || !Number.isFinite(trade.size) ||
        trade.price <= 0 || trade.size <= 0) return;
    const list = this.tape.get(tokenId) ?? [];
    list.push(trade);
    const cutoff = trade.at - this.retentionMs;
    while (list.length > this.maxTrades || (list.length && list[0].at < cutoff)) list.shift();
    this.tape.set(tokenId, list);
  }

  updateBook(tokenId: string, book: FlowBook, at = Date.now()): void {
    const bids = book.bids.slice(0, 10).map(x => ({ price: x.price, size: x.size }));
    const asks = book.asks.slice(0, 10).map(x => ({ price: x.price, size: x.size }));
    const signature = JSON.stringify([bids, asks]);
    const bidUsd = usd(bids), askUsd = usd(asks);
    const previous = this.books.get(tokenId);
    if (previous?.signature !== signature) {
      if (previous) {
        const oldBids = usd(previous.bids), oldAsks = usd(previous.asks);
        const prior = this.pulled.get(tokenId) ?? { bidUsd: 0, askUsd: 0, at };
        // Approximation: negative depth change is pulling/canceling, not proof of intent.
        this.pulled.set(tokenId, {
          bidUsd: prior.bidUsd * 0.7 + Math.max(0, oldBids - bidUsd) * 0.3,
          askUsd: prior.askUsd * 0.7 + Math.max(0, oldAsks - askUsd) * 0.3,
          at,
        });
      }
      this.books.set(tokenId, { bids, asks, at, signature });
    } else if (previous) {
      previous.at = at;
    }
    const history = this.depthHistory.get(tokenId) ?? [];
    const last = history[history.length - 1];
    if (!last || at - last.at >= 1000) {
      history.push({ at, bidUsd, askUsd });
      const books = this.bookHistory.get(tokenId) ?? [];
      books.push({ at, bids: bids.map(x => ({ ...x })), asks: asks.map(x => ({ ...x })) });
      while (books.length && books[0].at < at - 65_000) books.shift();
      this.bookHistory.set(tokenId, books);
    }
    while (history.length && history[0].at < at - 65_000) history.shift();
    this.depthHistory.set(tokenId, history);
  }

  /** Last 60 seconds of sampled top-10 book levels, for a time/price liquidity heatmap. */
  heatmap(tokenId: string): Array<{ at: number; bids: FlowLevel[]; asks: FlowLevel[] }> {
    return (this.bookHistory.get(tokenId) ?? []).map(x => ({
      at: x.at,
      bids: x.bids.map(level => ({ ...level })),
      asks: x.asks.map(level => ({ ...level })),
    }));
  }

  snapshot(tokenId: string, at = Date.now()): OrderFlowSnapshot {
    const trades = this.tape.get(tokenId) ?? [];
    const book = this.books.get(tokenId);
    const recent60 = trades.filter(t => t.at >= at - 60_000 && t.at <= at + 1000);
    const recent5m = trades.filter(t => t.at >= at - 300_000 && t.at <= at + 1000);
    const delta = (list: FlowTrade[]): number => list.reduce(
      (sum, t) => sum + (t.side === "BUY" ? 1 : -1) * t.price * t.size, 0,
    );
    const bids = book?.bids ?? [], asks = book?.asks ?? [];
    const bidDepth = usd(bids), askDepth = usd(asks);
    const totalDepth = bidDepth + askDepth;
    const imbalance = totalDepth > 0 ? (bidDepth - askDepth) / totalDepth : 0;
    const spread = bids.length && asks.length ? asks[0].price - bids[0].price : null;
    const mid = bids.length && asks.length ? (asks[0].price + bids[0].price) / 2 : null;
    const large = recent60.filter(t => t.price * t.size >= this.largeTradeUsd);
    const largeBuyUsd60s = large.filter(t => t.side === "BUY").reduce((s, t) => s + t.price * t.size, 0);
    const largeSellUsd60s = large.filter(t => t.side === "SELL").reduce((s, t) => s + t.price * t.size, 0);
    const pulled = this.pulled.get(tokenId);
    const pulledBidUsd = pulled && at - pulled.at < 30_000 ? pulled.bidUsd : 0;
    const pulledAskUsd = pulled && at - pulled.at < 30_000 ? pulled.askUsd : 0;
    const d60 = delta(recent60), d5 = delta(recent5m);
    const history = this.depthHistory.get(tokenId) ?? [];
    const depthDelta = (ageMs: number, side: "bidUsd" | "askUsd"): number => {
      const target = at - ageMs;
      let point: (typeof history)[number] | undefined;
      for (const h of history) if (h.at <= target) point = h;
      if (!point) return 0;
      return (side === "bidUsd" ? bidDepth : askDepth) - point[side];
    };
    const pressure = clamp(
      50 + 35 * imbalance + 15 * (d60 / Math.max(1, Math.abs(d60) + Math.abs(d5) * 0.2)) +
      5 * ((pulledAskUsd - pulledBidUsd) / Math.max(1, pulledAskUsd + pulledBidUsd)),
      0, 100,
    );
    return {
      at, spread, mid, bidDepth, askDepth, imbalance,
      delta60s: d60, delta5m: d5, cvd60s: d60, cvd5m: d5,
      largeTrades60s: large.length, largeBuyUsd60s, largeSellUsd60s,
      pulledBidUsd, pulledAskUsd,
      bidDepthDelta10s: depthDelta(10_000, "bidUsd"), askDepthDelta10s: depthDelta(10_000, "askUsd"),
      bidDepthDelta30s: depthDelta(30_000, "bidUsd"), askDepthDelta30s: depthDelta(30_000, "askUsd"),
      bidDepthDelta60s: depthDelta(60_000, "bidUsd"), askDepthDelta60s: depthDelta(60_000, "askUsd"),
      historySamples: history.length, pressure,
    };
  }
}
