import { ApiKeyCreds, Chain, ClobClient, OrderType, Side } from "@polymarket/clob-client-v2";
import { createWalletClient, http } from "viem";
import { privateKeyToAccount } from "viem/accounts";
import https from "node:https";
import { Logger } from "./logger.js";
import { V2_POSITIONS } from "./v2Positions.js";

// соединение с биржей не закрываем, чтобы ордер не тратил время на новое подключение
https.globalAgent = new https.Agent({ keepAlive: true });

// рынки v2 задаются через positionID, старые через tokenID
const orderIdField = (id: string): Record<string, string> => (V2_POSITIONS.has(id) ? { positionID: id } : { tokenID: id });

export interface ClobConfig {
  host: string;
  rpcUrl?: string;
  chainId: number;
  privateKey: string;
  signatureType: number;
  funderAddress?: string;
  apiCreds?: ApiKeyCreds;
}

export interface OrderSnapshot {
  bid: number | null;
  ask: number | null;
  ageMs: number;
}

export interface OrderTiming {
  path: "fast" | "slow";
  bookMs: number;
  postMs: number;
}

const FAST_SNAPSHOT_MAX_AGE_MS = 2000;
const FAST_META_MAX_AGE_MS = 4 * 60 * 1000;
const WARM_META_REFRESH_MS = 2 * 60 * 1000;

export interface MarketMeta {
  tickSize: string;
  minOrderSize: number;
  negRisk: boolean;
}

export class ClobService {
  private client: ClobClient;
  private logger: Logger;
  private metaCache = new Map<string, { meta: MarketMeta; ts: number }>();
  private creds: ApiKeyCreds;

  private constructor(client: ClobClient, logger: Logger, creds: ApiKeyCreds) {
    this.client = client;
    this.logger = logger;
    this.creds = creds;
    // ГЛАВНОЕ: не ждём хеш из блокчейна после сделки (библиотека ждала до 30 секунд)
    (client as any).resolveTransactionsHashes = async (r: unknown) => r;
    setInterval(() => { void Promise.resolve((client as any).getServerTime?.()).catch(() => undefined); }, 4000).unref();
  }

  getApiCreds(): ApiKeyCreds {
    return this.creds;
  }

  static async init(config: ClobConfig, logger: Logger): Promise<ClobService> {
    const account = privateKeyToAccount(config.privateKey as `0x${string}`);
    const walletClient = createWalletClient({ account, transport: http(config.rpcUrl) });
    const chain = config.chainId === 137 ? Chain.POLYGON : Chain.AMOY;

    let creds = config.apiCreds;
    if (!creds) {
      logger.info("Deriving Polymarket V2 API keys");
      const tempClient = new ClobClient({ host: config.host, chain, signer: walletClient });
      creds = await tempClient.createOrDeriveApiKey();
      if (!creds?.key || !creds?.secret || !creds?.passphrase) {
        throw new Error("Unable to create/derive V2 API credentials");
      }
      logger.info("Derived Polymarket V2 API keys.");
    }

    const client = new ClobClient({
      host: config.host,
      chain,
      signer: walletClient,
      creds,
      signatureType: config.signatureType,
      funderAddress: config.funderAddress,
    });
    return new ClobService(client, logger, creds);
  }

  private saveMeta(tokenId: string, ob: any): MarketMeta {
    const meta: MarketMeta = {
      tickSize: String(ob.tick_size),
      minOrderSize: Number(ob.min_order_size),
      negRisk: Boolean(ob.neg_risk),
    };
    this.metaCache.set(tokenId, { meta, ts: Date.now() });
    return meta;
  }

  async getMarketMeta(tokenId: string): Promise<MarketMeta> {
    const cached = this.metaCache.get(tokenId);
    if (cached && Date.now() - cached.ts < 5 * 60 * 1000) return cached.meta;
    return this.saveMeta(tokenId, await this.client.getOrderBook(tokenId));
  }

  private async getTopOfBook(tokenId: string): Promise<{
    bestAsk: number | null;
    bestBid: number | null;
    tickSize: string;
    minOrderSize: number;
    negRisk: boolean;
  }> {
    const ob = await this.client.getOrderBook(tokenId);
    const asks = (ob.asks ?? []).map((o) => Number(o.price)).filter((p) => Number.isFinite(p));
    const bids = (ob.bids ?? []).map((o) => Number(o.price)).filter((p) => Number.isFinite(p));
    const bestAsk = asks.length ? Math.min(...asks) : null;
    const bestBid = bids.length ? Math.max(...bids) : null;
    return { bestAsk, bestBid, ...this.saveMeta(tokenId, ob) };
  }

  private peekMeta(tokenId: string, maxAgeMs: number): MarketMeta | null {
    const cached = this.metaCache.get(tokenId);
    return cached && Date.now() - cached.ts <= maxAgeMs ? cached.meta : null;
  }

  async warmMeta(tokenIds: string[]): Promise<void> {
    for (const id of tokenIds) {
      // прогреваем и внутренний кэш библиотеки, чтобы первый ордер не ходил за данными
      try {
        const c = this.client as any;
        await c.resolveVersion?.();
        await c._ensureMarketInfoCached?.(id);
      } catch { /* */ }
      const cached = this.metaCache.get(id);
      if (cached && Date.now() - cached.ts < WARM_META_REFRESH_MS) continue;
      try {
        this.saveMeta(id, await this.client.getOrderBook(id));
      } catch {
        // перед ордером запросится обычным путём
      }
    }
  }

  private roundToTick(price: number, tickSize: string, side: Side): number {
    const tick = Number(tickSize);
    if (!Number.isFinite(tick) || tick <= 0) return price;
    const factor = 1 / tick;
    const raw = price * factor;
    const rounded = side === Side.BUY ? Math.floor(raw + 1e-9) : Math.ceil(raw - 1e-9);
    return rounded / factor;
  }

  // рыночный FAK-ордер по живому стакану
  async placeLimitOrder(params: {
    tokenId: string;
    side: Side;
    price: number;
    size: number;
    maxSlippagePct?: number;
    maxBuyPrice?: number;
    minBidPrice?: number;
    snapshot?: OrderSnapshot;
    priceAtCap?: boolean;
    cleanAmount?: boolean;
    allowBelowMin?: boolean;
  }): Promise<{ status: string; filledSize?: string; filledUsdc?: string; orderId?: string | null; timing?: OrderTiming }> {
    const { tokenId, side, size } = params;

    const tStart = Date.now();
    const snap = params.snapshot;
    const fastMeta =
      snap && snap.ageMs <= FAST_SNAPSHOT_MAX_AGE_MS ? this.peekMeta(tokenId, FAST_META_MAX_AGE_MS) : null;
    const path: "fast" | "slow" = fastMeta && snap ? "fast" : "slow";
    const book =
      fastMeta && snap
        ? { bestAsk: snap.ask, bestBid: snap.bid, ...fastMeta }
        : await this.getTopOfBook(tokenId);
    const bookMs = Date.now() - tStart;

    if (side === Side.BUY && params.maxBuyPrice !== undefined && book.bestAsk !== null && book.bestAsk > params.maxBuyPrice) {
      throw new Error(
        `Живая цена в стакане (bestAsk=${book.bestAsk}) уже выше допустимого предела (${params.maxBuyPrice}) — вход отменён, чтобы не переплачивать.`,
      );
    }
    if (
      side === Side.BUY &&
      params.minBidPrice !== undefined &&
      (book.bestBid === null || book.bestBid < params.minBidPrice - 1e-9)
    ) {
      throw new Error(
        `Живой bid в стакане (bestBid=${book.bestBid}) ниже допустимого (${params.minBidPrice}) — вход отменён, как в парсере.`,
      );
    }

    const liveRef = side === Side.BUY ? book.bestAsk ?? params.price : book.bestBid ?? params.price;
    const bufferPct = params.maxSlippagePct ?? 0.5;
    const rawCap = side === Side.BUY ? liveRef * (1 + bufferPct / 100) : liveRef * (1 - bufferPct / 100);
    let cappedPrice = this.roundToTick(Math.min(0.999, Math.max(0.001, rawCap)), book.tickSize, side);

    if (side === Side.BUY && params.maxBuyPrice !== undefined) {
      const capTick = this.roundToTick(params.maxBuyPrice, book.tickSize, side);
      cappedPrice = params.priceAtCap ? capTick : Math.min(cappedPrice, capTick);
    }

    if (size < book.minOrderSize && !params.allowBelowMin) {
      throw new Error(`Order size ${size} is below the market minimum ${book.minOrderSize} — not submitted.`);
    }

    const amount =
      side === Side.BUY
        ? params.cleanAmount
          ? Math.round(liveRef * size * 100) / 100
          : liveRef * size
        : size;
    if (!Number.isFinite(amount) || amount <= 0) {
      throw new Error(`Invalid market order amount computed (${amount}) for tokenId=${tokenId}`);
    }

    const retrySlow = async (why: string): Promise<ReturnType<ClobService["placeLimitOrder"]>> => {
      this.logger.info("Fast path failed on market meta — retrying with fresh REST book", { tokenId, why });
      this.metaCache.delete(tokenId);
      return this.placeLimitOrder({ ...params, snapshot: undefined });
    };
    const META_ERR = /tick|neg.?risk|precision|decimal/i;
    const details = `[сумма ${amount}, цена ордера ${cappedPrice}, акций ${size}, ask ${liveRef}, путь ${path}, тик ${book.tickSize}, negRisk ${book.negRisk}]`;

    const tPost = Date.now();
    let resp;
    try {
      resp = await this.client.createAndPostMarketOrder(
        { ...(orderIdField(tokenId) as any), amount, side, price: cappedPrice, orderType: OrderType.FAK },
        { tickSize: book.tickSize as any, negRisk: book.negRisk },
        OrderType.FAK,
      );
    } catch (err) {
      const msg = (err as Error).message ?? String(err);
      if (path === "fast" && META_ERR.test(msg)) return retrySlow(msg);
      if (/signature/i.test(msg)) throw new Error(`${msg} ${details}`);
      throw err;
    }
    const postMs = Date.now() - tPost;

    this.logger.info("Market FAK order submitted (priced off live book)", {
      tokenId,
      side,
      amount,
      liveRef,
      cappedPrice,
      maxBuyPrice: params.maxBuyPrice,
      minBidPrice: params.minBidPrice,
      path,
      bookMs,
      postMs,
      traderPrice: params.price,
      size,
      response: resp,
    });

    const respAny = resp as unknown as {
      success?: boolean;
      status?: string | number;
      orderID?: string;
      error?: string;
      errorMsg?: string;
      makingAmount?: string;
      takingAmount?: string;
    };

    if (respAny.success !== true) {
      const reason = respAny.error || respAny.errorMsg || `CLOB rejected the order (status: ${respAny.status})`;
      if (path === "fast" && META_ERR.test(reason)) return retrySlow(reason);
      if (/signature/i.test(reason)) throw new Error(`${reason} ${details}`);
      throw new Error(reason);
    }
    if (respAny.status !== "matched") {
      throw new Error(`Order not filled — status "${respAny.status}" (no counter-liquidity for a FAK order; nothing was bought/sold)`);
    }

    return {
      status: String(respAny.status),
      filledSize: respAny.makingAmount,
      filledUsdc: respAny.takingAmount,
      orderId: respAny.orderID ?? null,
      timing: { path, bookMs, postMs },
    };
  }

  async placeGtcLimitOrder(params: {
    tokenId: string;
    side: Side;
    price: number;
    size: number;
    offsetPct?: number;
    allowBelowMin?: boolean;
  }): Promise<{ status: string; orderId?: string; filledSize?: string; filledUsdc?: string }> {
    const { tokenId, side, size } = params;
    const meta = await this.getMarketMeta(tokenId);

    const offsetPct = params.offsetPct ?? 2;
    const rawOffsetPrice =
      side === Side.BUY ? params.price * (1 + offsetPct / 100) : params.price * (1 - offsetPct / 100);
    const boundedPrice = Math.min(0.999, Math.max(0.001, rawOffsetPrice));
    const price = this.roundToTick(boundedPrice, meta.tickSize, side);

    if (size < meta.minOrderSize && !params.allowBelowMin) {
      throw new Error(`Order size ${size} is below the market minimum ${meta.minOrderSize} — not submitted.`);
    }

    const resp = await this.client.createAndPostOrder(
      { ...(orderIdField(tokenId) as any), price, size, side },
      { tickSize: meta.tickSize as any, negRisk: meta.negRisk },
      OrderType.GTC,
    );

    this.logger.info("GTC limit order submitted", {
      tokenId,
      side,
      price,
      offsetPct,
      referencePrice: params.price,
      size,
      response: resp,
    });

    const respAny = resp as unknown as {
      success?: boolean;
      status?: string | number;
      orderID?: string;
      error?: string;
      errorMsg?: string;
      makingAmount?: string;
      takingAmount?: string;
    };

    if (respAny.success !== true) {
      throw new Error(respAny.error || respAny.errorMsg || `CLOB rejected the order (status: ${respAny.status})`);
    }

    return {
      status: String(respAny.status ?? "accepted"),
      orderId: respAny.orderID,
      filledSize: respAny.makingAmount,
      filledUsdc: respAny.takingAmount,
    };
  }

  async getOrder(orderId: string) {
    return this.client.getOrder(orderId);
  }

  async cancelOrders(orderIds: string[]) {
    return this.client.cancelOrders(orderIds);
  }
}
