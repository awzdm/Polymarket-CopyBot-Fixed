import {
  ApiKeyCreds,
  Chain,
  ClobClient,
  OrderType,
  Side,
} from "@polymarket/clob-client-v2";
import { createWalletClient, http } from "viem";
import { privateKeyToAccount } from "viem/accounts";
import { Logger } from "./logger.js";
import { V2_POSITIONS } from "./v2Positions.js";

// Рынок нового протокола (v2): заявка задаётся через positionID (клиент ≥ 1.2.0 подписывает её для ExchangeV3). Для старых рынков — как раньше, tokenID.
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

/** Снимок стакана токена из потока (websocket) на момент сигнала — позволяет не делать REST-запрос стакана перед ордером. */
export interface OrderSnapshot {
  bid: number | null;
  ask: number | null;
  ageMs: number; // сколько мс назад пришёл этот снимок
}

export interface OrderTiming {
  path: "fast" | "slow"; // fast — без REST-запроса стакана (по снимку из потока), slow — со свежим REST-стаканом
  bookMs: number; // сколько заняла подготовка (REST-стакан; у fast почти 0)
  postMs: number; // сколько заняла подпись и отправка ордера до ответа биржи
}

/** Снимок из потока старше этого считаем устаревшим и идём по медленному пути (со свежим REST-стаканом). */
const FAST_SNAPSHOT_MAX_AGE_MS = 2000;
/** Метаданные рынка (tick size, neg-risk, минимальный размер) для быстрого пути не старше этого. */
const FAST_META_MAX_AGE_MS = 4 * 60 * 1000;
/** warmMeta обновляет метаданные токена, только если им больше этого. */
const WARM_META_REFRESH_MS = 2 * 60 * 1000;
/** v10: для лимитных ордеров (GTC) берём метаданные из кэша, если они не старше этого (раньше всегда шли за ними в REST при промахе кэша). */
const GTC_META_MAX_AGE_MS = 10 * 60 * 1000;
/** v10: сколько токенов греем одновременно. */
const WARM_PARALLEL = 6;

export interface MarketMeta {
  tickSize: string;
  minOrderSize: number;
  negRisk: boolean;
}

export class ClobService {
  private client: ClobClient;
  private logger: Logger;
  private metaCache = new Map<string, { meta: MarketMeta; ts: number }>();
  // v10: токены, для которых мы уже «прогрели» внутренние кэши самого клиента (tick size / neg-risk / комиссия)
  private primed = new Set<string>();
  // Сохраняем креды, чтобы отдать их наружу для авторизации в userStream
  // (реальный User Stream Polymarket для подтверждения сделок ончейн).
  private creds: ApiKeyCreds;

  private constructor(client: ClobClient, logger: Logger, creds: ApiKeyCreds) {
    this.client = client;
    this.logger = logger;
    this.creds = creds;
  }

  /** Креды API, нужны для подключения к авторизованному User Stream. */
  getApiCreds(): ApiKeyCreds {
    return this.creds;
  }

  static async init(
    config: ClobConfig,
    logger: Logger,
  ): Promise<ClobService> {
    const account = privateKeyToAccount(
      config.privateKey as `0x${string}`,
    );

    const walletClient = createWalletClient({
      account,
      transport: http(config.rpcUrl),
    });

    const chain =
      config.chainId === 137 ? Chain.POLYGON : Chain.AMOY;

    let creds = config.apiCreds;

    if (!creds) {
      logger.info("Deriving Polymarket V2 API keys");

      const tempClient = new ClobClient({
        host: config.host,
        chain,
        signer: walletClient,
      });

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

  async getMarketMeta(tokenId: string): Promise<MarketMeta> {
    const cached = this.metaCache.get(tokenId);
    const now = Date.now();

    if (cached && now - cached.ts < 5 * 60 * 1000) {
      return cached.meta;
    }

    const ob = await this.client.getOrderBook(tokenId);

    const meta: MarketMeta = {
      tickSize: String(ob.tick_size),
      minOrderSize: Number(ob.min_order_size),
      negRisk: Boolean(ob.neg_risk),
    };

    this.metaCache.set(tokenId, {
      meta,
      ts: now,
    });

    return meta;
  }

  /**
   * Fetches the LIVE order book right now (never cached — unlike tick
   * size / min order size / negRisk, the best ask/bid change constantly,
   * so this always hits the CLOB fresh) and returns the current best
   * available price on each side.
   *
   * This is the key fix for chasing a fast-moving book: the trader's own
   * execution price can already be stale by the time we act (they may
   * have swept several price levels in one transaction), so pricing our
   * own order off of THEIR price can miss the book entirely. Pricing off
   * the live top-of-book instead means we're always aiming at whatever is
   * actually available right now.
   */
  private async getTopOfBook(tokenId: string): Promise<{
    bestAsk: number | null;
    bestBid: number | null;
    tickSize: string;
    minOrderSize: number;
    negRisk: boolean;
  }> {
    const ob = await this.client.getOrderBook(tokenId);

    const asks = (ob.asks ?? [])
      .map((o) => Number(o.price))
      .filter((p) => Number.isFinite(p));
    const bids = (ob.bids ?? [])
      .map((o) => Number(o.price))
      .filter((p) => Number.isFinite(p));

    const bestAsk = asks.length ? Math.min(...asks) : null;
    const bestBid = bids.length ? Math.max(...bids) : null;

    const meta: MarketMeta = {
      tickSize: String(ob.tick_size),
      minOrderSize: Number(ob.min_order_size),
      negRisk: Boolean(ob.neg_risk),
    };
    // This fetch already has fresh meta for free — keep the cache warm so
    // other callers don't pay for a redundant round trip.
    this.metaCache.set(tokenId, { meta, ts: Date.now() });

    return { bestAsk, bestBid, ...meta };
  }

  /** Метаданные из кэша, если они свежее maxAgeMs; иначе null (запросов не делает). */
  private peekMeta(tokenId: string, maxAgeMs: number): MarketMeta | null {
    const cached = this.metaCache.get(tokenId);
    return cached && Date.now() - cached.ts <= maxAgeMs ? cached.meta : null;
  }

  /**
   * v10: «прогрев» внутренних кэшей самого клиента Polymarket. Перед первым ордером по новому токену клиент сам ходит в REST
   * за tick size / neg-risk / комиссией (по одному запросу, друг за другом) — это и есть секунда на первой лимитке нового окна.
   * Здесь мы делаем эти запросы заранее, параллельно. Вызываются только те методы, которые реально есть в установленной версии клиента.
   */
  private async primeClient(tokenId: string): Promise<void> {
    if (this.primed.has(tokenId)) return;
    const c = this.client as any;
    const jobs: Array<Promise<unknown>> = [];
    for (const name of ["getTickSize", "getNegRisk", "getFeeRateBps"]) {
      if (typeof c[name] === "function") {
        jobs.push(Promise.resolve().then(() => c[name](tokenId)).catch(() => undefined));
      }
    }
    await Promise.all(jobs);
    this.primed.add(tokenId);
  }

  /**
   * Заранее подгружает метаданные рынков (tick size, neg-risk, мин. размер) для списка токенов, чтобы быстрый путь покупки
   * не ходил за ними перед ордером. Безопасно звать часто: уже свежие токены пропускаются. Ошибки глушатся.
   * v10: грузим параллельно (по WARM_PARALLEL токенов сразу, а не по одному) и заодно прогреваем кэши самого клиента.
   */
  async warmMeta(tokenIds: string[]): Promise<void> {
    const todo = [...new Set(tokenIds)].filter((id) => {
      const cached = this.metaCache.get(id);
      const fresh = cached && Date.now() - cached.ts < WARM_META_REFRESH_MS;
      return !fresh || !this.primed.has(id);
    });
    let next = 0;
    const worker = async (): Promise<void> => {
      while (next < todo.length) {
        const id = todo[next++];
        try {
          const cached = this.metaCache.get(id);
          if (!(cached && Date.now() - cached.ts < WARM_META_REFRESH_MS)) {
            const ob = await this.client.getOrderBook(id);
            this.metaCache.set(id, {
              meta: { tickSize: String(ob.tick_size), minOrderSize: Number(ob.min_order_size), negRisk: Boolean(ob.neg_risk) },
              ts: Date.now(),
            });
          }
          await this.primeClient(id);
        } catch {
          // не страшно: перед ордером метаданные запросятся обычным путём
        }
      }
    };
    await Promise.all(Array.from({ length: Math.min(WARM_PARALLEL, todo.length) }, worker));
  }

  /** v10: дешёвый запрос раз в несколько секунд — соединение с биржей не засыпает, и первый ордер не платит за новое TLS-соединение. */
  async keepWarm(): Promise<void> {
    try {
      const c = this.client as any;
      if (typeof c.getServerTime === "function") await c.getServerTime();
    } catch {
      // не страшно
    }
  }

  private roundToTick(
    price: number,
    tickSize: string,
    side: Side,
  ): number {
    const tick = Number(tickSize);

    if (!Number.isFinite(tick) || tick <= 0) {
      return price;
    }

    const factor = 1 / tick;
    const raw = price * factor;

    // 1e-9 — защита от ошибок двоичных дробей (0.93 * 100 может дать 92.999999…, и floor «съел» бы целый тик)
    const rounded =
      side === Side.BUY
        ? Math.floor(raw + 1e-9)
        : Math.ceil(raw - 1e-9);

    return rounded / factor;
  }

  /**
   * "Chase the live book" FAK order — this is the main execution path.
   *
   * Instead of pricing off the trader's own execution price (which can
   * already be stale — they may have swept several price levels in one
   * transaction, so by the time we act, their price may no longer be
   * available at all), this fetches the order book FRESH right now and
   * prices directly off whatever is actually sitting there:
   *   BUY  -> current best ASK (+ a small buffer to also clear a level or
   *           two if the top of book is thin)
   *   SELL -> current best BID (- a small buffer, same reasoning)
   *
   * Two hard rules, exactly as requested:
   *   1. Get it filled — price off what's really available right now, not
   *      a number that might already be gone.
   *   2. Never pay above 0.999 (or sell below 0.001) no matter what.
   *
   * v2: ТРЕТЬЕ жёсткое правило — maxBuyPrice (опционально). Раньше бот
   * "догонял" уходящую вверх цену буфером slippage — из-за этого дважды
   * реальное исполнение получалось по 0.99 вместо задуманных 0.97-0.98,
   * что резко режет реальный запас прибыли (0.99 требует ~99% винрейта
   * просто для безубыточности вместо 97-98%). Теперь, если ПЕРЕД самой
   * отправкой ордера живая цена в стакане (bestAsk для BUY) уже выше
   * maxBuyPrice — сделка просто НЕ отправляется (бросаем ошибку, вызывающий
   * код трактует это как "не исполнилось", продолжает мониторинг), вместо
   * того чтобы покупать по более высокой и менее выгодной цене.
   *
   * v3: minBidPrice (опционально, только для BUY). Если живой bid в стакане
   * ниже minBidPrice (или bid-стороны нет вообще) — вход тоже отменяется.
   * Нужно профилям, чьё правило входа в парсере проверяется по ЖИВОМУ стакану
   * "bid в коридоре цены" (например, «Запас»): так бот входит ровно в тех
   * ситуациях, по которым собрана статистика.
   *
   * v10: быстрый путь (по снимку стакана из потока, без REST-запроса стакана) теперь работает и для SELL — выход из позиции
   * (стоп/тейк) тоже не ждёт лишний запрос.
   *
   * Возвращает также orderId — нужен, чтобы затем дождаться финального
   * ончейн-подтверждения через userStream.waitForConfirmation(orderId, ...).
   */
  async placeLimitOrder(params: {
    tokenId: string;
    side: Side;
    price: number; // trader's execution price — используется как fallback, если живой стакан пуст
    size: number;
    maxSlippagePct?: number; // буфер сверх живого best ask/bid, default 0.5%
    maxBuyPrice?: number; // ЖЁСТКИЙ потолок для BUY — не покупать, если живой ask уже выше
    minBidPrice?: number; // для BUY — не входить, если живой bid ниже этой цены (или bid нет)
    snapshot?: OrderSnapshot; // v4: свежий снимок стакана из потока — позволяет пропустить REST-запрос стакана (быстрый путь; с v10 и для SELL)
    priceAtCap?: boolean; // v4: ставить цену FAK-ордера ровно на maxBuyPrice (а не на live ask + буфер)
    cleanAmount?: boolean; // v9: сумма ордера в долларах округляется до центов (диагностика/обход отказа подписи)
    allowBelowMin?: boolean; // v5: ТОЛЬКО для «лаб проба» — не блокировать ордер меньше минимального размера у нас (пусть решает биржа). В обычной торговле не используется.
  }): Promise<{ status: string; filledSize?: string; filledUsdc?: string; orderId?: string | null; timing?: OrderTiming }> {
    const { tokenId, side, size } = params;

    // v4: БЫСТРЫЙ ПУТЬ. Если есть свежий снимок стакана из потока и свежие метаданные рынка — не ходим за стаканом по REST:
    // проверки потолка и bid делаем по снимку. Защита от переплаты не ослабевает: ордер FAK всё равно уходит с ценой не выше
    // maxBuyPrice, и если живой ask выше — биржа просто ничего не исполнит.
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

    // Жёсткий кап ДО расчёта буфера — не "догоняем" цену сверх задуманного
    // профилем предела, просто отменяем вход. Для SELL кап не применяется
    // (бот только покупает, SELL тут не используется в текущей стратегии).
    if (side === Side.BUY && params.maxBuyPrice !== undefined && book.bestAsk !== null && book.bestAsk > params.maxBuyPrice) {
      throw new Error(
        `Живая цена в стакане (bestAsk=${book.bestAsk}) уже выше допустимого предела (${params.maxBuyPrice}) — вход отменён, чтобы не переплачивать.`,
      );
    }

    // Проверка живого bid (v3): bid в коридоре — как в парсере, по статистике которого торгуем.
    if (
      side === Side.BUY &&
      params.minBidPrice !== undefined &&
      (book.bestBid === null || book.bestBid < params.minBidPrice - 1e-9)
    ) {
      throw new Error(
        `Живой bid в стакане (bestBid=${book.bestBid}) ниже допустимого (${params.minBidPrice}) — вход отменён, как в парсере.`,
      );
    }

    const liveRef =
      side === Side.BUY
        ? book.bestAsk ?? params.price
        : book.bestBid ?? params.price;

    const bufferPct = params.maxSlippagePct ?? 0.5;
    const rawCap =
      side === Side.BUY
        ? liveRef * (1 + bufferPct / 100)
        : liveRef * (1 - bufferPct / 100);

    // Hard ceiling/floor — Polymarket's actual valid price range. This is
    // the absolute rule: never above 0.999, never below 0.001, no matter
    // what the live book or buffer says.
    let cappedPrice = this.roundToTick(
      Math.min(0.999, Math.max(0.001, rawCap)),
      book.tickSize,
      side,
    );

    // Если задан maxBuyPrice — итоговая цена ордера (с учётом буфера) тоже
    // не должна его превышать, даже когда сам bestAsk был чуть ниже предела,
    // а буфер slippage вытолкнул расчётную цену выше. Обрезаем сверху.
    // v4 (priceAtCap): цена FAK-ордера = сам потолок. Раньше цена была «live ask + 0.5%» с округлением вниз до тика, то есть ровно
    // на видимом ask: если ask успевал подняться на один тик за время до биржи (но оставался в пределах потолка), ордер не
    // исполнялся («no orders found to match»). FAK платит по реальным ask-ам, а цена — только предел, так что потолок безопасен.
    if (side === Side.BUY && params.maxBuyPrice !== undefined) {
      const capTick = this.roundToTick(params.maxBuyPrice, book.tickSize, side);
      cappedPrice = params.priceAtCap ? capTick : Math.min(cappedPrice, capTick);
    }

    if (size < book.minOrderSize && !params.allowBelowMin) {
      throw new Error(
        `Order size ${size} is below the market minimum ${book.minOrderSize} — not submitted.`
      );
    }

    /*
     * Market FAK order.
     *
     * BUY:
     *   amount = USDC to spend, budgeted off the LIVE reference price so
     *   it's sized to what things actually cost right now.
     *
     * SELL:
     *   amount = number of shares to sell (unchanged either way).
     */
    const amount =
      side === Side.BUY
        ? params.cleanAmount
          ? Math.round(liveRef * size * 100) / 100
          : liveRef * size
        : size;

    if (!Number.isFinite(amount) || amount <= 0) {
      throw new Error(`Invalid market order amount computed (${amount}) for tokenId=${tokenId}`);
    }

    // Если быстрый путь использовал устаревшие метаданные рынка (например, сменился tick size) — один раз повторяем медленным путём.
    const retrySlow = async (why: string): Promise<ReturnType<ClobService["placeLimitOrder"]>> => {
      this.logger.info("Fast path failed on market meta — retrying with fresh REST book", { tokenId, why });
      this.metaCache.delete(tokenId);
      return this.placeLimitOrder({ ...params, snapshot: undefined });
    };
    const META_ERR = /tick|neg.?risk|precision|decimal/i;

    const tPost = Date.now();
    let resp;
    try {
      resp = await this.client.createAndPostMarketOrder(
        {
          ...(orderIdField(tokenId) as any),
          amount,
          side,
          price: cappedPrice,
          orderType: OrderType.FAK,
        },
        {
          tickSize: book.tickSize as any,
          negRisk: book.negRisk,
        },
        OrderType.FAK,
      );
    } catch (err) {
      const msg = (err as Error).message ?? String(err);
      if (path === "fast" && META_ERR.test(msg)) return retrySlow(msg);
      // v8: при отказе подписи добавляем в текст параметры ордера — чтобы найти закономерность (только текст ошибки, на торговлю не влияет)
      if (/signature/i.test(msg)) throw new Error(`${msg} [сумма ${amount}, цена ордера ${cappedPrice}, акций ${size}, ask ${liveRef}, путь ${path}, тик ${book.tickSize}, negRisk ${book.negRisk}]`);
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

    // The client can resolve with two different shapes depending on what
    // the CLOB returned:
    //  - a real OrderResponse: { success, status, orderID, makingAmount, ... }
    //  - a raw error body on rejection: { error, orderID, status } where
    //    `status` here is an HTTP status code (e.g. 400), not "matched" —
    //    e.g. "no orders found to match with FAK order" when there's no
    //    counter-liquidity to fill against.
    // Treat anything that isn't an explicit `success: true` + status
    // "matched" as a non-fill, using whichever error field is present.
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
      if (/signature/i.test(reason)) throw new Error(`${reason} [сумма ${amount}, цена ордера ${cappedPrice}, акций ${size}, ask ${liveRef}, путь ${path}, тик ${book.tickSize}, negRisk ${book.negRisk}]`);
      throw new Error(reason);
    }
    if (respAny.status !== "matched") {
      throw new Error(
        `Order not filled — status "${respAny.status}" (no counter-liquidity for a FAK order; nothing was bought/sold)`
      );
    }

    return {
      status: String(respAny.status),
      filledSize: respAny.makingAmount,
      filledUsdc: respAny.takingAmount,
      orderId: respAny.orderID ?? null,
      timing: { path, bookMs, postMs },
    };
  }

  /**
   * GTC (Good-Till-Cancelled) limit order — используется, только если
   * захочешь вернуть отдельную лимитку на выход. Сейчас в основной
   * стратегии (fastflip.ts) не вызывается — позиция держится до резолва.
   *
   * v10: метаданные рынка берутся из кэша (прогретого warmMeta), а не из REST при каждом промахе; в ответ добавлен timing.
   */
  async placeGtcLimitOrder(params: {
    tokenId: string;
    side: Side;
    price: number;
    size: number;
    offsetPct?: number;
    allowBelowMin?: boolean; // v32: ТОЛЬКО для «лаб проба лимит» — не блокировать маленький ордер у нас, пусть решает биржа
  }): Promise<{ status: string; orderId?: string; filledSize?: string; filledUsdc?: string; timing?: { metaMs: number; postMs: number } }> {
    const { tokenId, side, size } = params;

    const tMeta = Date.now();
    const meta = this.peekMeta(tokenId, GTC_META_MAX_AGE_MS) ?? (await this.getMarketMeta(tokenId));
    const metaMs = Date.now() - tMeta;

    const offsetPct = params.offsetPct ?? 2;
    const rawOffsetPrice =
      side === Side.BUY
        ? params.price * (1 + offsetPct / 100)
        : params.price * (1 - offsetPct / 100);

    // Keep inside Polymarket's valid price range (0.001–0.999) — see the
    // same note in placeLimitOrder() above.
    const boundedPrice = Math.min(0.999, Math.max(0.001, rawOffsetPrice));
    const price = this.roundToTick(boundedPrice, meta.tickSize, side);

    if (size < meta.minOrderSize && !params.allowBelowMin) {
      throw new Error(
        `Order size ${size} is below the market minimum ${meta.minOrderSize} — not submitted.`
      );
    }

    const tPost = Date.now();
    const resp = await this.client.createAndPostOrder(
      {
        ...(orderIdField(tokenId) as any),
        price,
        size,
        side,
      },
      {
        tickSize: meta.tickSize as any,
        negRisk: meta.negRisk,
      },
      OrderType.GTC,
    );
    const postMs = Date.now() - tPost;

    this.logger.info("GTC limit order submitted", {
      tokenId,
      side,
      price,
      offsetPct,
      referencePrice: params.price,
      size,
      metaMs,
      postMs,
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
      throw new Error(reason);
    }

    return {
      status: String(respAny.status ?? "accepted"),
      orderId: respAny.orderID,
      filledSize: respAny.makingAmount,
      filledUsdc: respAny.takingAmount,
      timing: { metaMs, postMs },
    };
  }
  async getOrder(orderId: string) {
    return this.client.getOrder(orderId);
  }

  async cancelOrders(orderIds: string[]) {
    return this.client.cancelOrders(orderIds);
  }
}
