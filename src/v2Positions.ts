/**
 * Рынки нового протокола Polymarket («Protocol V2», в Gamma version = "v2"): заявки на них подписываются по-другому
 * (биржа ExchangeV3). Поиск рынков записывает сюда id их позиций, а clob.ts по этому списку решает,
 * передавать в заявку positionID вместо tokenID. Для старых рынков (v1) ничего не меняется.
 */
export const V2_POSITIONS = new Set<string>();
