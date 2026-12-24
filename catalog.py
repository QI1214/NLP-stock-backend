"""Shared live A-share quote shape for every UI page; legacy samples stay explicit."""
from concurrent.futures import ThreadPoolExecutor
if __package__:
    from . import market_data
    from .intel import lookup_a_share
else:
    import market_data
    from intel import lookup_a_share


def live_stock(symbol, sample=None, include_history=False):
    quote = market_data.quote(symbol)
    if quote.get("price") is None or quote.get("change_percent") is None:
        raise market_data.DataUnavailable("报价字段不完整")
    history = []
    if include_history:
        with ThreadPoolExecutor(max_workers=1) as pool:
            financial = pool.submit(market_data.with_financials, quote)
            try:
                history = [bar["close"] for bar in market_data.history(symbol, limit=60)["items"]]
            except market_data.DataUnavailable:
                pass
            quote = financial.result()
    return {"id": "CN:" + quote["code"], "symbol": quote["symbol"], "name": quote["name"],
            "name_zh": quote["name"], "market": "CN", "market_name": "A股", "currency": "CNY",
            "exchange": quote["exchange"], "industry": "A股（未分类）", "price": quote["price"],
            "change": quote["change"], "change_percent": quote["change_percent"],
            "previous_close": quote["previous_close"], "open": quote["open"], "high": quote["high"], "low": quote["low"],
            "volume": quote["volume"], "turnover": quote["amount"], "market_cap": quote["market_cap"],
            "pe_ratio": quote["pe_ratio"], "pb_ratio": quote["pb_ratio"],
            **{k:quote.get(k) for k in ("eps", "roe", "revenue_growth", "financial_date", "financial_disclosed",
                                        "financial_source", "financial_stale", "financial_warning")},
            "history": history, "mock": False, "data_status": "real", "data_source": quote["source"],
            "updated_at": quote["data_as_of"], "timestamp": quote["data_as_of"], "stale": quote["stale"],
            "fetched_at": quote.get("fetched_at"), "cache_warning": quote.get("cache_warning"),
            "warning": quote.get("warning"), "retry_after": quote.get("retry_after"),
            "market_status": quote.get("market_status", "unknown"),
            **{key:quote[key] for key in ('status_label','status_reason','status_notice_url','status_notice_date','reference_price','reference_price_label') if key in quote}}


def overseas_quote(tx):
    def load():
        raw = market_data._request("https://qt.gtimg.cn/", {"q": tx}, "gb18030", timeout=4)
        fields = raw.split('"')[1].split("~")
        ticker = fields[2]
        if not (ticker == tx[2:] or ticker.startswith(tx[2:] + ".")) or not fields[30]:
            raise ValueError("报价标识不一致")
        values = {key: market_data.number(fields[i]) for key, i in
                  dict(price=3, previous_close=4, open=5, volume=6, change=31,
                       change_percent=32, high=33, low=34).items()}
        if not values["price"] or values["change_percent"] is None or values["change"] is None:
            raise ValueError("报价不完整")
        return {**values, "ticker": ticker, "updated_at": fields[30], "timestamp": fields[30],
                "data_source": "腾讯证券（交易所当地时间，可能延迟）", "source": "腾讯证券"}
    return market_data.cached(("overseas", tx), 30, load)


def overseas_stock(sample, include_history=False):
    prefix = sample["market"].lower()
    quote = overseas_quote(prefix + sample["symbol"].split(".")[0])
    history = []
    if include_history:
        tx = prefix + quote["ticker"]
        def load():
            payload = market_data._json(f"https://web.ifzq.gtimg.cn/appstock/app/{prefix}fqkline/get",
                                        {"param": f"{tx},day,,,60,qfq"})
            rows = payload["data"][tx]["qfqday"]
            prices = [float(row[2]) for row in rows if market_data.number(row[2], 0) > 0]
            if len(prices) < 2:
                raise ValueError("历史不足")
            return {"prices": prices, "data_as_of": rows[-1][0]}
        try:
            historical = market_data.cached(("overseas_history_v2", tx), 300, load)
            history = historical["prices"]
            quote["history_as_of"] = historical["data_as_of"]
            quote["history_stale"] = historical.get("stale", False)
        except market_data.DataUnavailable:
            pass
    identity = {k:sample[k] for k in ("id","symbol","market","market_name","currency","exchange","name","name_zh")}
    return {**identity, **quote, "history": history, "industry":"未分类", "turnover":None,
            "market_cap":None, "pe_ratio":None, "pb_ratio":None, "eps":None, "roe":None, "revenue_growth":None}


def overseas_indices(market):
    items, errors = [], []
    for tx, name in (("us.INX","标普500"),("us.IXIC","纳斯达克"),("us.DJI","道琼斯"),
                     ("hkHSI","恒生指数"),("hkHSTECH","恒生科技")):
        if market not in ("ALL", tx[:2].upper()):
            continue
        try:
            items.append({**overseas_quote(tx), "market":tx[:2].upper(), "name":name, "symbol":tx[2:]})
        except market_data.DataUnavailable as exc:
            errors.append({"symbol":tx, "message":str(exc)})
    return items, errors


def snapshot(samples):
    def load(sample):
        try:
            if sample["market"] != "CN":
                return overseas_stock(sample), None
            return live_stock(sample["symbol"], sample, include_history=True), None
        except market_data.DataUnavailable as exc:
            return None, {"symbol": sample["symbol"], "message": str(exc)}
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(load, samples))
    items = [item for item, _ in results if item]
    return {"items": items, "errors": [error for _, error in results if error],
            "data_status": "mixed" if any(s["mock"] for s in items) else "real", "mock": any(s["mock"] for s in items)}


def resolve(symbol, samples, include_history=False):
    code = symbol.strip().upper().split(":")[-1]
    sample = next((s for s in samples if code in (s["symbol"], s["symbol"].split(".")[0])), None)
    if sample and sample["market"] != "CN":
        return overseas_stock(sample, include_history)
    if sample:
        return live_stock(sample["symbol"], sample, include_history)
    try:
        ident = market_data.identity(code)
    except ValueError:
        ident = lookup_a_share(code)
        if not ident:
            raise KeyError(code)
    return live_stock(ident["code"], include_history=include_history)


def indices():
    def fetch(pair):
        tx, name = pair
        try:
            def load(tx=tx, name=name):
                fields = market_data._request("https://qt.gtimg.cn/", {"q": tx}, "gb18030").split('"')[1].split("~")
                price, pct = market_data.number(fields[3]), market_data.number(fields[32])
                if price is None or pct is None:
                    raise market_data.DataUnavailable("指数数据不可用")
                return {"name": name, "symbol": tx[2:], "price": price, "change_percent": pct,
                        "market": "CN", "source": "腾讯证券公开指数", "data_as_of": fields[30]}
            return market_data.cached(("index", tx), 10, load), None
        except market_data.DataUnavailable as exc:
            return None, {"symbol": tx, "message": str(exc)}
    with ThreadPoolExecutor(max_workers=3) as pool:
        results = list(pool.map(fetch, (("sh000001", "上证指数"), ("sz399001", "深证成指"), ("sh000300", "沪深300"))))
    return [value for value, _ in results if value], [error for _, error in results if error]
