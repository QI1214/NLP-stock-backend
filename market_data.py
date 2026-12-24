"""Real A-share market data, bounded public-source adapters and causal features.

Default adapters use the same Eastmoney/Tencent public feeds as AkShare, without
requiring a token. STOCKLENS_MARKET_PROVIDER=akshare selects the optional library.
No synthetic prices are ever returned by this module.
"""
from __future__ import annotations

import copy
import json
import math
import os
import re
import sqlite3
import threading
import time
import unicodedata
from html.parser import HTMLParser
from urllib.error import HTTPError
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta
from decimal import Decimal, ROUND_HALF_UP
from urllib.parse import urlencode
from urllib.request import Request, ProxyHandler, build_opener

SHANGHAI = timezone(timedelta(hours=8))
_cache = {}
_failures = {}
_lock = threading.Lock()
_key_locks = {}
_persistent = False


def configure_persistence(enabled=True):
    global _persistent
    _persistent = enabled


class DataUnavailable(RuntimeError):
    pass


def now():
    return datetime.now(SHANGHAI).isoformat(timespec="seconds")


def identity(symbol):
    match = re.fullmatch(r"(?:(?:SH|SZ|BJ))?(\d{6})(?:\.(SS|SH|SZ|BJ))?", str(symbol).strip().upper())
    if not match:
        raise ValueError("请输入六位 A 股股票代码，例如 600519、300750 或 920001")
    code = match[1]
    if code.startswith(("4", "8", "92")):
        market, exchange, suffix = "bj", "BSE", ".BJ"
    elif code.startswith("6"):
        market, exchange, suffix = "sh", "SSE", ".SS"
    elif code.startswith(("00", "30")):
        market, exchange, suffix = "sz", "SZSE", ".SZ"
    else:
        raise ValueError("仅支持沪深京 A 股股票代码")
    supplied = match[2]
    if supplied and supplied not in {suffix[1:], "SH" if market == "sh" else suffix[1:]}:
        raise ValueError("股票代码与交易所后缀不一致")
    prefix = str(symbol).strip().upper()[:2]
    if prefix in {"SH", "SZ", "BJ"} and prefix.lower() != market:
        raise ValueError("股票代码与交易所前缀不一致")
    return {"code": code, "symbol": code + suffix, "exchange": exchange,
            "tx": market + code, "secid": ("1." if market == "sh" else "0.") + code}


def number(value, default=None):
    try:
        result = float(value)
        return result if math.isfinite(result) else default
    except (TypeError, ValueError):
        return default


def _request(url, params=None, encoding="utf-8", timeout=8):
    if params:
        url += "?" + urlencode(params, safe=",")
    request = Request(url, headers={"User-Agent": "Mozilla/5.0", "Referer": "https://quote.eastmoney.com/"})
    # Explicit setting, scoped to this request. Never mutate process proxy settings.
    handlers = [] if os.environ.get("STOCKLENS_MARKET_USE_PROXY") == "1" else [ProxyHandler({})]
    opener = build_opener(*handlers)
    for attempt in range(2):
        try:
            with opener.open(request, timeout=timeout) as response:
                return response.read(8_000_000).decode(encoding)
        except ConnectionError:
            if attempt:
                raise
            time.sleep(0.15)


def _json(url, params=None):
    return json.loads(_request(url, params))


def _remember(key, stamp, payload):
    """Called under _lock; bound restored entries as well as freshly loaded data."""
    if key not in _cache and len(_cache) >= 256:
        _cache.pop(min(_cache, key=lambda k: _cache[k][0]), None)
    _cache[key] = (stamp, copy.deepcopy(payload))


@contextmanager
def _loading(key):
    # Count both holders and waiters. Exception tracebacks can outlive a request.
    with _lock:
        lock, count = _key_locks.get(key, (threading.Lock(), 0))
        _key_locks[key] = (lock, count + 1)
    try:
        with lock:
            yield
    finally:
        with _lock:
            remaining = _key_locks[key][1] - 1
            if remaining:
                _key_locks[key] = (lock, remaining)
            else:
                del _key_locks[key]


def cached(key, ttl, loader, *, max_age=86400):
    storage_warning = None
    if _persistent:
        if __package__:
            from . import state_store
        else:
            import state_store
        with _lock:
            missing = key not in _cache
        if missing:
            try:
                saved = state_store.cache_get(key)
                if saved:
                    age = max(0, time.time() - saved[0])
                    if not isinstance(saved[1], dict):
                        raise ValueError("Invalid cached payload")
                    if age < 86400:
                        with _lock:
                            if key not in _cache:
                                _remember(key, time.monotonic() - age, saved[1])
            except (sqlite3.Error, OSError, ValueError, TypeError):
                storage_warning = "磁盘缓存读取失败，本次使用内存缓存与公开数据源"
    with _lock:
        entry = _cache.get(key)
        if entry and time.monotonic() - entry[0] < ttl:
            return copy.deepcopy(entry[1])
    with _loading(key):
        with _lock:
            entry = _cache.get(key)
            failure = _failures.get(key)
        if entry and time.monotonic() - entry[0] < ttl:
            return copy.deepcopy(entry[1])

        def unavailable(error_name, retry_after):
            if entry and time.monotonic() - entry[0] < max_age:
                result = copy.deepcopy(entry[1])
                result.update(stale=True, warning="数据源暂不可用，显示上次成功获取的真实数据",
                              refresh_error=error_name, retry_after=retry_after)
                if storage_warning:
                    result["cache_warning"] = storage_warning
                return result
            error = DataUnavailable(f"行情源暂不可用（{error_name}），请在{retry_after}秒后重试")
            error.retry_after = retry_after
            raise error

        if failure and failure[0] > time.monotonic():
            return unavailable(failure[2], max(1, math.ceil(failure[0] - time.monotonic())))
        try:
            result = loader()
        except Exception as exc:
            attempts = min((failure[1] if failure else 0) + 1, 4)
            delay = min(5 * 2 ** (attempts - 1), 40)
            with _lock:
                if key not in _failures and len(_failures) >= 256:
                    _failures.pop(min(_failures, key=lambda k: _failures[k][0]), None)
                _failures[key] = (time.monotonic() + delay, attempts, type(exc).__name__)
            return unavailable(type(exc).__name__, delay)
        result.update(mock=False, data_status="real", fetched_at=now(), stale=False)
        if _persistent:
            try:
                state_store.cache_put(key, time.time(), result)
            except (sqlite3.Error, OSError, ValueError, TypeError):
                storage_warning = "行情已获取，但磁盘缓存写入失败；重启后可能无法恢复本次行情"
        if storage_warning:
            result["cache_warning"] = storage_warning
        with _lock:
            _failures.pop(key, None)
            _remember(key, time.monotonic(), result)
        return result


def tx_shares(tx, volume):
    # Tencent quotes and K-lines already use shares on STAR, lots elsewhere.
    if volume is None or volume < 0:
        return None
    return round(volume * (1 if tx.startswith("sh68") else 100))


def financials(symbol):
    code = identity(symbol)["code"]
    def load():
        payload = json.loads(_request("https://datacenter-web.eastmoney.com/api/data/v1/get", {
            "reportName": "RPT_LICO_FN_CPD", "columns": "ALL",
            "filter": f'(SECURITY_CODE="{code}")', "pageSize": 4,
            "sortColumns": "REPORTDATE", "sortTypes": -1}, timeout=3))
        today = now()[:10]
        for row in (payload.get("result") or {}).get("data") or []:
            period = str(row.get("REPORTDATE") or "")[:10]
            disclosed = str(row.get("NOTICE_DATE") or "")[:10]
            if row.get("SECURITY_CODE") != code or not period or not period <= disclosed <= today:
                continue
            return {"report_date": period, "disclosed": disclosed, "source": "东方财富业绩报表",
                    "eps": number(row.get("BASIC_EPS")), "roe": number(row.get("WEIGHTAVG_ROE")),
                    "revenue_growth": number(row.get("YSTZ"))}
        raise DataUnavailable("暂无已披露的财报")
    return cached(("financials", code), 21600, load)


def with_financials(stock):
    try:
        data = financials(stock["symbol"])
    except DataUnavailable:
        return {**stock, "financial_warning": "财报暂未获取"}
    return {**stock, **{key: data[key] for key in ("eps", "roe", "revenue_growth")},
            "financial_date": data["report_date"], "financial_disclosed": data["disclosed"],
            "financial_source": data["source"], "financial_stale": data["stale"]}


def quote(symbol):
    ident = identity(symbol)
    def load():
        text = _request("https://qt.gtimg.cn/", {"q": ident["tx"]}, "gb18030")
        fields = text.split('"')[1].split("~")
        if len(fields) < 47 or not number(fields[3]) or (re.fullmatch(r"\d{6}", fields[2]) and fields[2] != ident["code"]):
            raise DataUnavailable("没有可用报价")
        detail = fields[35].split("/")
        amount = number(detail[2]) if len(detail) == 3 else None
        if amount is None and number(fields[37]) is not None:
            amount = round(float(fields[37]) * 10000, 2)
        stamp = datetime.strptime(fields[30], "%Y%m%d%H%M%S").replace(tzinfo=SHANGHAI).isoformat()
        limit_up = number(fields[47]) if len(fields) > 48 else None
        limit_down = number(fields[48]) if len(fields) > 48 else None
        price = number(fields[3])
        limit_status = "涨停" if limit_up and abs(price - limit_up) <= .005 else "跌停" if limit_down and abs(price - limit_down) <= .005 else None
        return {**ident, "name": fields[1], "price": number(fields[3]), "previous_close": number(fields[4]),
                "open": number(fields[5]), "volume": tx_shares(ident["tx"], number(fields[6])),
                "change": number(fields[31]), "change_percent": number(fields[32]),
                "high": number(fields[33]), "low": number(fields[34]),
                "amount": amount, "turnover_rate": number(fields[38]),
                "pe_ratio": number(fields[39]), "market_cap": number(fields[45], 0) * 1e8,
                "pb_ratio": number(fields[46]), "currency": "CNY", "data_as_of": stamp,
                "limit_up": limit_up, "limit_down": limit_down, "limit_status": limit_status,
                "source": "腾讯证券公开行情", "volume_unit": "股", "amount_unit": "元",
                "note": "公开行情可能延迟；非交易时段显示最近报价，以源时间为准"}
    if __package__:
        from .trading_status import annotate
    else:
        from trading_status import annotate
    return annotate(cached(("quote_v2", ident["code"]), 10, load, max_age=600), lookup=True)


def parse_em_bars(lines):
    bars = []
    for line in lines:
        fields = line.split(",")
        if len(fields) < 7:
            continue
        bar = dict(zip(("time", "open", "close", "high", "low", "volume", "amount"),
                       [fields[0]] + [number(x) for x in fields[1:7]]))
        if any(bar[k] is None or bar[k] <= 0 for k in ("open", "close", "high", "low")):
            continue
        if bar["volume"] is None or bar["volume"] < 0:
            continue
        if not bar["low"] <= min(bar["open"], bar["close"]) <= max(bar["open"], bar["close"]) <= bar["high"]:
            continue
        bar["volume"] *= 100  # Eastmoney returns hands, API consistently returns shares.
        bar["change_percent"] = number(fields[8]) if len(fields) > 8 else None
        bar["turnover_rate"] = number(fields[10]) if len(fields) > 10 else None
        bars.append(bar)
    return sorted({b["time"]: b for b in bars}.values(), key=lambda b: b["time"])


def em_history(secid, period="day", adjust="none", count=440):
    params = {"secid": secid, "fields1": "f1,f2,f3,f4,f5,f6", "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
              "klt": "101" if period == "day" else period, "fqt": {"none": 0, "qfq": 1, "hfq": 2}[adjust],
              "beg": "0", "end": "20500101", "lmt": count}
    if period == "1":
        params = {"secid": secid, "fields1": "f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f11,f12,f13",
                  "fields2": "f51,f52,f53,f54,f55,f56,f57,f58", "ndays": 5, "iscr": 0}
        payload = _json("https://push2his.eastmoney.com/api/qt/stock/trends2/get", params).get("data") or {}
        bars = parse_em_bars(payload.get("trends") or [])
    else:
        payload = _json("https://push2his.eastmoney.com/api/qt/stock/kline/get", params).get("data") or {}
        bars = parse_em_bars(payload.get("klines") or [])
    if payload.get("code") and str(payload["code"]) != secid.split(".")[-1]:
        raise DataUnavailable("行情代码不匹配")
    if not bars:
        raise DataUnavailable("没有可用 K 线，请检查股票代码或停牌状态")
    return bars, payload.get("name", ""), "东方财富公开行情"


def tx_history(ident, period, adjust, count):
    if period != "day" and adjust != "none":
        raise DataUnavailable("备用源不支持此周期/复权组合")
    if period == "day":
        adj = "" if adjust == "none" else adjust
        data = _json("https://web.ifzq.gtimg.cn/appstock/app/fqkline/get",
                     {"param": f"{ident['tx']},day,,,{min(count, 640)},{adj}"})
        payload = data["data"][ident["tx"]]
        rows = payload.get(adj + "day") or []
    else:
        data = _json("https://ifzq.gtimg.cn/appstock/app/kline/mkline",
                     {"param": f"{ident['tx']},m{period},,{min(count, 640)}"})
        payload = data["data"][ident["tx"]]
        rows = payload.get("m" + period) or []
    bars = []
    for row in rows:
        t = row[0] if period == "day" else datetime.strptime(row[0], "%Y%m%d%H%M").strftime("%Y-%m-%d %H:%M")
        o, c, h, low, v = [number(x) for x in row[1:6]]
        if (None in (o, c, h, low, v) or min(o, c, h, low) <= 0 or v < 0
                or not low <= min(o, c) <= max(o, c) <= h):
            continue
        bars.append({"time": t, "open": o, "close": c, "high": h, "low": low,
                     "volume": tx_shares(ident["tx"], v), "amount": None, "change_percent": None, "turnover_rate": None})
    if not bars:
        raise DataUnavailable("备用源没有数据")
    qt = (payload.get("qt") or {}).get(ident["tx"], [])
    return sorted(bars, key=lambda b: b["time"]), qt[1] if len(qt) > 1 else "", "腾讯证券公开行情（备用源）"


def sina_minutes(ident, period, count):
    rows = json.loads(_request("https://quotes.sina.cn/cn/api/json_v2.php/CN_MarketDataService.getKLineData",
                     {"symbol": ident["tx"], "scale": period, "ma": "no", "datalen": count}, timeout=4))
    bars = {}
    for row in rows or []:
        t = datetime.strptime(row["day"], "%Y-%m-%d %H:%M:%S").strftime("%Y-%m-%d %H:%M")
        o, c, h, low, v = (number(row.get(k)) for k in ("open", "close", "high", "low", "volume"))
        if (None in (o, c, h, low, v) or v < 0 or
                not 0 < low <= min(o, c) <= max(o, c) <= h):
            continue
        bars[t] = dict(time=t, open=o, close=c, high=h, low=low, volume=v,
                       amount=number(row.get("amount")), change_percent=None, turnover_rate=None)
    if not bars:
        raise DataUnavailable("新浪分钟行情不可用")
    return [bars[t] for t in sorted(bars)], "", "新浪财经分钟行情"


def sina_daily(ident, count):
    """Read daily OHLCV from Sina when the primary BSE feed is incomplete."""
    rows = json.loads(_request("https://quotes.sina.cn/cn/api/json_v2.php/CN_MarketDataService.getKLineData",
                     {"symbol": ident["tx"], "scale": "240", "ma": "no", "datalen": min(count, 1000)}, timeout=4))
    bars = {}
    for row in rows or []:
        day = str(row.get("day") or "")[:10]
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
            continue
        o, c, h, low, v = (number(row.get(k)) for k in ("open", "close", "high", "low", "volume"))
        if (None in (o, c, h, low, v) or v < 0 or
                not 0 < low <= min(o, c) <= max(o, c) <= h):
            continue
        bars[day] = dict(time=day, open=o, close=c, high=h, low=low,
                         volume=v, amount=number(row.get("amount")),
                         change_percent=None, turnover_rate=None)
    if not bars:
        raise DataUnavailable("新浪日线备用源没有可用数据")
    return [bars[day] for day in sorted(bars)], "", "新浪财经日线（备用源）"


def ak_history(ident, period, adjust):
    try:
        import akshare as ak
    except ImportError as exc:
        raise DataUnavailable("尚未安装 AkShare，请安装 backend/requirements-akshare.txt") from exc
    adj = "" if adjust == "none" else adjust
    if period == "day":
        fn = getattr(ak, "stock_zh_a_hist_em", None) or getattr(ak, "stock_zh_a_hist")
        frame = fn(symbol=ident["code"], period="daily", start_date="20200101", end_date="20500101", adjust=adj)
    else:
        frame = ak.stock_zh_a_hist_min_em(symbol=ident["code"], period=period, adjust=adj)
    lines = []
    for row in frame.to_dict("records"):
        lines.append(",".join(str(row.get(k, "")) for k in
                              (("日期" if period == "day" else "时间"), "开盘", "收盘", "最高", "最低", "成交量", "成交额", "振幅", "涨跌幅", "涨跌额", "换手率")))
    bars = parse_em_bars(lines)
    if not bars:
        raise DataUnavailable("AkShare 没有返回数据")
    return bars, "", "AkShare / 东方财富"


def features(bars, code, name="", period="day", adjust="none"):
    """All windows are trailing; no future bars enter an indicator or volume test."""
    closes = []
    volumes = []
    ema12 = ema26 = dea = None
    gain = loss = None
    for i, bar in enumerate(bars):
        close = bar["close"]
        previous = closes[-1] if closes else None
        closes.append(close)
        for window in (5, 10, 20, 60):
            bar[f"ma{window}"] = round(sum(closes[-window:]) / window, 6) if len(closes) >= window else None
        mid = bar["ma20"]
        std = math.sqrt(sum((x - sum(closes[-20:]) / 20) ** 2 for x in closes[-20:]) / 20) if mid is not None else None
        bar["boll_mid"] = mid
        bar["boll_upper"] = round(mid + 2 * std, 6) if mid is not None else None
        bar["boll_lower"] = round(mid - 2 * std, 6) if mid is not None else None
        ema12 = close if ema12 is None else close * 2 / 13 + ema12 * 11 / 13
        ema26 = close if ema26 is None else close * 2 / 27 + ema26 * 25 / 27
        dif = ema12 - ema26
        dea = dif if dea is None else dif * .2 + dea * .8
        bar.update(dif=round(dif, 6), dea=round(dea, 6), macd=round(2 * (dif - dea), 6))
        if previous is not None:
            delta = close - previous
            if i < 14:
                pass
            elif i == 14:
                deltas = [closes[j] - closes[j-1] for j in range(1, 15)]
                gain = sum(max(d, 0) for d in deltas) / 14
                loss = sum(max(-d, 0) for d in deltas) / 14
            else:
                gain = (gain * 13 + max(delta, 0)) / 14
                loss = (loss * 13 + max(-delta, 0)) / 14
        bar["rsi14"] = None if gain is None else round(50 if gain == loss == 0 else 100 if loss == 0 else 100 - 100 / (1 + gain / loss), 6)
        avg_volume = sum(volumes[-20:]) / 20 if len(volumes) >= 20 else None
        ratio = bar["volume"] / avg_volume if avg_volume else None
        bar["volume_ratio20"] = round(ratio, 3) if ratio is not None else None
        bar["return_percent"] = round((close / previous - 1) * 100, 4) if previous else None
        bar["signals"] = []
        # Minute bars have strong intraday seasonality: do not apply daily volume rules.
        if period == "day" and ratio is not None and ratio >= 2:
            bar["signals"].append("异常放量")
        # Historical ST/IPO/corporate-action rules require dated security metadata.
        # Label price-limit inferences honestly; never assert an official limit hit.
        if period == "day" and adjust == "none" and previous and i >= 5:
            rate = .30 if code.startswith(("4", "8", "92")) else .20 if code.startswith(("30", "68")) else .05 if "ST" in name.upper() else .10
            cent = lambda x: float(Decimal(str(x)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
            pct = bar.get("change_percent")
            # Corporate actions can change the official reference price. Do not
            # reconstruct a cent-precise limit from a rounded percentage return.
            comparable = pct is None or abs(pct - (close / previous - 1) * 100) <= .05
            up, down = cent(previous * (1 + rate)), cent(previous * (1 - rate))
            if comparable and abs(close - up) <= .005:
                bar["signals"].append("疑似涨停")
            elif comparable and abs(close - down) <= .005:
                bar["signals"].append("疑似跌停")
        volumes.append(bar["volume"])
    return bars


def history(symbol, period="day", adjust="none", limit=320):
    ident = identity(symbol)
    if period not in {"day", "1", "5", "15", "30", "60"}:
        raise ValueError("周期必须为 day、1、5、15、30、60")
    if adjust not in {"none", "qfq", "hfq"}:
        raise ValueError("复权必须为 none、qfq、hfq")
    if period == "1" and adjust != "none":
        raise ValueError("1 分钟线仅支持不复权")
    limit = int(limit)
    if not 30 <= limit <= 640:
        raise ValueError("K 线数量必须在 30–640 之间")
    provider = os.environ.get("STOCKLENS_MARKET_PROVIDER", "public")
    if provider not in {"public", "akshare"}:
        raise ValueError("STOCKLENS_MARKET_PROVIDER 仅支持 public 或 akshare")
    def load():
        fallback = None
        if provider == "akshare":
            bars, name, source = ak_history(ident, period, adjust)
        else:
            try:
                bars, name, source = em_history(ident["secid"], period, adjust, min(760, limit + 120))
            except Exception:
                try:
                    bars, name, source = tx_history(ident, period, adjust, limit + 120)
                except Exception:
                    if period == "day" or adjust != "none":
                        raise
                    bars, name, source = sina_minutes(ident, period, limit + 120)
                fallback = f"东方财富暂不可用，已切换备用源{source.removesuffix('（备用源）')}"
            if (period == "day" and ident["exchange"] == "BSE" and
                    len(bars) < min(limit, 30)):
                try:
                    alternative, alternative_name, alternative_source = sina_daily(ident, limit + 120)
                    if len(alternative) > len(bars):
                        bars, name, source = alternative, alternative_name, alternative_source
                        fallback = "北交所主行情历史覆盖不足，已切换至新浪财经日线备用源"
                except Exception:
                    pass
        if not name:
            try:
                name = quote(ident["code"])["name"]
            except DataUnavailable:
                pass
        features(bars, ident["code"], name, period, adjust)
        return {**ident, "name": name, "period": period, "adjust": adjust, "items": bars[-limit:],
                "source": source, "fallback": fallback, "data_as_of": bars[-1]["time"],
                "timezone": "Asia/Shanghai", "volume_unit": "股", "amount_unit": "元",
                "indicator_parameters": {"ma": [5, 10, 20, 60], "boll": [20, 2], "macd": [12, 26, 9], "rsi": 14},
                "signal_note": ("分钟线按来源的时间区间统计，最新一根可能尚未结束。不同来源的分时价格和成交量可能有差异。" if period != "day" else
                                "放量为当日成交量/此前20日均量≥2。盘中日线未收盘。涨跌停按当前板块和ST状态推断，标记仅为疑似，复权日线不标涨跌停。")}
    return cached(("history_v2", ident["code"], period, adjust, limit, provider), 60 if period == "day" else 15,
                  load, max_age=86400 if period == "day" else 300)


def flow_snapshot(symbol):
    ident = identity(symbol)
    def load():
        raw = _request("https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/MoneyFlow.ssi_ssfx_flzjtj",
                       {"daima": ident["tx"]}, encoding="gb18030", timeout=3)
        data = json.loads(raw)
        net = number(data.get("netamount"))
        if net is None or not data.get("name"):
            raise DataUnavailable("暂无资金快照")
        return {"net": net, "name": data["name"], "source": "新浪财经", "amount_unit": "元"}
    result = cached(("flow_snapshot", ident["code"]), 15, load)
    if result["stale"]:
        raise DataUnavailable("资金快照过期")
    return result


def ths_flow(code):
    html = _request(f"https://f10.10jqka.com.cn/{code}/funds/", timeout=4)
    title = re.search(r"<title>([^<]*)</title>", html, re.I)
    if not title or code not in title.group(1) or "资金流向" not in title.group(1):
        raise DataUnavailable("资金页面代码不符")
    table = html.rpartition("历史资金数据一览")[2].partition("</table>")[0]
    table = re.sub(r"<!--.*?-->", "", table, flags=re.S)
    if not all(label in table for label in ("5日主力净额", "大单(主力)", "中单", "小单")):
        raise DataUnavailable("资金表头不匹配")
    items = {}
    for tr in re.findall(r"<tr\b[^>]*>(.*?)</tr>", table, re.S):
        cells = [re.sub("<[^>]*>", "", x).strip().replace(",", "")
                 for x in re.findall(r"<td\b[^>]*>(.*?)</td>", tr, re.S)]
        if len(cells) != 11 or not re.fullmatch(r"\d{8}", cells[0]):
            continue
        day = datetime.strptime(cells[0], "%Y%m%d").date().isoformat()
        def yuan(i):
            value = number(cells[i])
            return round(value * 10000, 2) if value is not None else None
        if yuan(5) is not None and day <= now()[:10]:
            items[day] = dict(time=day, main=yuan(5), main_ratio=number(cells[6].rstrip("%")),
                              medium=yuan(7), small=yuan(9), large=None, super_large=None)
    if not items:
        raise DataUnavailable("同花顺没有可用的历史资金记录")
    return {"items": [items[d] for d in sorted(items)], "source": "同花顺历史资金",
            "amount_unit": "元", "data_as_of": max(items), "fallback": "同花顺大单口径",
            "note": "同花顺以大单净额统计主力资金，未单列超大单。与东方财富口径不同，当日数据可能尚未收盘。"}


def fund_flow(symbol):
    ident = identity(symbol)
    def fetch_flow():
        payload = json.loads(_request("https://push2his.eastmoney.com/api/qt/stock/fflow/daykline/get", {
            "lmt": 60, "klt": 101, "secid": ident["secid"], "ut": "b2884a393a59ad64002292a3e90d46a5",
            "fields1": "f1,f2,f3,f7",
            "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61,f62,f63"},
            timeout=8 if ident["exchange"] == "BSE" else 3)).get("data") or {}
        if payload.get("code") != ident["code"]:
            raise DataUnavailable("资金代码不匹配")
        items = []
        for line in payload.get("klines") or []:
            f = line.split(",")
            if len(f) >= 11:
                items.append({"time": f[0], **dict(zip(("main", "small", "medium", "large", "super_large", "main_ratio"),
                                                        [number(x) for x in f[1:7]]))})
        items = [row for row in items if row["main"] is not None]
        if not items:
            raise DataUnavailable("资金流数据不可用")
        return {"items": items, "source": "东方财富资金流向", "amount_unit": "元", "data_as_of": items[-1]["time"],
                "note": "主力=大单+超大单；按数据源成交单分类统计，不代表可核实的机构持仓变化"}
    code = ident["code"]
    try:
        primary = cached(("fund", code), 60, fetch_flow)
        if not primary["stale"]:
            return primary
    except DataUnavailable:
        primary = None
    try:
        alternate = cached(("ths_flow", code), 120, lambda: ths_flow(code))
    except DataUnavailable:
        if primary:
            return primary
        raise
    if primary and primary["data_as_of"] > alternate["data_as_of"]:
        return primary
    return alternate


def boards():
    def load():
        params = {"pn": 1, "pz": 100, "po": 1, "np": 1, "fltt": 2, "invt": 2, "fid": "f12",
                  "fs": "m:90 t:2", "fields": "f12,f14,f3"}
        url = "https://17.push2.eastmoney.com/api/qt/clist/get"
        payload = _json(url, params).get("data") or {}
        rows = payload.get("diff") or []
        if isinstance(rows, dict):
            rows = list(rows.values())
        total = int(payload.get("total") or len(rows))
        if total > len(rows) and rows:
            pages = range(2, min(20, math.ceil(total / len(rows))) + 1)
            with ThreadPoolExecutor(max_workers=4) as pool:
                for extra in pool.map(lambda page: _json(url, {**params, "pn": page}).get("data") or {}, pages):
                    diff = extra.get("diff") or []
                    rows.extend(diff.values() if isinstance(diff, dict) else diff)
        items = [{"code": r["f12"], "name": r["f14"], "change_percent": number(r.get("f3"))}
                 for r in rows if re.fullmatch(r"BK\d{4}", str(r.get("f12", "")))]
        items = list({item["code"]: item for item in items}.values())
        if not items:
            raise DataUnavailable("行业板块列表不可用")
        return {"items": items, "source": "东方财富行业板块"}
    return cached(("boards",), 3600, load)


def industry(symbol):
    ident = identity(symbol)
    def load():
        payload = _json("https://datacenter.eastmoney.com/securities/api/data/v1/get", {
            "reportName": "RPT_F10_CORETHEME_BOARDTYPE", "columns": "ALL",
            "filter": f'(SECURITY_CODE="{ident["code"]}")', "pageSize": 100, "pageNumber": 1})
        result = payload.get("result") or {}
        if not payload.get("success") or not isinstance(result.get("data"), list):
            raise DataUnavailable("行业归属暂未获取")
        if int(result.get("pages") or 1) > 1:
            raise DataUnavailable("行业归属响应不完整")
        rows = [row for row in result["data"] if row.get("SECURITY_CODE") == ident["code"]
                and row.get("BOARD_TYPE") == "行业"
                and re.fullmatch(r"BK\d{4}", str(row.get("NEW_BOARD_CODE", "")))
                and row.get("BOARD_NAME")]
        # Use only an explicit industry classification, never a concept/theme.
        rows.sort(key=lambda row: (-int(row.get("BOARD_LEVEL") or 0), row["NEW_BOARD_CODE"]))
        selected = rows[0] if rows else None
        return {**ident, "matched": bool(selected), "board": selected["NEW_BOARD_CODE"] if selected else None,
                "parents": [r["BOARD_NAME"] for r in rows
                            if int(r.get("BOARD_LEVEL") or 0) < int(selected.get("BOARD_LEVEL") or 0)],
                "parent_codes": {r["BOARD_NAME"]: r["NEW_BOARD_CODE"] for r in rows
                                 if int(r.get("BOARD_LEVEL") or 0) < int(selected.get("BOARD_LEVEL") or 0)},
                "name": selected["BOARD_NAME"] if selected else None,
                "level": selected.get("BOARD_LEVEL") if selected else None,
                "source": "东方财富公司行业分类"}
    return cached(("industry_v3", ident["code"]), 21600, load)


def benchmark_history(limit):
    def load():
        try:
            bars, name, source = em_history("1.000300", "day", "none", limit)
        except Exception:
            bars, name, source = tx_history({"tx": "sh000300"}, "day", "none", limit)
        bars = bars[-limit:]
        return {"items": bars, "name": "沪深300", "source": source,
                "data_as_of": bars[-1]["time"]}
    return cached(("benchmark", "000300", limit), 60, load)


def industry_board_name(board):
    def load():
        payload = _json("https://datacenter.eastmoney.com/securities/api/data/v1/get", {
            "reportName": "RPT_F10_CORETHEME_BOARDTYPE", "columns": "BOARD_NAME,BOARD_TYPE,NEW_BOARD_CODE",
            "filter": f'(NEW_BOARD_CODE="{board}")(BOARD_TYPE="行业")', "pageSize": 1, "pageNumber": 1})
        rows = (payload.get("result") or {}).get("data") or []
        if not payload.get("success") or not rows or rows[0].get("NEW_BOARD_CODE") != board or rows[0].get("BOARD_TYPE") != "行业":
            raise DataUnavailable("未取得可靠的行业名称")
        return {"name": rows[0]["BOARD_NAME"]}
    return cached(("industry_board_name", board), 21600, load)["name"]


def ths_industries():
    class IndustryLinks(HTMLParser):
        def __init__(self):
            super().__init__()
            self.code, self.parts, self.items = None, [], {}
        def handle_starttag(self, tag, attrs):
            if tag == "a":
                href = dict(attrs).get("href", "")
                match = re.fullmatch(r"(?:https?://q\.10jqka\.com\.cn)?/thshy/detail/code/(\d{6})/", href)
                self.code, self.parts = match[1] if match else None, []
        def handle_data(self, data):
            if self.code:
                self.parts.append(data)
        def handle_endtag(self, tag):
            if tag == "a" and self.code:
                name = "".join(self.parts).strip()
                if name:
                    self.items[self.code] = {"code": self.code, "name": name}
                self.code = None
    def load():
        parser = IndustryLinks()
        parser.feed(_request("https://q.10jqka.com.cn/thshy/detail/code/881272/", encoding="gb18030"))
        if not parser.items:
            raise DataUnavailable("同花顺行业目录未返回数据")
        return {"items": list(parser.items.values())}
    return cached(("ths_industries",), 21600, load)["items"]


def ths_sector_history(board, limit, reference_name=None):
    requested_name = reference_name or industry_board_name(board)
    # Ignore only the explicit classification-level suffix, never fuzzy-match
    # unrelated industries or substitute a concept for an industry.
    canonical = lambda name: re.sub(r"(?:III|II|I)$", "", unicodedata.normalize("NFKC", name).strip())
    matches = [item for item in ths_industries() if canonical(item["name"]) == canonical(requested_name)]
    if len(matches) != 1:
        raise DataUnavailable("没有名称明确对应的同花顺行业指数")
    selected = matches[0]
    def load():
        year = datetime.now(SHANGHAI).year
        def annual(y):
            prefix = f"quotebridge_v4_line_bk_{selected['code']}_01_{y}"
            try:
                raw = _request(f"https://d.10jqka.com.cn/v4/line/bk_{selected['code']}/01/{y}.js", encoding="gb18030").strip()
            except HTTPError as exc:
                if exc.code == 404:
                    return []
                raise
            # Decode JSONP as data; never execute remote JavaScript.
            match = re.fullmatch(re.escape(prefix) + r"\((.*)\);?", raw, re.S)
            if not match:
                raise DataUnavailable("行业历史响应格式不正确")
            payload = json.loads(match[1])
            rows = []
            for line in str(payload.get("data") or "").split(";"):
                fields = line.split(",")
                if len(fields) < 5:
                    continue
                day = datetime.strptime(fields[0], "%Y%m%d").date()
                if day.year != y or day > datetime.now(SHANGHAI).date():
                    continue
                o, h, low, close = [number(value) for value in fields[1:5]]
                if None in (o, h, low, close) or not 0 < low <= min(o, close) <= max(o, close) <= h:
                    continue
                rows.append({"time": day.isoformat(), "open": o, "high": h, "low": low, "close": close})
            return rows
        years = range(year, year - max(3, math.ceil(limit / 200) + 1), -1)
        with ThreadPoolExecutor(max_workers=3) as pool:
            batches = list(pool.map(annual, years))
        bars = sorted({bar["time"]: bar for batch in batches for bar in batch}.values(), key=lambda bar: bar["time"])[-limit:]
        if len(bars) < 2:
            raise DataUnavailable("行业历史有效交易日不足")
        return {"items": bars, "name": selected["name"] + "（同花顺）", "source": "同花顺行业指数",
                "requested_name": requested_name, "provider_code": selected["code"],
                "data_as_of": bars[-1]["time"],
                "method_note": f"所选{requested_name}采用同花顺{selected['name']}行业指数作参考，成分股与权重口径可能不同。"}
    return cached(("ths_sector", selected["code"], board, limit), 60, load)


def sector_history(board, limit):
    def load():
        try:
            bars, name, source = em_history("90." + board, "day", "none", limit)
        except Exception:
            result = ths_sector_history(board, limit)
            return {**result, "component_stale": result.get("stale", False)}
        return {"items": bars[-limit:], "name": name or board, "source": source,
                "data_as_of": bars[-1]["time"]}
    return cached(("sector_v2", board, limit), 60, load)


def chip_index(limit):
    # CNI 980017 is an industry reference, not an Eastmoney sub-industry series.
    def load():
        rows = json.loads(_request("https://quotes.sina.cn/cn/api/json_v2.php/CN_MarketDataService.getKLineData",
                          {"symbol":"sz980017", "scale":240, "ma":"no", "datalen":limit}, timeout=4))
        closes = {}
        for row in rows or []:
            day = datetime.strptime(row["day"], "%Y-%m-%d").date().isoformat()
            if day <= now()[:10] and number(row.get("close"), 0) > 0:
                closes[day] = float(row["close"])
        if len(closes) < 2:
            raise DataUnavailable("国证半导体芯片指数历史不足")
        return {"items":[{"time":d,"close":closes[d]} for d in sorted(closes)[-limit:]],
                "source":"新浪财经指数行情", "name":"国证半导体芯片（980017）", "data_as_of":max(closes)}
    return cached(("cni", "980017", limit), 1800, load)


def comparison_sector(code, board, limit):
    try:
        return sector_history(board, limit)
    except DataUnavailable:
        classification = industry(code)
        if classification["board"] != board:
            raise
        parents = classification.get("parents", [])
        for parent in parents:
            if parent == "电子" and ("半导体" in parents or classification["name"] == "半导体"):
                try:
                    result = chip_index(limit)
                except DataUnavailable:
                    pass
                else:
                    return {**result, "component_stale": result.get("stale") or classification.get("stale"),
                            "method_note": f"{classification['name']}指数暂不可用，参考国证半导体芯片指数（980017），成分及权重不同。"}
            # THS groups passenger and commercial vehicle manufacturers together.
            reference = "汽车整车" if parent == "乘用车" else parent
            try:
                result = ths_sector_history(board, limit, reference)
            except DataUnavailable:
                parent_code = classification.get("parent_codes", {}).get(parent)
                if not parent_code:
                    continue
                try:
                    result = sector_history(parent_code, limit)
                except DataUnavailable:
                    continue
            return {**result, "component_stale": result.get("stale") or classification.get("stale"),
                    "method_note": f"细分行业{classification['name']}历史不可用，参考较宽行业指数{result['name']}，成分及权重不同。"}
        raise


def _comparison_stock(ident, limit):
    for adjust in ("qfq", "none"):
        try:
            result = history(ident["code"], "day", adjust, limit)
            if len(result["items"]) >= 2:
                return result, adjust
        except DataUnavailable:
            continue
    rows = _json("https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/CN_MarketData.getKLineData",
                 {"symbol": ident["tx"], "scale": 240, "ma": "no", "datalen": limit})
    items = [{"time": row["day"], "close": float(row["close"])}
             for row in rows or [] if number(row.get("close"), 0) > 0]
    if len(items) < 2:
        raise DataUnavailable("个股交易日不足")
    return {"items": items, "source": "新浪财经日线", "name": ident["code"]}, "none"


def comparison(symbol, board="", limit=320):
    ident = identity(symbol)
    if board and not re.fullmatch(r"BK\d{4}", board):
        raise ValueError("板块代码必须为 BK 加四位数字")
    limit = int(limit)
    if not 30 <= limit <= 640:
        raise ValueError("对比数量必须在 30–640 之间")
    def load():
        # Context failures do not prevent the primary stock chart from loading.
        jobs = {"stock": lambda: _comparison_stock(ident, limit),
                "benchmark": lambda: benchmark_history(limit)}
        if board:
            jobs["sector"] = lambda: comparison_sector(ident["code"], board, limit)
        results, errors = {}, {}
        with ThreadPoolExecutor(max_workers=3) as pool:
            futures = {pool.submit(fn): key for key, fn in jobs.items()}
            for future in as_completed(futures):
                key = futures[future]
                try:
                    result = future.result()
                    results[key] = result
                except Exception as exc:
                    errors[key] = str(exc)
        if "stock" not in results or "benchmark" not in results:
            raise DataUnavailable("个股或沪深300对比数据不可用")
        results["stock"], adjust = results["stock"]
        adjustment = "前复权" if adjust == "qfq" else "不复权（前复权不足，除权除息可能影响涨跌幅）"
        keys = [key for key in ("stock", "benchmark", "sector") if key in results]
        maps = {key: {b["time"][:10]: b["close"] for b in value["items"]} for key, value in results.items()}
        dates = sorted(set.intersection(*(set(m) for m in maps.values())))
        if len(dates) < 2 and "sector" in keys:
            keys.remove("sector")
            errors["sector"] = "行业共同交易日不足"
            dates = sorted(set(maps["stock"]) & set(maps["benchmark"]))
        if len(dates) < 2:
            raise DataUnavailable("共同交易日不足")
        series = []
        for key in keys:
            start = maps[key][dates[0]]
            series.append({"key": key, "name": "沪深300" if key == "benchmark" else results[key].get("name") or ident["code"],
                           "source": results[key]["source"], "stale": results[key].get("stale", False) or results[key].get("component_stale", False),
                           "items": [round((maps[key][date] / start - 1) * 100, 4) for date in dates]})
        return {"dates": dates, "series": series, "errors": errors, "board": board,
                "baseline": dates[0], "source": " / ".join(dict.fromkeys(results[key]["source"].replace("（备用源）", "") for key in keys)), "data_as_of": dates[-1],
                "note": "共同交易日起点归零；个股" + adjustment + "、沪深300" + ("及行业价格指数" if "sector" in keys else "") + "，非含分红总收益。" + (results["sector"].get("method_note", "") if "sector" in keys else ""),
                "component_stale": any(s["stale"] for s in series)}
    return cached(("comparison_v4", ident["code"], board, limit), 60, load)
