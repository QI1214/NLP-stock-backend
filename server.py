"""Dependency-free StockLens API with mock quotes and live A-share research feeds."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from datetime import datetime
from urllib.parse import urlparse, unquote, parse_qs
import json
import math
import random
import re
import os
import sys
import socket
import sqlite3
from time import monotonic
from concurrent.futures import ThreadPoolExecutor
if __package__:
    from .intel import fetch_eastmoney, detail_items, ingest_detail
    from .intel import ingest as ingest_intel, list_items as list_intel, lookup_a_share, initialize_storage, storage_status, enrich_stored
    from .scheduler import start as start_intel_scheduler, status as intel_scheduler_status
    from .intel_jobs import jobs as intel_jobs, JobStorageUnavailable, QueueFull
    from . import market_data, catalog, research, scanner, debate, forecast
else:
    from intel import fetch_eastmoney, detail_items, ingest_detail
    from intel import ingest as ingest_intel, list_items as list_intel, lookup_a_share, initialize_storage, storage_status, enrich_stored
    from scheduler import start as start_intel_scheduler, status as intel_scheduler_status
    from intel_jobs import jobs as intel_jobs, JobStorageUnavailable, QueueFull
    import market_data
    import catalog
    import research
    import scanner
    import debate
    import forecast

HOST = os.environ.get("HOST", "127.0.0.1")
PORT = int(os.environ.get("PORT", "8000"))

STOCKS = {
    "AAPL": ("Apple Inc.", "苹果公司", 189.84, 0.0214, "NASDAQ"),
    "TSLA": ("Tesla, Inc.", "特斯拉", 248.50, -0.0132, "NASDAQ"),
    "MSFT": ("Microsoft Corporation", "微软", 420.72, 0.0086, "NASDAQ"),
    "AMZN": ("Amazon.com, Inc.", "亚马逊", 178.15, -0.0043, "NASDAQ"),
    "GOOGL": ("Alphabet Inc.", "谷歌 A", 156.37, 0.0112, "NASDAQ"),
    "META": ("Meta Platforms, Inc.", "Meta", 505.95, 0.0187, "NASDAQ"),
    "BABA": ("Alibaba Group", "阿里巴巴", 77.62, -0.0091, "NYSE"),
    "600519.SS": ("Kweichow Moutai", "贵州茅台", 1688.00, 0.0074, "SSE"),
    "NVDA": ("NVIDIA Corporation", "英伟达", 875.28, 0.0348, "NASDAQ"),
    "300750.SZ": ("CATL", "宁德时代", 192.60, 0.0182, "SZSE"),
    "601318.SS": ("Ping An Insurance", "中国平安", 48.32, -0.0061, "SSE"),
    "000333.SZ": ("Midea Group", "美的集团", 69.80, 0.0095, "SZSE"),
    "00700.HK": ("Tencent Holdings", "腾讯控股", 382.40, 0.0153, "HKEX"),
    "09988.HK": ("Alibaba Group", "阿里巴巴", 83.15, 0.0121, "HKEX"),
    "00941.HK": ("China Mobile", "中国移动", 74.25, -0.0032, "HKEX"),
    "JPM": ("JPMorgan Chase", "摩根大通", 198.25, 0.0064, "NYSE"),
    "V": ("Visa Inc.", "Visa", 272.60, 0.0081, "NYSE"),
    "COST": ("Costco Wholesale", "好市多", 812.75, -0.0028, "NASDAQ"),
    "AMD": ("Advanced Micro Devices", "超威半导体", 164.25, 0.0191, "NASDAQ"),
    "NFLX": ("Netflix, Inc.", "奈飞", 628.40, 0.0104, "NASDAQ"),
    "ORCL": ("Oracle Corporation", "甲骨文", 124.30, -0.0037, "NYSE"),
    "KO": ("Coca-Cola Company", "可口可乐", 62.18, 0.0024, "NYSE"),
    "DIS": ("Walt Disney Company", "迪士尼", 104.65, -0.0072, "NYSE"),
    "XOM": ("Exxon Mobil Corporation", "埃克森美孚", 116.80, 0.0048, "NYSE"),
    "WMT": ("Walmart Inc.", "沃尔玛", 65.72, 0.0061, "NYSE"),
    "600036.SS": ("China Merchants Bank", "招商银行", 34.18, 0.0055, "SSE"),
    "601899.SS": ("Zijin Mining", "紫金矿业", 17.82, 0.0132, "SSE"),
    "002594.SZ": ("BYD Company", "比亚迪", 226.40, 0.0108, "SZSE"),
    "000651.SZ": ("Gree Electric", "格力电器", 41.25, -0.0042, "SZSE"),
    "601012.SS": ("LONGi Green Energy", "隆基绿能", 19.60, -0.0124, "SSE"),
    "002415.SZ": ("Hikvision", "海康威视", 33.48, 0.0036, "SZSE"),
    "600030.SS": ("CITIC Securities", "中信证券", 19.88, 0.0089, "SSE"),
    "600900.SS": ("China Yangtze Power", "长江电力", 27.42, 0.0021, "SSE"),
    "601166.SS": ("Industrial Bank", "兴业银行", 16.72, -0.0018, "SSE"),
    "000858.SZ": ("Wuliangye Yibin", "五粮液", 142.10, 0.0047, "SZSE"),
    "601888.SS": ("China Tourism Group Duty Free", "中国中免", 79.16, -0.0068, "SSE"),
    "00981.HK": ("SMIC", "中芯国际", 17.36, 0.0215, "HKEX"),
    "03690.HK": ("Meituan", "美团", 116.20, -0.0082, "HKEX"),
    "01810.HK": ("Xiaomi Corporation", "小米集团", 18.44, 0.0163, "HKEX"),
    "09618.HK": ("JD.com", "京东集团", 112.50, 0.0078, "HKEX"),
    "01299.HK": ("AIA Group", "友邦保险", 64.35, -0.0029, "HKEX"),
    "00005.HK": ("HSBC Holdings", "汇丰控股", 68.40, 0.0041, "HKEX"),
    "00016.HK": ("Sun Hung Kai Properties", "新鸿基地产", 82.60, 0.0013, "HKEX"),
    "02269.HK": ("WuXi Biologics", "药明生物", 13.68, -0.0152, "HKEX"),
    "02318.HK": ("Ping An Insurance", "中国平安", 43.75, 0.0059, "HKEX"),
    "00388.HK": ("Hong Kong Exchanges", "香港交易所", 252.80, 0.0094, "HKEX"),
    "02015.HK": ("Li Auto", "理想汽车", 91.25, -0.0106, "HKEX"),
}

def market_for(code, exchange):
    if exchange == "HKEX" or code.endswith(".HK"): return "HK"
    if exchange in ("SSE", "SZSE", "BSE") or code.endswith((".SS", ".SZ", ".BJ")): return "CN"
    return "US"

def stock_data(code):
    code = code.strip().upper()
    if code == "0700.HK": code = "00700.HK"
    code = {"600519":"600519.SS", "300750":"300750.SZ", "601318":"601318.SS", "000333":"000333.SZ", "00700":"00700.HK", "09988":"09988.HK", "00941":"00941.HK"}.get(code, code)
    dynamic = None
    if code not in STOCKS:
        candidates = [symbol for symbol in STOCKS if symbol.split(".")[0] == code]
        if len(candidates) == 1: code = candidates[0]
    if code not in STOCKS:
        try: dynamic = lookup_a_share(code)
        except Exception: dynamic = None
        if not dynamic:
            raise KeyError(code)
        code = dynamic["code"] + {"SSE": ".SS", "SZSE": ".SZ", "BSE": ".BJ"}[dynamic["exchange"]]
        name = cn = dynamic["name"]
        exchange = dynamic["exchange"]
        seed = sum(ord(c) for c in code)
        price = round(5 + (seed % 50000) / 100, 2)
        change = ((seed % 901) - 450) / 10000
    else:
        name, cn, price, change, exchange = STOCKS[code]
    market = market_for(code, exchange)
    currency = {"US": "USD", "CN": "CNY", "HK": "HKD"}[market]
    industry = "科技" if code in ("AAPL", "NVDA", "MSFT", "GOOGL", "META", "TSLA", "300750.SZ", "00700.HK", "09988.HK") else "金融" if code in ("JPM", "601318.SS") else "消费" if not dynamic else "A股"
    rng = random.Random(sum(ord(c) for c in code))
    points, value = [], 100.0
    for i in range(48):
        value += rng.uniform(-1.45, 1.55) + (0.12 if change >= 0 else -0.08)
        points.append(round(value, 2))
    previous = round(price / (1 + change), 2)
    return {
        "id": {"US": "US", "CN": "CN", "HK": "HK"}[market] + ":" + code.split(".")[0],
        "symbol": code, "name": name, "name_zh": cn, "exchange": exchange,
        "market": market, "market_name": {"US":"美股","CN":"A股","HK":"港股"}[market], "currency": currency, "industry": industry,
        "price": round(price, 2), "change": round(price - previous, 2),
        "change_percent": round(change * 100, 2), "previous_close": previous,
        "open": round(previous * (1 + change * .42), 2),
        "high": round(price * 1.018, 2), "low": round(price * .979, 2),
        "volume": f"{rng.randint(12, 98)}.{rng.randint(0, 9)}M",
        "market_cap": f"{rng.randint(82, 3250):,}.{rng.randint(0, 9)}B",
        "pe_ratio": round(rng.uniform(18, 74), 2), "pb_ratio": round(rng.uniform(1.2, 12), 2),
        "eps": round(rng.uniform(1.1, 24), 2), "roe": round(rng.uniform(4, 35), 2),
        "revenue_growth": round(rng.uniform(-8, 32), 2), "history": points,
        "turnover": f"{rng.randint(2, 80)}.{rng.randint(0, 9)}B", "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "timestamp": datetime.now().astimezone().isoformat(timespec="seconds"), "market_status": "unknown",
        "data_source": "mock", "data_status": "mock", "mock": True,
    }

def all_stocks():
    return [stock_data(code) for code in STOCKS]

def market_overview(market):
    selected = [s for s in all_stocks() if market == "ALL" or s["market"] == market]
    benchmarks = {
        "US": [("S&P 500", "SPX", 5321.41, .82), ("NASDAQ", "IXIC", 16794.87, 1.14), ("DOW JONES", "DJI", 39869.38, -.21)],
        "CN": [("上证指数", "000001", 3154.03, .41), ("深证成指", "399001", 9754.81, .75), ("沪深300", "000300", 3689.52, .53)],
        "HK": [("恒生指数", "HSI", 18827.35, .68), ("恒生科技", "HSTECH", 3891.22, 1.02)],
    }
    groups = ["US", "CN", "HK"] if market == "ALL" else [market]
    indices = [{"name": n, "symbol": sym, "price": price, "change_percent": pct, "market": m, "mock": True}
               for m in groups for n, sym, price, pct in benchmarks.get(m, [])]
    return {"market": market, "indices": indices, "items": selected, "mock": True,
            "breadth": {"up": sum(s["change_percent"] > 0 for s in selected), "down": sum(s["change_percent"] < 0 for s in selected), "flat": sum(s["change_percent"] == 0 for s in selected), "is_sample": True}}

class Handler(BaseHTTPRequestHandler):
    def send_json(self, payload, status=200):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        self.send_json({"ok": True})

    def do_GET(self):
        parsed = urlparse(self.path)
        path = unquote(parsed.path)
        query = parse_qs(parsed.query)
        if path.startswith("/api/v2/"):
            try:
                samples = all_stocks()
                if path == "/api/v2/stocks/search":
                    q = query.get("q", [""])[0].strip().lower()
                    market = query.get("market", ["ALL"])[0].upper()
                    if query.get("scope", [""])[0] == "all_ashares":
                        return self.send_json(scanner.search(q, query.get("sort", ["symbol"])[0],
                            query.get("page", ["1"])[0], query.get("page_size", ["50"])[0]))
                    selected = [s for s in samples if market in ("ALL", s["market"]) and (not q or any(q in s[k].lower() for k in ("symbol", "name", "name_zh")))]
                    if not selected and q and market in ("ALL", "CN"):
                        try:
                            item = catalog.resolve(q, samples)
                            return self.send_json({"items": [item], "total": 1, "mock": item["mock"]})
                        except KeyError:
                            return self.send_json({"items": [], "total": 0, "mock": False})
                    result = catalog.snapshot(selected)
                    return self.send_json({**result, "total": len(result["items"])})
                match = re.fullmatch(r"/api/v2/stocks/([^/]+)", path)
                if match:
                    return self.send_json(catalog.resolve(match[1], samples, include_history=True))
                match = re.fullmatch(r"/api/v2/markets/(ALL|CN|US|HK)/overview", path)
                if match:
                    market = match[1]
                    if market == 'CN':
                        return self.send_json(scanner.overview())
                    selected = [s for s in samples if market in ("ALL", s["market"])]
                    with ThreadPoolExecutor(max_workers=2) as pool:
                        quotes_future = pool.submit(catalog.snapshot, selected)
                        indices_future = pool.submit(catalog.indices) if market in ("CN", "ALL") else None
                        result = quotes_future.result()
                        real_indices, index_errors = indices_future.result() if indices_future else ([], [])
                    foreign, unavailable = catalog.overseas_indices(market)
                    overview = {"market":market, "indices":foreign + real_indices}
                    errors = result["errors"]
                    index_errors.extend(unavailable)
                    items = result["items"]
                    return self.send_json({**overview, **result, "errors": errors + index_errors,
                        "breadth": {"up":sum(s["change_percent"] > 0 for s in items), "down":sum(s["change_percent"] < 0 for s in items),
                                    "flat":sum(s["change_percent"] == 0 for s in items), "is_sample":True}})
                if path == "/api/v2/rankings":
                    market = query.get("market", ["ALL"])[0].upper()
                    if market in ("ALL", "CN"):
                        ranking_type = query.get("type", ["gainers"])[0]
                        if ranking_type not in {"gainers", "losers"}:
                            raise ValueError("排行榜类型无效")
                        return self.send_json(scanner.search(sort=ranking_type, page_size=10, ranking=True))
                    result = catalog.snapshot([s for s in samples if market in ("ALL", s["market"])])
                    result["items"].sort(key=lambda s:s["change_percent"], reverse=query.get("type", ["gainers"])[0] != "losers")
                    result["items"] = result["items"][:10]
                    return self.send_json(result)
                if path == "/api/v2/analytics/compare":
                    symbols = [s.strip() for s in query.get("symbols", [""])[0].split(",") if s.strip()]
                    if not 2 <= len(symbols) <= 5:
                        raise ValueError("比较需选择2–5只股票")
                    with ThreadPoolExecutor(max_workers=5) as pool:
                        items = list(pool.map(lambda symbol:catalog.resolve(symbol, samples, include_history=True), symbols))
                    if len({s["symbol"] for s in items}) != len(items):
                        raise ValueError("请选择不同股票进行比较")
                    return self.send_json({"items":items, "mock":any(s["mock"] for s in items)})
                return self.send_json({"error":{"code":"NOT_FOUND","message":"未找到接口"}},404)
            except KeyError:
                return self.send_json({"error":{"code":"STOCK_NOT_FOUND","message":"未找到该股票，请输入完整公司名称或代码"}},404)
            except ValueError as exc:
                return self.send_json({"error":{"code":"INVALID_REQUEST","message":str(exc)}},400)
            except market_data.DataUnavailable as exc:
                return self.send_json({"error":{"code":"MARKET_DATA_UNAVAILABLE","message":str(exc)},"mock":False},502)
        if path == "/api/live":
            storage = storage_status()
            return self.send_json({"status":"ok", "mode":"full" if storage["ready"] else "market_only",
                                   "storage_ready":storage["ready"]})
        if path.startswith("/api/intel") and not storage_status()["ready"]:
            return self.storage_unavailable()
        if path == "/api/health":
            storage = storage_status()
            return self.send_json({"status": "ok" if storage["ready"] else "error", "service": "stocklens-api", "storage": storage}, 200 if storage["ready"] else 503)
        job_match = re.fullmatch(r"/api/intel/jobs/([a-f0-9]{32})", path)
        if job_match:
            job = intel_jobs.get(job_match[1])
            if job is None:
                return self.send_json({"error": {"code": "INTEL_JOB_NOT_FOUND", "message": "抓取任务不存在或已过期，后端可能已重启；请先查看已存数据"}}, 404)
            return self.send_json(job)
        real_match = re.fullmatch(r"/api/v1/ashares/([^/]+)/(quote|history|fund-flow|flow-snapshot|comparison|industry|notices|report|forecast)", path)
        if real_match or path == "/api/v1/ashares/boards":
            try:
                if not real_match:
                    payload = market_data.boards()
                else:
                    symbol, resource = real_match.groups()
                    if resource == "quote":
                        payload = market_data.with_financials(market_data.quote(symbol))
                    elif resource in {"report", "forecast"}:
                        if not storage_status()["ready"]:
                            return self.storage_unavailable()
                        code = market_data.identity(symbol)["code"]
                        history = market_data.history(code)
                        if resource == "forecast":
                            payload = forecast.build(code, history)
                        else:
                            payload = research.report(code, history)
                    elif resource == "history":
                        payload = market_data.history(symbol, query.get("period", ["day"])[0],
                                                      query.get("adjust", ["none"])[0], query.get("limit", ["320"])[0])
                    elif resource == "flow-snapshot":
                        payload = market_data.flow_snapshot(symbol)
                    elif resource == "fund-flow":
                        payload = market_data.fund_flow(symbol)
                    elif resource == "notices":
                        code = market_data.identity(symbol)["code"]
                        def notices():
                            rows = fetch_eastmoney(code, 5)
                            return {"source": "东方财富公告", "items": [
                                {k: row[k] for k in ("title", "url", "published_at")}
                                for row in rows if row["stock_code"] == code][:5]}
                        payload = market_data.cached(("ashare_notices", code), 300, notices)
                    elif resource == "industry":
                        payload = market_data.industry(symbol)
                    else:
                        payload = market_data.comparison(symbol, query.get("board", [""])[0], query.get("limit", ["320"])[0])
                return self.send_json(payload)
            except (ValueError, TypeError) as exc:
                return self.send_json({"error": {"code": "INVALID_MARKET_REQUEST", "message": str(exc)}}, 400)
            except market_data.DataUnavailable as exc:
                return self.send_json({"error": {"code": "MARKET_DATA_UNAVAILABLE", "message": str(exc), "retry_after": getattr(exc, "retry_after", 5)}, "mock": False}, 502)
            except Exception as exc:
                print(f"[MARKET] {type(exc).__name__}: {exc}")
                return self.send_json({"error": {"code": "MARKET_DATA_FAILED", "message": "行情服务异常，请稍后重试"}, "mock": False}, 502)
        if path == "/api/intel/detail":
            return self.detail_news(query.get("query", [""])[0], False)
        if path == "/api/intel":
            try:
                return self.send_json(list_intel(query.get("query", [""])[0], query.get("source", ["all"])[0], query.get("sort", ["time"])[0]))
            except Exception as exc:
                return self.send_json({"error": {"code": "INTEL_READ_FAILED", "message": str(exc)}}, 500)
        if path == "/api/intel/scheduler":
            return self.send_json(intel_scheduler_status())
        if path == "/api/v1/markets":
            return self.send_json({"items": [{"id":"US","name":"美股","currency":"USD"},{"id":"CN","name":"A股","currency":"CNY"},{"id":"HK","name":"港股","currency":"HKD"}],"mock":True})
        if path.startswith("/api/v1/markets/") and path.endswith("/overview"):
            market = path.split("/")[-2].upper()
            if market not in ("US", "CN", "HK", "ALL"): return self.send_json({"error":{"code":"INVALID_MARKET","message":"不支持的市场"}},400)
            return self.send_json(market_overview(market))
        if path == "/api/v1/stocks/search":
            q = query.get("q", [""])[0].strip().lower()
            market = query.get("market", ["ALL"])[0].upper()
            results = [s for s in all_stocks() if (market == "ALL" or s["market"] == market) and (not q or q in s["symbol"].lower() or q in s["name"].lower() or q in s["name_zh"].lower())]
            if q and not results and market in ("ALL", "CN"):
                try:
                    dynamic = stock_data(q)
                    if dynamic["market"] == "CN": results = [dynamic]
                except KeyError:
                    pass
            return self.send_json({"items":results,"total":len(results),"mock":True})
        stock_match = re.fullmatch(r"/api/v1/stocks/([^/]+)(?:/(quote|history|financials))?", path)
        if stock_match and stock_match.group(1) != "screener":
            raw = stock_match.group(1).upper()
            code = raw.split(":")[-1]
            if code.isdigit():
                code = {"600519":"600519.SS","300750":"300750.SZ","601318":"601318.SS","000333":"000333.SZ","00700":"00700.HK","09988":"09988.HK","00941":"00941.HK"}.get(code, code)
            try: return self.send_json(stock_data(code))
            except KeyError: return self.send_json({"error":{"code":"STOCK_NOT_FOUND","message":"未找到该股票"}},404)
        if path == "/api/v1/rankings":
            market=query.get("market",["ALL"])[0].upper(); kind=query.get("type",["gainers"])[0]
            values=[s for s in all_stocks() if market=="ALL" or s["market"]==market]
            values.sort(key=lambda s:s["change_percent"],reverse=kind!="losers")
            return self.send_json({"items":values[:10],"type":kind,"mock":True})
        if path == "/api/v1/news":
            return self.send_json({"items":[{"id":i,"title":title,"summary":"本条为产品界面演示内容，不代表真实市场事件。","source":"StockLens 演示","published_at":datetime.now().astimezone().isoformat(timespec="minutes"),"market":market,"is_mock":True} for i,(title,market) in enumerate([("市场观察：主要指数波动收窄","US"),("A股行业轮动与成交概览","CN"),("港股科技板块市场观察","HK")],1)],"mock":True})
        if path == "/api/v1/analytics/compare":
            symbols=query.get("symbols",[""])[0].split(",")
            if not 2 <= len([s for s in symbols if s]) <= 5:
                return self.send_json({"error":{"code":"INVALID_SYMBOL_COUNT","message":"比较需选择 2–5 只股票"}},400)
            try: items=[stock_data(s) for s in symbols if s]
            except KeyError as exc: return self.send_json({"error":{"code":"STOCK_NOT_FOUND","message":f"未找到股票 {exc.args[0]}"}},404)
            if len({s["symbol"] for s in items}) != len(items):
                return self.send_json({"error":{"code":"DUPLICATE_SYMBOL","message":"请选择不同股票进行比较"}},400)
            return self.send_json({"items":items,"mock":True})
        if path == "/api/market":
            items = [stock_data(s) for s in ("NVDA", "AAPL", "MSFT", "TSLA", "00700.HK")]
            return self.send_json({"items": items, "mock": True})
        match = re.fullmatch(r"/api/stock/([A-Za-z0-9.\-]+)", path)
        if match:
            code = match.group(1).upper()
            if not re.fullmatch(r"[A-Z0-9.\-]{1,12}", code):
                return self.send_json({"error": "Invalid stock symbol"}, 400)
            try: return self.send_json(stock_data(code))
            except KeyError: return self.send_json({"error": "Stock not found"}, 404)
        self.send_json({"error": "Not found", "hint": "/api/stock/AAPL"}, 404)

    def _reject_length(self, message, status=400):
        code = "BODY_TOO_LARGE" if status == 413 else "INVALID_LENGTH"
        self.send_json({"error": {"code": code, "message": message}}, status)
        # Closing with unread POST data can reset the connection on Windows.
        # Finish the response first, then discard late bytes within fixed limits.
        try:
            self.wfile.flush()
            self.connection.shutdown(socket.SHUT_WR)
            deadline = monotonic() + 0.2
            remaining = 65536
            while remaining:
                timeout = deadline - monotonic()
                if timeout <= 0:
                    break
                self.connection.settimeout(timeout)
                chunk = self.connection.recv(min(8192, remaining))
                if not chunk:
                    break
                remaining -= len(chunk)
        except OSError:
            pass  # Peer closed or drain timed out.

    def detail_news(self, symbol, refresh):
        try:
            code = market_data.identity(symbol)["code"]
        except (ValueError, TypeError):
            return self.send_json({"error":{"message":"请输入有效 A 股代码"}}, 400)
        try:
            items = detail_items(code)
        except (sqlite3.Error, OSError):
            return self.send_json({"error":{"code":"INTEL_STORAGE_UNAVAILABLE","message":"暂时无法读取已存资讯，请稍后重试"}},503)
        if not refresh:
            return self.send_json({"items":items})
        try:
            job = intel_jobs.submit(code, ingest_detail, kind="detail", reuse_seconds=900)
            if job.get("cached"):
                try:
                    items = detail_items(code)
                except (sqlite3.Error, OSError):
                    pass
            return self.send_json({"items":items,"job":job}, 200 if job.get("cached") else 202)
        except QueueFull:
            return self.send_json({"items":items,"error":{"message":"抓取队列已满，请稍后刷新"}},429)
        except JobStorageUnavailable as exc:
            return self.job_storage_unavailable(exc, items=items)

    def storage_unavailable(self):
        return self.send_json({"error":{"code":"STORAGE_UNAVAILABLE",
            "message":"资讯库未连接，请在 Railway 为后端挂载 /data 持久卷后重新部署。"}},503)

    def job_storage_unavailable(self, error, **payload):
        return self.send_json({**payload, "error":{"code":"INTEL_JOB_STORAGE_UNAVAILABLE","message":str(error)}},503)

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path
        self.close_connection = True
        lengths = self.headers.get_all("Content-Length", [])
        if self.headers.get("Transfer-Encoding") or len(lengths) > 1:
            return self._reject_length("请求长度格式错误")
        raw_length = lengths[0] if lengths else "0"
        if not re.fullmatch(r"[0-9]{1,10}", raw_length):
            return self._reject_length("Content-Length 必须是非负整数")
        length = int(raw_length)
        if length > 1024 * 1024:
            return self._reject_length("请求正文不能超过1MB", 413)
        self.connection.settimeout(10)
        try:
            raw = self.rfile.read(length)
            if len(raw) != length:
                return self.send_json({"error":{"code":"INCOMPLETE_BODY","message":"请求正文不完整"}},400)
            body = json.loads(raw or b"{}")
        except (socket.timeout, TimeoutError):
            return self.send_json({"error":{"code":"BODY_TIMEOUT","message":"读取请求正文超时"}},408)
        except (json.JSONDecodeError, UnicodeDecodeError):
            return self.send_json({"error":{"code":"INVALID_JSON","message":"请求格式错误"}},400)
        if not isinstance(body, dict):
            return self.send_json({"error":{"code":"INVALID_BODY","message":"请求正文必须是 JSON 对象"}},400)
        if (path.startswith("/api/intel") or path in {"/api/v2/research/chat", "/api/v2/research/debate"}) and not storage_status()["ready"]:
            return self.storage_unavailable()
        if path == "/api/v2/research/debate":
            origin = self.headers.get("Origin")
            if origin and origin not in {"https://nlp-stock-frontend.pages.dev", "http://localhost:5173", "http://127.0.0.1:5173"}:
                return self.send_json({"error":{"message":"不支持此来源"}},403)
            ip = self.client_address[0]
            if os.getenv("RAILWAY_ENVIRONMENT_ID"):
                ip = self.headers.get("X-Real-IP") or ip
            payload, status = debate.run(body, ip)
            return self.send_json(payload, status)
        if path == "/api/v2/research/chat":
            try:
                return self.send_json(research.answer(body.get("question", ""), body.get("symbol", ""), all_stocks()))
            except KeyError:
                return self.send_json({"error":{"code":"STOCK_NOT_FOUND","message":"未找到关联A股，请输入完整公司名称或代码"}},404)
            except ValueError as exc:
                return self.send_json({"error":{"code":"INVALID_RESEARCH_QUERY","message":str(exc)}},400)
            except market_data.DataUnavailable as exc:
                return self.send_json({"error":{"code":"MARKET_DATA_UNAVAILABLE","message":str(exc)}},502)
        if path == "/api/intel/detail":
            return self.detail_news(body.get("query"), True)
        if path == "/api/intel/content":
            try:
                item_id = int(body.get("id", 0))
                if item_id <= 0:
                    raise ValueError("请输入有效资讯ID")
                return self.send_json(intel_jobs.submit("document:" + str(item_id), lambda value: enrich_stored(int(value.split(":")[1])), kind="document"), 202)
            except (ValueError, TypeError) as exc:
                return self.send_json({"error":{"code":"INVALID_ITEM","message":str(exc)}},400)
            except QueueFull as exc:
                return self.send_json({"error":{"code":"INTEL_QUEUE_FULL","message":str(exc)}},429)
            except JobStorageUnavailable as exc:
                return self.job_storage_unavailable(exc)
        if path == "/api/intel/fetch":
            if not isinstance(body.get("query", ""), str):
                return self.send_json({"error":{"code":"INVALID_QUERY","message":"查询必须是字符串"}},400)
            query = body.get("query", "").strip()[:80]
            if not query:
                return self.send_json({"error":{"code":"EMPTY_QUERY","message":"请输入 A 股代码或关键词"}},400)
            if parse_qs(parsed.query).get("async", [""])[0] == "1":
                try:
                    fulltext = parse_qs(parsed.query).get("fulltext", [""])[0] == "1"
                    worker = (lambda value: ingest_intel(value, enrich=True)) if fulltext else ingest_intel
                    return self.send_json(intel_jobs.submit(query, worker, kind="ingest_fulltext" if fulltext else "ingest"), 202)
                except QueueFull as exc:
                    return self.send_json({"error": {"code": "INTEL_QUEUE_FULL", "message": str(exc)}}, 429)
                except JobStorageUnavailable as exc:
                    return self.job_storage_unavailable(exc)
            try:
                return self.send_json(ingest_intel(query))
            except Exception as exc:
                return self.send_json({"error":{"code":"INTEL_FETCH_FAILED","message":f"公告数据源暂不可用：{exc}"}},502)
        if path == "/api/v1/research/chat":
            symbol = str(body.get("symbol", ""))
            question = str(body.get("question", ""))[:500]
            try: stock = stock_data(symbol) if symbol else None
            except KeyError: return self.send_json({"error":{"code":"STOCK_NOT_FOUND","message":"未找到关联股票"}},404)
            if not question.strip(): return self.send_json({"error":{"code":"EMPTY_QUESTION","message":"请输入研究问题"}},400)
            context = f"{stock['name_zh']}（{stock['symbol']}，{stock['market_name']}）当前演示涨跌幅为 {stock['change_percent']:+.2f}%，PE {stock['pe_ratio']}。" if stock else "当前没有绑定股票数据。"
            return self.send_json({"answer":f"演示研究答复（Mock）：{context} 你问的是“{question}”。这只是基于演示行情的说明，不是投资建议；真实财务与新闻数据当前未接入。","data_source":"mock","data_status":"mock","timestamp":datetime.now().astimezone().isoformat(timespec="seconds"),"missing_fields":["真实财务报表","真实新闻"]})
        self.send_json({"error":{"code":"NOT_FOUND","message":"未找到接口"}},404)

    def log_message(self, fmt, *args):
        print(f"[API] {self.address_string()} - {fmt % args}")

if __name__ == "__main__":
    if storage_status()["ready"]:
        initialize_storage()
        market_data.configure_persistence()
        intel_jobs.restore({"detail":ingest_detail, "ingest":ingest_intel, "ingest_fulltext":lambda value:ingest_intel(value,enrich=True),
                           "document":lambda value:enrich_stored(int(value.split(":")[1]))})
        start_intel_scheduler()
    else:
        print("Market-only mode: attach Railway volume at /data to enable SQLite and scheduled jobs", flush=True)
    print(f"StockLens API running at http://{HOST}:{PORT}", flush=True)
    ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()
