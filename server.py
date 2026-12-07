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
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from intel import ingest as ingest_intel, list_items as list_intel, lookup_a_share
from scheduler import start as start_intel_scheduler, status as intel_scheduler_status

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
    if exchange in ("SSE", "SZSE") or code.endswith((".SS", ".SZ")): return "CN"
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
        code = dynamic["code"] + (".SS" if dynamic["exchange"] == "SSE" else ".SZ")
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
        if path == "/api/health":
            return self.send_json({"status": "ok", "service": "stocklens-api"})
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

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path
        length = int(self.headers.get("Content-Length", "0"))
        try: body = json.loads(self.rfile.read(length) or b"{}")
        except json.JSONDecodeError: return self.send_json({"error":{"code":"INVALID_JSON","message":"请求格式错误"}},400)
        if not isinstance(body, dict):
            return self.send_json({"error":{"code":"INVALID_BODY","message":"请求正文必须是 JSON 对象"}},400)
        if path == "/api/intel/fetch":
            query = str(body.get("query", "")).strip()[:80]
            if not query:
                return self.send_json({"error":{"code":"EMPTY_QUERY","message":"请输入 A 股代码或关键词"}},400)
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
    start_intel_scheduler()
    print(f"Mock stock API running at http://{HOST}:{PORT}", flush=True)
    ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()
