"""Eastmoney A-share announcement ingestion and SQLite storage."""
from __future__ import annotations

import hashlib
import html
import json
import math
import os
import re
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timezone
from urllib.parse import urlencode
from urllib.error import HTTPError, URLError
from urllib.request import Request, build_opener, ProxyHandler, urlopen

DB_PATH = os.environ.get("STOCKLENS_INTEL_DB", os.path.join(os.path.dirname(__file__), "stock_intel.sqlite3"))
EASTMONEY_URL = "https://np-anotice-stock.eastmoney.com/api/security/ann"
EASTMONEY_SUGGEST_URL = "https://searchapi.eastmoney.com/api/suggest/get"
EASTMONEY_SUGGEST_TOKEN = "5b2b05ed9c2b"  # public web-search token; not an account credential
EASTMONEY_NEWS_URL = "https://search-api-web.eastmoney.com/search/jsonp"
EASTMONEY_REPORT_URL = "https://reportapi.eastmoney.com/report/list"
CNINFO_URL = "https://www.cninfo.com.cn/new/hisAnnouncement/query"
TAVILY_SEARCH_URL = "https://api.tavily.com/search"
HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0 Safari/537.36",
           "Referer": "https://data.eastmoney.com/"}
_STOCK_LOOKUP_CACHE = {}


def clean_text(raw: str) -> str:
    # The notices endpoint returns each source record as JSON rather than HTML.
    # Extract human-readable fields before applying the common text cleanup.
    try:
        parsed = json.loads(raw or "")
    except (TypeError, json.JSONDecodeError):
        parsed = None
    if isinstance(parsed, dict):
        readable = []
        wanted = {"title", "announcement_title", "announcementTitle", "stock_name", "short_name", "sec_name", "secName",
                  "stockName", "orgSName", "emRatingName", "ratingChange", "indvInduName", "mediaName", "publishDate", "date",
                  "column_name", "announcement_content", "content", "summary", "abstract", "notice_date"}
        def collect(value):
            if isinstance(value, dict):
                for key, child in value.items():
                    if key in wanted and isinstance(child, (str, int, float)):
                        readable.append(str(child))
                    elif isinstance(child, (dict, list)):
                        collect(child)
            elif isinstance(value, list):
                for child in value:
                    collect(child)
        collect(parsed)
        raw = "\n".join(dict.fromkeys(readable)) or raw
    text = re.sub(r"(?is)<(script|style)[^>]*>.*?</\1>", " ", raw or "")
    text = re.sub(r"(?s)<br\s*/?>|</p\s*>|</div\s*>", "\n", text)
    text = re.sub(r"<[^>]+>", "", text)
    text = html.unescape(text).replace("\xa0", " ")
    text = re.sub(r"（文章来源：[^）]*）|\(文章来源:[^)]*\)", "", text)
    text = re.sub(r"免责声明[:：].*$", "", text, flags=re.S)
    text = re.sub(r"[\t\u3000 ]+", " ", text)
    return re.sub(r"\n\s*\n+", "\n", text).strip()


def normalize_code(value: str) -> str:
    m = re.search(r"(?<!\d)(\d{6})(?:\.(?:SH|SZ|SS))?(?!\d)", value.upper())
    return m.group(1) if m else ""


def _connect():
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("""CREATE TABLE IF NOT EXISTS stock_intel (
      id INTEGER PRIMARY KEY AUTOINCREMENT, stock_code TEXT NOT NULL, query TEXT NOT NULL,
      source TEXT NOT NULL, title TEXT NOT NULL, raw_content TEXT NOT NULL,
      clean_content TEXT NOT NULL, url TEXT NOT NULL, content_hash TEXT NOT NULL UNIQUE,
      published_at TEXT NOT NULL, fetched_at TEXT NOT NULL)""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_stock_intel_code_date ON stock_intel(stock_code, published_at)")
    return conn


def _parse_response(payload):
    if isinstance(payload, dict):
        return payload
    # Eastmoney may wrap JSON in a JSONP callback.
    text = payload.decode("utf-8", errors="replace")
    text = re.sub(r"^\s*[\w$.]+\s*\(", "", text).strip()
    text = re.sub(r"\)\s*;?\s*$", "", text)
    return json.loads(text)


def _open_public_source(request, timeout=12):
    """Try direct public HTTPS first, then honor configured proxies as fallback.

    Some course/lab environments export a loopback proxy that is unavailable to
    child processes. Eastmoney is public HTTPS, so direct access is sufficient
    when available; normal proxy setups remain supported as a fallback.
    """
    try:
        return build_opener(ProxyHandler({})).open(request, timeout=timeout)
    except HTTPError:
        raise
    except (URLError, OSError) as direct_error:
        try:
            return urlopen(request, timeout=timeout)
        except (URLError, OSError) as proxy_error:
            raise RuntimeError(f"直连失败（{direct_error}），代理请求也失败（{proxy_error}）") from proxy_error


def lookup_a_share(query: str):
    """Return Eastmoney's current A-share identity for a stock code or company name."""
    query = query.strip()
    if not query:
        return None
    cache_key = query.upper()
    if cache_key in _STOCK_LOOKUP_CACHE:
        return _STOCK_LOOKUP_CACHE[cache_key]
    requested_code = normalize_code(query)
    if not requested_code and not re.search(r"[\u3400-\u9fff]", query):
        return None
    params = {"input": query.strip(), "type": "14", "token": EASTMONEY_SUGGEST_TOKEN, "count": "10"}
    req = Request(EASTMONEY_SUGGEST_URL + "?" + urlencode(params), headers=HEADERS)
    with _open_public_source(req, timeout=8) as response:
        payload = _parse_response(response.read())
    rows = ((payload.get("QuotationCodeTable") or {}).get("Data") or [])
    for row in rows:
        code = str(row.get("Code") or "")
        security_type = str(row.get("SecurityTypeName") or "")
        is_a_share = row.get("Classify") == "AStock" or security_type in {"沪A", "深A", "科创板", "创业板", "北交所", "北A"}
        if not is_a_share or not re.fullmatch(r"\d{6}", code):
            continue
        if requested_code and code != requested_code:
            continue
        exchange = "SSE" if "沪" in security_type or code[0] in "569" else "SZSE"
        result = {"code": code, "name": str(row.get("Name") or code), "exchange": exchange,
                  "market": "CN", "security_type": security_type}
        _STOCK_LOOKUP_CACHE[cache_key] = result
        _STOCK_LOOKUP_CACHE[code] = result
        _STOCK_LOOKUP_CACHE[code + (".SS" if exchange == "SSE" else ".SZ")] = result
        return result
    return None


def resolve_stock_keyword(query: str) -> str:
    """Resolve a company-name query to an A-share code using Eastmoney search."""
    code = normalize_code(query)
    if code:
        return code
    result = lookup_a_share(query)
    return result["code"] if result else ""


def fetch_eastmoney(query: str, limit: int = 20):
    """Fetch by A-share code/name from Eastmoney or by free-text keyword from CNINFO."""
    try:
        code = resolve_stock_keyword(query)
    except Exception:
        code = ""
    if not code:
        return fetch_cninfo_keyword(query, limit)
    results = []
    params = {"sr": "-1", "page_size": str(max(1, min(limit, 50))), "page_index": "1",
              "ann_type": "SHA,SZA", "stock_list": code, "client_source": "web"}
    req = Request(EASTMONEY_URL + "?" + urlencode(params), headers=HEADERS)
    with _open_public_source(req, timeout=12) as response:
        payload = _parse_response(response.read())
    data = payload.get("data") or {}
    rows = data.get("list") or data.get("announcements") or []
    for row in rows:
        title = str(row.get("title") or row.get("announcement_title") or "").strip()
        codes = row.get("codes") or []
        row_code = code or str(row.get("stock_code") or row.get("code") or row.get("sec_code") or "")
        if isinstance(codes, list) and codes and isinstance(codes[0], dict):
            row_code = str(codes[0].get("stock_code") or codes[0].get("code") or row_code)
        if not row_code:
            row_code = normalize_code(title)
        if not title or not row_code:
            continue
        art_code = str(row.get("art_code") or row.get("announcement_id") or "")
        raw = json.dumps({"title": title, "announcement": row}, ensure_ascii=False)
        published = str(row.get("notice_date") or row.get("display_time") or row.get("eiTime") or "")
        if published.isdigit() and len(published) >= 10:
            try:
                published = datetime.fromtimestamp(int(published[:10]), timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M")
            except (ValueError, OSError):
                pass
        published = published[:32] or datetime.now().astimezone().strftime("%Y-%m-%d %H:%M")
        results.append({"stock_code": normalize_code(row_code) or row_code, "source": "eastmoney_notice",
                        "title": title, "raw_content": raw,
                        "url": f"https://data.eastmoney.com/notices/detail/{row_code}/{art_code}.html" if art_code else "https://data.eastmoney.com/notices/",
                        "published_at": published})
    return results


def fetch_cninfo_keyword(query: str, limit: int = 20):
    """Search actual A-share announcement text by keyword via CNINFO."""
    form = {"pageNum": "1", "pageSize": str(max(1, min(limit, 50))), "column": "sse",
            "tabName": "fulltext", "plate": "sse", "stock": "", "searchkey": query.strip(),
            "secid": "", "category": "", "trade": "", "seDate": "", "sortName": "",
            "sortType": "", "isHLtitle": "true"}
    headers = {**HEADERS, "Origin": "https://www.cninfo.com.cn",
               "Referer": "https://www.cninfo.com.cn/", "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8"}
    req = Request(CNINFO_URL, data=urlencode(form).encode("utf-8"), headers=headers, method="POST")
    with _open_public_source(req, timeout=12) as response:
        payload = _parse_response(response.read())
    results = []
    for row in payload.get("announcements") or []:
        code = str(row.get("secCode") or "")
        if not re.fullmatch(r"\d{6}", code):
            continue
        raw_title = str(row.get("announcementTitle") or "").strip()
        title = re.sub(r"</?em>", "", raw_title, flags=re.I).strip()
        if not title:
            continue
        raw = json.dumps({"title": raw_title, "announcement": row}, ensure_ascii=False)
        try:
            published = datetime.fromtimestamp(int(row.get("announcementTime", 0)) / 1000).astimezone().strftime("%Y-%m-%d %H:%M")
        except (ValueError, TypeError, OSError):
            published = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M")
        adjunct = str(row.get("adjunctUrl") or "")
        results.append({"stock_code": code, "source": "cninfo_notice", "title": title,
                        "raw_content": raw,
                        "url": "https://static.cninfo.com.cn/" + adjunct.lstrip("/") if adjunct else "https://www.cninfo.com.cn/",
                        "published_at": published})
    return results


def fetch_eastmoney_news(query: str, limit: int = 10):
    """Search real financial news with headline, publisher, time and article text."""
    callback = "jQuery3510_stocklens"
    inner = {"uid": "", "keyword": query.strip(), "type": ["cmsArticleWebOld"],
             "client": "web", "clientType": "web", "clientVersion": "curr",
             "param": {"cmsArticleWebOld": {"searchScope": "default", "sort": "default",
                     "pageIndex": 1, "pageSize": max(1, min(limit, 20)), "preTag": "<em>", "postTag": "</em>"}}}
    params = {"cb": callback, "param": json.dumps(inner, ensure_ascii=False), "_": str(int(time.time() * 1000))}
    req = Request(EASTMONEY_NEWS_URL + "?" + urlencode(params), headers={**HEADERS,
                  "Referer": "https://so.eastmoney.com/news/s"})
    with _open_public_source(req, timeout=12) as response:
        payload = _parse_response(response.read())
    rows = (payload.get("result") or {}).get("cmsArticleWebOld") or []
    code = normalize_code(query) or query.strip()[:80]
    results = []
    for row in rows:
        title_raw = str(row.get("title") or "").strip()
        content_raw = str(row.get("content") or "").strip()
        title = clean_text(title_raw)
        if not title:
            continue
        raw = json.dumps({"title": title_raw, "content": content_raw, "news": row}, ensure_ascii=False)
        date = str(row.get("date") or "")[:32] or datetime.now().astimezone().strftime("%Y-%m-%d %H:%M")
        url = str(row.get("url") or "")
        if not url and row.get("code"):
            url = "https://finance.eastmoney.com/a/" + str(row["code"]) + ".html"
        results.append({"stock_code": code, "source": "eastmoney_news", "title": title,
                        "raw_content": raw, "url": url or "https://so.eastmoney.com/news/s",
                        "published_at": date})
    return results


def fetch_eastmoney_research(query: str, limit: int = 10):
    """Fetch real broker research-report metadata for a code/company name."""
    try:
        code = resolve_stock_keyword(query)
    except Exception:
        code = normalize_code(query)
    if not code:
        return []
    now = datetime.now()
    params = {"industryCode": "*", "pageSize": str(max(1, min(limit, 20))), "industry": "*",
              "rating": "*", "ratingChange": "*", "beginTime": f"{now.year - 2}-01-01",
              "endTime": f"{now.year + 1}-01-01", "pageNo": "1", "fields": "", "qType": "0",
              "orgCode": "", "code": code, "rcode": "", "p": "1", "pageNum": "1", "pageNumber": "1"}
    req = Request(EASTMONEY_REPORT_URL + "?" + urlencode(params), headers={**HEADERS,
                  "Referer": "https://data.eastmoney.com/report/stock.jshtml"})
    with _open_public_source(req, timeout=12) as response:
        payload = _parse_response(response.read())
    results = []
    for row in payload.get("data") or []:
        title = str(row.get("title") or "").strip()
        stock_code = str(row.get("stockCode") or code)
        if not title or not re.fullmatch(r"\d{6}", stock_code):
            continue
        raw = json.dumps({"title": title, "research_report": row}, ensure_ascii=False)
        published = str(row.get("publishDate") or "")[:16] or datetime.now().astimezone().strftime("%Y-%m-%d %H:%M")
        info_code = str(row.get("infoCode") or "")
        url = f"https://pdf.dfcfw.com/pdf/H3_{info_code}_1.pdf" if info_code else "https://data.eastmoney.com/report/stock.jshtml"
        results.append({"stock_code": stock_code, "source": "eastmoney_research", "title": title,
                        "raw_content": raw, "url": url, "published_at": published})
    return results


def fetch_tavily(query: str, limit: int = 10):
    """Fetch current search results from Tavily when an API key is configured."""
    api_key = os.environ.get("TAVILY_API_KEY", "").strip()
    if not api_key:
        return []
    payload = json.dumps({"api_key": api_key, "query": f"{query.strip()} 最新 股票 市场热点",
                          "topic": "news", "search_depth": "basic",
                          "max_results": max(1, min(limit, 10)), "include_answer": False},
                         ensure_ascii=False).encode("utf-8")
    req = Request(TAVILY_SEARCH_URL, data=payload,
                  headers={"Content-Type": "application/json", "User-Agent": HEADERS["User-Agent"]},
                  method="POST")
    with _open_public_source(req, timeout=15) as response:
        data = _parse_response(response.read())
    stock_code = normalize_code(query) or query.strip()[:80]
    results = []
    for row in data.get("results") or []:
        title = clean_text(str(row.get("title") or ""))
        content = clean_text(str(row.get("content") or ""))
        if not title:
            continue
        published = str(row.get("published_date") or row.get("published_at") or "")[:32]
        if not published:
            published = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M")
        raw = json.dumps({"title": title, "content": content, "score": row.get("score"),
                          "published_date": published, "url": row.get("url", "")}, ensure_ascii=False)
        results.append({"stock_code": stock_code, "source": "tavily_search", "title": title,
                        "raw_content": raw, "url": str(row.get("url") or "https://tavily.com/"),
                        "published_at": published})
    return results


def ingest(query: str, limit: int = 20):
    items = []
    failures = []
    adapters = [fetch_eastmoney, fetch_eastmoney_news, fetch_eastmoney_research]
    if os.environ.get("TAVILY_API_KEY", "").strip():
        adapters.append(fetch_tavily)
    for adapter in adapters:
        try:
            items.extend(adapter(query, min(limit, 20)))
        except Exception as exc:
            failures.append(f"{adapter.__name__}: {exc}")
    if not items and failures:
        raise RuntimeError("；".join(failures))
    fetched_at = datetime.now().astimezone().isoformat(timespec="seconds")
    inserted = 0
    with closing(_connect()) as conn:
        with conn:
            for item in items:
                item["clean_content"] = clean_text(item["raw_content"])
                digest = hashlib.sha256((item["stock_code"] + "|" + item["title"].strip() + "|" + item["published_at"][:10]).encode("utf-8")).hexdigest()
                cur = conn.execute("""INSERT OR IGNORE INTO stock_intel
                  (stock_code,query,source,title,raw_content,clean_content,url,content_hash,published_at,fetched_at)
                  VALUES(?,?,?,?,?,?,?,?,?,?)""", (item["stock_code"], query, item["source"], item["title"], item["raw_content"],
                  item["clean_content"], item["url"], digest, item["published_at"], fetched_at))
                inserted += cur.rowcount
    sources = sorted({item["source"] for item in items})
    return {"query": query, "fetched": len(items), "inserted": inserted, "skipped": len(items) - inserted,
            "source": ",".join(sources), "source_counts": {source: sum(item["source"] == source for item in items) for source in sources},
            "source_errors": failures, "fetched_at": fetched_at}


def _age_days(value):
    try:
        stamp = float(value)
        if stamp > 10**12:
            stamp /= 1000
        if stamp > 10**9:
            dt = datetime.fromtimestamp(stamp).astimezone()
        else:
            dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.astimezone()
    except (TypeError, ValueError, OSError):
        try:
            dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.astimezone()
        except (TypeError, ValueError, OSError):
            return 3650
    return max(0.0, (datetime.now().astimezone() - dt).total_seconds() / 86400)


def _engagement_score(raw_content):
    keys = {"readcount", "clickcount", "commentcount", "replycount", "viewcount", "hot", "heat",
            "readnum", "clicknum", "commentnum", "replynum", "forwardcount", "likecount"}
    try:
        value = json.loads(raw_content or "{}")
    except (TypeError, json.JSONDecodeError):
        return 0.0
    counts = []
    def visit(node):
        if isinstance(node, dict):
            for key, child in node.items():
                if re.sub(r"[^a-z]", "", key.lower()) in keys:
                    try: counts.append(max(0, float(child)))
                    except (TypeError, ValueError): pass
                elif isinstance(child, (dict, list)):
                    visit(child)
        elif isinstance(node, list):
            for child in node: visit(child)
    visit(value)
    return math.log1p(min(sum(counts), 10**9)) if counts else 0.0


def _rank_score(item, query, mode):
    age = _age_days(item.get("published_at") or item.get("fetched_at"))
    if mode == "hot":
        source_weight = {"eastmoney_news": 1.0, "tavily_search": 1.2, "cninfo_notice": 0.6,
                         "eastmoney_notice": 0.5, "eastmoney_research": 0.4}.get(item["source"], 0.3)
        headline = item["title"].lower()
        buzz_words = ("涨停", "暴涨", "突破", "利好", "重组", "回购", "增持", "减持", "创新高")
        buzz = sum(1 for word in buzz_words if word in headline)
        return round(20 * math.exp(-age / 14) + 3 * _engagement_score(item["raw_content"])
                     + source_weight + min(buzz, 4) * 1.5, 3)
    q = query.strip().lower()
    title = item["title"].lower()
    body = item["clean_content"].lower()
    score = 0.0
    code = normalize_code(query)
    if code:
        score += 8 if item["stock_code"] == code else 0
        score += 5 if code in title else 0
        score += 2 if code in body else 0
    elif q:
        if q in title: score += 12
        if q in body: score += 7
        terms = [q]
        if re.fullmatch(r"[\u3400-\u9fff]+", q) and len(q) > 2:
            terms = list(dict.fromkeys(q[i:i+2] for i in range(len(q)-1)))
        partial = sum((2 if term in title else 1 if term in body else 0) for term in terms)
        score += min(partial, 12)
    score += 0.5 * math.exp(-age / 60)
    return round(score, 3)


def list_items(query="", source="all", sort="time", limit=100):
    terms = []
    params = []
    code = normalize_code(query)
    if code:
        terms.append("stock_code=?"); params.append(code)
    elif query.strip():
        terms.append("(query LIKE ? OR title LIKE ? OR clean_content LIKE ?)")
        pattern = "%" + query.strip() + "%"; params.extend([pattern, pattern, pattern])
    if source != "all":
        terms.append("source=?"); params.append(source)
    where = " WHERE " + " AND ".join(terms) if terms else ""
    if sort not in {"time", "relevance", "hot"}:
        sort = "time"
    order = "fetched_at DESC, id DESC" if sort == "time" else "published_at DESC, id DESC"
    with closing(_connect()) as conn:
        row_limit = max(1, min(limit, 200)) if sort == "time" else 5000
        rows = conn.execute(f"SELECT * FROM stock_intel{where} ORDER BY {order} LIMIT ?", (*params, row_limit)).fetchall()
        total = conn.execute(f"SELECT COUNT(*) FROM stock_intel{where}", params).fetchone()[0]
    items = [dict(row) for row in rows]
    if sort in {"relevance", "hot"}:
        for item in items:
            item["rank_score"] = _rank_score(item, query, sort)
        items.sort(key=lambda item: (item["rank_score"], item["published_at"], item["id"]), reverse=True)
    return {"total": total, "items": items[:max(1, min(limit, 200))], "source": "real_announcements", "sort": sort, "mock": False}
