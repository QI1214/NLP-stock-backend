"""Grounded retrieval and extractive research; never claims to be an LLM."""
import re
import hashlib
import json
from bisect import bisect_left, bisect_right
from datetime import datetime, time, timedelta, timezone
if __package__:
    from . import intel, catalog
    from .documents import summarize
else:
    import intel
    import catalog
    from documents import summarize


def answer(question, symbol="", samples=()):
    if not isinstance(question, str) or not isinstance(symbol, str):
        raise ValueError("研究问题和股票代码必须是字符串")
    question = question.strip()[:500]
    if not question:
        raise ValueError("请输入研究问题")
    quote = catalog.resolve(symbol, samples) if symbol else None
    if quote and quote["mock"]:
        raise ValueError("研究助手只接受有真实报价的股票")
    query = quote["symbol"].split(".")[0] if quote else ""
    candidates = intel.list_items(query, sort="time", limit=200)["items"]
    if not quote:
        cleaned = re.sub(r"请|帮我|分析|解释|一下|如何|什么|为什么|研究|总结|公司|股票|目前|最近", " ", question)
        terms = re.findall(r"[A-Za-z]{2,}|[\u3400-\u9fff]{2,}", cleaned)
        expanded = set(t.lower() for t in terms)
        for term in terms:
            if len(term) > 3:
                expanded.update(term[i:i+2] for i in range(len(term)-1))
        candidates = [item for item in candidates if any(term in (item["title"] + item["clean_content"] + item.get("full_content", "")).lower() for term in expanded)]
    candidates.sort(key=lambda item:intel._rank_score(item, question, "relevance"), reverse=True)
    selected = candidates[:5]
    paragraphs = ["研究方式：真实数据检索与原文摘录（未调用生成式大模型）。"]
    if quote:
        paragraphs.append(f"行情：{quote['name_zh']}（{quote['symbol']}）报价 {quote['price']} {quote.get('currency', 'CNY')}，涨跌幅 {quote['change_percent']}%，PE {quote['pe_ratio'] if quote['pe_ratio'] is not None else '暂无'}；行情截至 {quote['updated_at']}，来源 {quote['data_source']}。")
    if "PE" in question.upper() or "市盈率" in question:
        paragraphs.append("指标说明：市盈率PE通常为股价/每股收益；盈利口径与统计期间会影响可比性，亏损时该指标通常不适用。")
    sources = []
    for i, item in enumerate(selected, 1):
        body = item.get("full_content") or item["clean_content"]
        excerpt = summarize(body, item["title"], count=2)[:1000]
        kind = "正文" if item.get("full_content") else "检索片段/元数据"
        paragraphs.append(f"[{i}] {item['title']}（{item['published_at']}，{kind}）\n{excerpt}")
        sources.append({"id":item["id"], "title":item["title"], "url":item["url"], "source":item["source"],
                        "published_at":item["published_at"], "text_status":item.get("text_status") or "metadata_or_excerpt"})
    missing = []
    if not selected:
        paragraphs.append("当前数据库没有检索到可引用的相关文献；请先在资讯页抓取该股票或关键词。")
        missing.append("相关文献")
    if not quote:
        missing.append("关联A股报价")
    paragraphs.append("上述内容为来源摘录与指标说明，不生成未经来源支持的结论或股价预测。")
    return {"answer":"\n\n".join(paragraphs), "sources":sources, "method":"extractive_retrieval",
            "data_status":"real" if quote or selected else "no_context", "data_source":"实时公开行情 / SQLite文献",
            "timestamp":datetime.now(timezone.utc).isoformat(timespec="seconds"), "missing_fields":missing}
CN = timezone(timedelta(hours=8))
CLOSE = time(15)
GOOD = set("扭亏 预增 增持 回购 中标 超预期 上调 创新高 减亏 业绩增长 净利润增长 盈利增长 同比增长 大涨 涨停 突破 获批 买入".split())
BAD = set("预亏 预减 减持 违约 处罚 立案 下调 亏损 同比下降 同比下滑 不及预期 大跌 跌停 破产 减值 终止 诉讼 卖出".split())
EVENT = re.compile(r"(未能|没有|不会|并未|未|无|不)?(" + "|".join(sorted(GOOD | BAD, key=len, reverse=True)) + ")")


def polarity(item):
    hits = {}
    headline = "" if item.get("context_only") else item["title"]
    for part, weight in [(headline, 2), ((item.get("full_content") or item.get("clean_content") or "")[:600], 1)]:
        for neg, term in EVENT.findall(part):
            if not neg:
                hits.setdefault(term, weight if term in GOOD else -weight)
    return max(-3, min(3, sum(hits.values()))), list(hits)


def exchange_time(value):
    if not isinstance(value, str):
        return None
    # Eastmoney display_time uses a colon before the milliseconds.
    value = re.sub(r"(?<=\d{2}:\d{2}:\d{2}):(\d{3})$", r".\1", value.strip().replace("/", "-"))
    try:
        stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return stamp.astimezone(CN) if stamp.tzinfo else stamp.replace(tzinfo=CN)


def publication(item):
    published = item.get("published_at")
    if item.get("source") in {"eastmoney_notice", "cninfo_notice"}:
        # Recover the original timestamps for previously ingested notices too.
        try:
            row = json.loads(item.get("raw_content") or "{}").get("announcement") or {}
            if item["source"] == "eastmoney_notice":
                for field in ("display_time", "eiTime"):
                    stamp = exchange_time(row.get(field))
                    if stamp and stamp.time() != time.min:
                        return stamp, stamp.isoformat(sep=" ", timespec="seconds")
            elif row.get("announcementTime"):
                stamp = datetime.fromtimestamp(int(row["announcementTime"]) / 1000, CN)
                shown = stamp.isoformat(sep=" ", timespec="seconds") if stamp.time() != time.min else stamp.date().isoformat()
                return stamp, shown
        except (AttributeError, TypeError, ValueError, OSError, OverflowError):
            pass
    return exchange_time(published), published


def closed_through(stamp):
    return stamp.date() - timedelta(days=stamp.time() < CLOSE)


def closed_bars(bars, now=None, fetched_at=None):
    now = now or datetime.now(CN)
    now = now.astimezone(CN) if now.tzinfo else now.replace(tzinfo=CN)
    cutoff = closed_through(now)
    captured = exchange_time(fetched_at)
    if captured:
        cutoff = min(cutoff, closed_through(captured))
    # A cached same-day candle fetched before the close is still provisional.
    last_closed = cutoff.isoformat()
    return [b for b in bars if b["time"][:10] <= last_closed]


def matched_index(days, stamp):
    date = stamp.date().isoformat()
    locate = bisect_left if time.min < stamp.time() < CLOSE else bisect_right
    i = locate(days, date)
    return i if 0 < i < len(days) and date >= days[0] else None


def aligned_report(bars, items, now=None, fetched_at=None):
    bars = closed_bars(bars, now, fetched_at)[-21:]
    days = [b["time"][:10] for b in bars]
    groups = {}
    for item in items:
        stamp, published = publication(item)
        if stamp is None:
            continue
        i = matched_index(days, stamp)
        if i is None:
            continue
        score, hits = polarity(item)
        groups.setdefault(i, []).append(dict(title=item["title"], url=item["url"],
            published=published, score=score, hits=hits))
    rows = []
    for i in sorted(groups, reverse=True):
        events = groups[i]
        sentiment = round(100 * sum(e["score"] for e in events)/(3*len(events)), 1)
        change = bars[i].get("change_percent")
        if change is None:
            change = 100 * (bars[i]["close"] / bars[i-1]["close"] - 1)
        change = round(change, 2)
        ma = bars[i].get("ma5")
        gap = round(100*(bars[i]["close"]/ma-1), 2) if ma else None
        rows.append(dict(day=days[i], sentiment=sentiment, change=change, gap=gap, events=events))
    for row in rows:
        row["revision"] = hashlib.sha256(json.dumps(row, sort_keys=True).encode()).hexdigest()
    result = dict(mock=False, rows=rows, end=days[-1] if days else None)
    if not rows:
        return dict(result, summary="近 20 个交易日暂无可配对的资讯与已收盘日线。待下一交易日收盘或补充资讯后再查看。")
    last = rows[0]
    s, c, g = last["sentiment"], last["change"], last["gap"]
    tone = "偏正面" if s > 0 else "偏负面" if s < 0 else "无明确方向"
    match = "文本与当日涨跌同向" if s*c > 0 else "文本与当日涨跌背离" if s*c < 0 else "方向证据不足"
    trend = f"收盘较 MA5 {g:+.2f}%" if g is not None else "MA5 暂缺"
    result["summary"] = f"{last['day']} · 最近匹配日共 {len(last['events'])} 条资讯，情绪{tone}（{s:+.1f}）。个股当日涨跌 {c:+.2f}%，{trend}。{match}。"
    return result


def company_items(items, code, name, *, titles_only=False):
    """Keep market roundups in the feed without assigning another firm's sentiment."""
    terms = [code]
    short = re.sub(r"-[UWVD]+$", "", re.sub(r"\s", "", name or ""))
    if len(short) >= 2:
        terms.append(short)

    def mentions(text):
        text = re.sub(r"\s", "", text)
        return any(term in text for term in terms)

    for item in items:
        if item.get("source") != "eastmoney_news":
            yield item
            continue
        direct = mentions(item["title"])
        if titles_only:
            if direct:
                yield item
            continue
        body = item.get("full_content") or item.get("clean_content") or ""
        focus = [s for s in re.split(r"[。！？；\n]", body) if mentions(s)]
        if direct or focus:
            yield dict(item, full_content="。".join(focus), clean_content="", context_only=not direct)


def report_items(code):
    with intel.closing(intel._connect()) as conn:
        items = conn.execute("""SELECT title,url,published_at,source,
            CASE WHEN source IN ('eastmoney_notice','cninfo_notice') THEN raw_content END AS raw_content,
            substr(full_content,1,600) AS full_content,
            substr(clean_content,1,600) AS clean_content FROM visible_intel WHERE stock_code=?
            ORDER BY published_at DESC,id DESC LIMIT 500""", (code,)).fetchall()
    return [dict(item) for item in items]


def report(code, history):
    items = company_items(report_items(code), code, history.get("name"))
    result = aligned_report(history["items"], items, fetched_at=history.get("fetched_at"))
    return dict(result, source=history["source"], data_as_of=result["end"],
                fetched_at=history.get("fetched_at"), stale=history.get("stale", False))
