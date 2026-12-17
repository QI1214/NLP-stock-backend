"""Grounded retrieval and extractive research; never claims to be an LLM."""
import re
from datetime import datetime, timezone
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
