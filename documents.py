"""Bounded public article/PDF extraction and source-faithful extractive summaries."""
import collections
import html
import json
import re
from html.parser import HTMLParser
from urllib.parse import urlparse, urljoin
from urllib.request import Request, build_opener, ProxyHandler, HTTPRedirectHandler


def safe_url(url):
    url = re.sub(r"^http://", "https://", str(url).strip(), flags=re.I)
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    if parsed.scheme != "https" or parsed.username or parsed.password or parsed.port not in (None, 443):
        raise ValueError("仅支持公开来源的HTTPS原文链接")
    if (host == "www.caiwennews.com" and re.fullmatch(r"/article/\d+\.shtml", parsed.path) and not parsed.query
            or host == "irnews.cfbond.com" and parsed.path == "/detail.html"
            and re.fullmatch(r"newsid=[A-Za-z0-9%]+", parsed.query)):
        return url
    if not (host == "eastmoney.com" or host.endswith(".eastmoney.com") or host in {"pdf.dfcfw.com", "static.cninfo.com.cn", "www.cninfo.com.cn"}):
        raise ValueError("该站点暂不支持自动正文提取，请查看原文")
    return url


class SafeRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return super().redirect_request(req, fp, code, msg, headers, safe_url(urljoin(req.full_url, newurl)))


def download(url):
    url = safe_url(url)
    request = Request(url, headers={"User-Agent": "Mozilla/5.0", "Referer": "https://data.eastmoney.com/"})
    with build_opener(ProxyHandler({}), SafeRedirect()).open(request, timeout=10) as response:
        limit = 25_000_000 if url.lower().endswith(".pdf") else 12_000_000
        data = response.read(limit + 1)
        if len(data) > limit:
            raise ValueError(f"原文超过{limit//1000000}MB，请通过原文链接查看")
        return data, response.headers.get_content_charset() or "utf-8", response.headers.get("Content-Type", "")


class ArticleParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack = []
        self.parts = []
    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        parent = self.stack[-1] if self.stack else (None, False, False)
        identifier = (attrs.get("id", "") + " " + attrs.get("class", "")).lower()
        capture = parent[1] or tag == "article" or any(k in identifier for k in ("contentbody", "article-body", "txtinfos", "artibody", "article-content", "newscontwent"))
        ignore = parent[2] or tag in {"script", "style", "nav", "header", "footer", "noscript"}
        if tag not in {"br", "img", "hr", "meta", "link", "input", "source", "wbr", "area", "base", "embed", "param", "track"}:
            self.stack.append((tag, capture, ignore))
        if tag in {"p", "div", "br", "li", "h1", "h2"}:
            self.parts.append((capture, "\n"))
    def handle_endtag(self, tag):
        for i in range(len(self.stack) - 1, -1, -1):
            if self.stack[i][0] == tag:
                del self.stack[i:]
                break
    def handle_data(self, data):
        _, capture, ignore = self.stack[-1] if self.stack else (None, False, False)
        if not ignore:
            self.parts.append((capture, data))
    def text(self):
        has_article = any(capture and value.strip() for capture, value in self.parts)
        if not has_article:
            return ""
        text = " ".join(value for capture, value in self.parts if capture or not has_article)
        return re.sub(r"[ \t]+", " ", re.sub(r"\n\s*\n+", "\n", text)).strip()


def summarize(text, title="", count=4):
    sentences = [s.strip() for s in re.split(r"(?<=[。！？!?；])\s*|\n+", text) if 12 <= len(s.strip()) <= 700]
    if not sentences:
        return text[:700]
    words = lambda s: re.findall(r"[a-zA-Z]{3,}|[\u3400-\u9fff]{2}", s.lower())
    frequencies = collections.Counter(words(text[:50000]))
    title_terms = set(words(title))
    def score(i):
        terms = words(sentences[i])
        return (sum(min(frequencies[w], 10) + (4 if w in title_terms else 0) for w in terms) / max(1, len(terms)) ** .65)
    chosen = sorted(sorted(range(len(sentences)), key=score, reverse=True)[:count])
    return "\n".join(sentences[i] for i in chosen)


def extract(item):
    url = item["url"]
    if item["source"] == "eastmoney_notice":
        art = re.search(r"AN\d+", url)
        if art:
            direct = f"https://pdf.dfcfw.com/pdf/H2_{art[0]}_1.pdf"
            try:
                data, encoding, content_type = download(direct)
                if not data.startswith(b"%PDF"):
                    raise ValueError("公告附件非PDF")
                url = direct
            except (OSError, ValueError):
                data, _, _ = download("https://np-cnotice-stock.eastmoney.com/api/content/ann?art_code=" + art[0] + "&page_index=1&client_source=web")
                payload = json.loads(data).get("data") or {}
                url = payload.get("attach_url") or payload.get("attach_url_web") or url
                data, encoding, content_type = download(url)
        else:
            raise ValueError("缺少公告编号")
    else:
        data, encoding, content_type = download(url)
    truncated = False
    if data.lstrip().startswith(b"%PDF") or "pdf" in content_type.lower():
        try:
            import pymupdf
        except ImportError as exc:
            raise RuntimeError("PDF解析依赖未安装，请安装backend/requirements.txt") from exc
        with pymupdf.open(stream=data, filetype="pdf") as pdf:
            parts = []
            size = 0
            for i in range(min(len(pdf), 260)):
                part = pdf.load_page(i).get_text(sort=True)
                parts.append(part)
                size += len(part)
                if size > 500000:
                    break
            text = "\n".join(parts)
            truncated = len(parts) < len(pdf)
        kind = "pdf"
    else:
        parser = ArticleParser()
        parser.feed(data.decode(encoding, errors="replace"))
        text = parser.text()
        kind = "html"
    text = html.unescape(text).strip()
    if len(text) < 50:
        raise ValueError("未提取到足够正文，可能是扫描PDF或动态页面；请查看原文")
    truncated = truncated or len(text) > 500000
    return {"full_content": text[:500000], "summary": summarize(text, item["title"]),
            "text_status": "partial_text" if truncated else "full_text", "text_error": "正文超过260页或50万字，已截取" if truncated else "",
            "content_url": safe_url(url), "document_type": kind}
