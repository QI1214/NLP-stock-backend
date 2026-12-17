"""Evidence-backed, date-bounded suspension annotation; never infer from zero alone."""
from datetime import datetime, timezone, timedelta

NOTICE_URL = 'https://static.cninfo.com.cn/finalpage/2026-12-11/1225719328.PDF'


def suspension_events(date):
    if __package__:
        from . import market_data as market
    else:
        import market_data as market
    def load():
        result = market._json("https://datacenter-web.eastmoney.com/api/data/v1/get", {
            "reportName": "RPT_CUSTOM_SUSPEND_DATA_INTERFACE", "columns": "ALL",
            "pageSize": 500, "filter": f"""(MARKET="全部")(DATETIME='{date}')"""})
        data = result.get("result") or {}
        if not result.get("success") or int(data.get("pages") or 0) > 1:
            raise ValueError("停复牌清单不可用")
        return {"events": {r["SECURITY_CODE"]: r for r in data.get("data") or []}}
    try:
        result = market.cached(("suspensions", date), 300, load)
        return {} if result["stale"] else result["events"]
    except market.DataUnavailable:
        return {}


def annotate(quote, as_of=None, lookup=False):
    result = dict(quote)
    date = (as_of or quote.get('data_as_of') or datetime.now(timezone(timedelta(hours=8))).isoformat())[:10]
    # This notice is verified for this event only. Do not label future dates or
    # retain the flag if the stock resumes activity ahead of the expected end.
    empty_session = all(quote.get(key) == 0 for key in ('open', 'high', 'low', 'volume'))
    if lookup and quote.get('volume') == 0:
        now = datetime.now(timezone(timedelta(hours=8)))
        event = suspension_events(date).get(quote.get("code"), {}) if date == now.date().isoformat() else {}
        stamp = now.strftime("%Y-%m-%d %H:%M:%S")
        if event.get("SUSPEND_START_TIME") and event["SUSPEND_START_TIME"] <= stamp < (event.get("SUSPEND_END_TIME") or "9999"):
            result.update(market_status="suspended", status_label="停牌",
                          status_reason=event.get("SUSPEND_REASON") or "东方财富停复牌清单",
                          status_notice_url="https://data.eastmoney.com/tfpxx/", status_notice_date=date,
                          reference_price=quote.get("previous_close"), reference_price_label="昨收参考价")
        else:
            result.update(market_status="no_quote", status_label="暂无成交")
        return result
    if quote.get('code') == '301611' and '2026-12-11' <= date <= '2026-12-24' and empty_session:
        result.update(market_status='suspended', status_label='停牌',
                      status_reason='筹划资产收购事项，自2026-12-11起停牌',
                      status_notice_url=NOTICE_URL, status_notice_date='2026-12-11',
                      reference_price=quote.get('previous_close'), reference_price_label='昨收参考价')
    return result
