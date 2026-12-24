"""Point-in-time daily features, prequential logistic regression and matched event studies."""
import math
from collections import defaultdict, deque
from datetime import time
from statistics import fmean, pstdev

if __package__:
    from . import intel, market_data, research
else:
    import intel
    import market_data
    import research

WARMUP = 80
MIN_TEXT_DAYS = 5
TEST_WINDOW = 120
DECISION_MARGIN = 7.5


def archive(code):
    # Supplement the small on-demand news feed with dated announcement headlines.
    items = []
    for page in range(1, 4):
        try:
            batch = intel.fetch_eastmoney(code, 50, page=page, timeout=4)
        except Exception:
            if not items:
                raise
            return {"items": items, "partial": True}
        for item in batch:
            if item["stock_code"] != code:
                continue
            _, published = research.publication(item)
            items.append(dict(title=item["title"], published_at=published))
        if len(batch) < 50:
            break
    return {"items": items, "partial": False}


def headline_groups(days, items):
    groups = defaultdict(list)
    seen = set()
    for item in items:
        stamp, _ = research.publication(item)
        if stamp is None:
            continue
        i = research.matched_index(days, stamp)
        title = item["title"].strip()
        key = (i, "".join(c for c in title if c.isalnum()))
        if i is None or not key[1] or key in seen:
            continue
        seen.add(key)
        # Only titles can be reconstructed historically. Exclude later PDF enrichment.
        score, _ = research.polarity({"title": title})
        groups[i].append((stamp, score))
    return groups


def bounded(x):
    return max(-2.0, min(2.0, x))


def change(bars, i):
    reported = bars[i].get("change_percent")
    if reported is not None:
        return reported
    return 100 * (bars[i]["close"] / bars[i-1]["close"] - 1)


def price_features(bars, i):
    close = bars[i]["close"]
    mean5 = fmean(b["close"] for b in bars[i-4:i+1])
    volume = fmean(b["volume"] for b in bars[i-20:i])
    return (1.0, bounded(change(bars, i) / 3),
            bounded((close / mean5 - 1) * 25),
            bounded((close / bars[i-5]["close"] - 1) * 20),
            bounded(bars[i]["volume"] / volume - 1) if volume else 0.0)


def text_features(groups, i):
    today = groups.get(i, ())
    week = [score for j in range(i-4, i+1) for _, score in groups.get(j, ())]
    return (min(1.0, len(today)/3), sum(x[1] for x in today)/(3*max(1, len(today))),
            min(1.0, len(week)/8), sum(week)/(3*max(1, len(week))))


class OnlineLogit:
    """Fixed input scales avoid fitting a scaler on the test period."""
    def __init__(self, size):
        self.weights = [0.0] * size

    def probability(self, features):
        logit = sum(w*x for w, x in zip(self.weights, features))
        return 1 / (1 + math.exp(-logit))

    def learn(self, features, error, n):
        rate = .12 / math.sqrt(1 + n/60)
        for j, x in enumerate(features):
            penalty = .03 * self.weights[j] if j else 0.0
            self.weights[j] += rate * (error * x - penalty)


def evaluate(bars, groups):
    prices = OnlineLogit(5)
    fusion = OnlineLogit(9)
    # Rolling, strictly prequential loss. Only compare days that had news.
    advantage = deque(maxlen=60)
    records = []
    up = trained = text_days = 0
    for i in range(20, len(bars)):
        price = price_features(bars, i)
        features = price + text_features(groups, i)
        base_p = prices.probability(price)
        candidate = fusion.probability(features)
        weight = 1 / (1 + math.exp(-4 * sum(advantage))) if features[-2] else 0.0
        p = base_p + weight * (candidate - base_p)
        # The last feature row is the forecast. Its label is never available.
        if i == len(bars)-1:
            break
        actual = change(bars, i+1)
        label = int(actual > 0)
        if trained >= WARMUP and text_days >= MIN_TEXT_DAYS and 0 < up < trained:
            direction_decisive = abs(p - .5) * 100 >= DECISION_MARGIN
            records.append(dict(as_of=bars[i]["time"], target=bars[i+1]["time"],
                                probability=round(p*100, 3), change=round(actual, 4),
                                predicted_up=p >= .5, actual_up=bool(label),
                                correct=(p >= .5) == label,
                                direction_decisive=direction_decisive,
                                direction_correct=(p >= .5) == label if direction_decisive else None,
                                price_hit=(base_p >= .5) == label,
                                majority_hit=(up*2 >= trained) == label,
                                has_text=features[-2] > 0, fusion_weight=round(weight, 4),
                                loss=(p-label)**2))
        if features[-2]:
            advantage.append((base_p-label)**2 - (candidate-label)**2)
        fusion.learn(features, label-candidate, trained)
        prices.learn(price, label-base_p, trained)
        up += label
        trained += 1
        text_days += bool(groups.get(i))

    result = dict(trained=trained, text_days=text_days, probability=None, backtest=None)
    if trained < WARMUP or not 0 < up < trained:
        result["reason"] = "需要至少 80 个已知结果的训练样本，并覆盖上涨和未上涨两类行情。"
    elif text_days < MIN_TEXT_DAYS:
        result["reason"] = "训练期内有资讯的交易日不足 5 天，暂不展示融合预测。"
    else:
        result.update(probability=round(p*100, 1), fusion_weight=round(weight, 4), recent_titles=sum(
            len(groups.get(i, ())) for i in range(len(bars)-5, len(bars))))
    if records:
        test = records[-TEST_WINDOW:]
        def accuracy(field):
            return round(100 * fmean(r[field] for r in test), 1)
        directional = [row for row in test if row["direction_decisive"]]
        result["backtest"] = dict(
            count=len(test), hits=sum(r["correct"] for r in test),
            start=test[0]["target"], end=test[-1]["target"],
            accuracy=accuracy("correct"), price_accuracy=accuracy("price_hit"),
            majority_accuracy=accuracy("majority_hit"),
            decision_margin=DECISION_MARGIN, directional_count=len(directional),
            directional_hits=sum(row["direction_correct"] for row in directional),
            directional_accuracy=round(100 * fmean(row["direction_correct"] for row in directional), 1) if directional else None,
            directional_coverage=round(100 * len(directional) / len(test), 1),
            text_count=sum(r["has_text"] for r in test),
            brier=round(fmean(r["loss"] for r in test), 4),
            records=test[::-1])
    if result["probability"] is not None:
        result["decision_margin"] = DECISION_MARGIN
        result["direction"] = ("up" if p >= .5 else "not_up") if abs(p - .5) * 100 >= DECISION_MARGIN else "uncertain"
    return result


def event_studies(bars, groups, benchmark):
    """Matched market-adjusted return contrasts for the day's event bundle."""
    days = [b["time"] for b in bars]
    index = {b["time"]: b["close"] for b in benchmark}
    def excess(i):
        before, after = index.get(days[i-1]), index.get(days[i])
        if not before or not after:
            return None
        return change(bars, i) - 100 * (after/before-1)

    def state(i):
        return (*price_features(bars, i)[1:],
                pstdev(change(bars, j) for j in range(i-9, i+1))/3)

    results = {}
    first_event = min(groups, default=len(bars))
    for i, events in groups.items():
        if i < len(bars)-20:
            continue
        # For intraday news the current session includes pre-publication moves.
        # Estimate only the following session. Match using pre-event information.
        delayed = any(stamp.date().isoformat() == days[i] and stamp.time() >= time(9, 30)
                      for stamp, _ in events)
        end = i + int(delayed)
        study = results[days[i]] = dict(delayed=delayed, events=len(events))
        if end >= len(bars):
            study["reason"] = "盘中发布的资讯需等下一交易日收盘后评估。"
            continue
        if i < 21 or excess(end) is None:
            study["reason"] = "缺少事件前行情或同期沪深 300 数据。"
            continue
        target = state(i-1)
        matches = []
        for j in range(max(21, i-180, first_event), i-1):
            outcome = j + int(delayed)
            if j in groups or outcome in groups or excess(outcome) is None:
                continue
            distance = math.dist(target, state(j-1))
            if distance <= 2.5:
                matches.append((distance, outcome))
        nearest = sorted(matches)[:15]
        if len(nearest) < 5:
            study["reason"] = "相似且未记录事件的历史交易日不足 5 个。"
            continue
        controls = [excess(k) for _, k in nearest]
        expected = fmean(controls)
        observed = excess(end)
        study.update(day=days[end], observed=round(observed, 2), expected=round(expected, 2),
                     effect=round(observed-expected, 2), count=len(controls),
                     control_low=round(min(controls), 2), control_high=round(max(controls), 2),
                     concurrent=delayed and end in groups,
                     controls=[dict(day=days[k], excess=round(x, 2)) for (_, k), x in zip(nearest, controls)])
    return results


def build(code, history):
    bars = research.closed_bars(history["items"], fetched_at=history.get("fetched_at"))
    items = list(research.company_items(research.report_items(code), code, history.get("name"), titles_only=True))
    try:
        announcements = market_data.cached(("forecast_headlines", code), 21600, lambda: archive(code))
    except market_data.DataUnavailable:
        announcements = {"items": [], "partial": True}
    days = [b["time"] for b in bars]
    groups = headline_groups(days, items + announcements["items"])
    result = evaluate(bars, groups)
    try:
        market = market_data.benchmark_history(320)
        benchmark = research.closed_bars(market["items"], fetched_at=market.get("fetched_at"))
    except market_data.DataUnavailable:
        benchmark = []
    result.update(mock=False, code=code, as_of=days[-1] if days else None, source=history["source"],
                  stale=history.get("stale", False),
                  partial=announcements["partial"] or announcements.get("stale", False),
                  studies=event_studies(bars, groups, benchmark))
    return result
