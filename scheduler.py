"""Small configurable background scheduler for recurring intelligence ingestion."""
from __future__ import annotations

import logging
import os
import threading

if __package__:
    from .intel import ingest
else:
    from intel import ingest

LOGGER = logging.getLogger("stocklens.scheduler")
_stop = threading.Event()
_thread = None
_last_results = []
_lock = threading.Lock()


def settings():
    raw_queries = os.environ.get("STOCKLENS_AUTO_FETCH_QUERIES", "600519,300750")
    queries = list(dict.fromkeys(q.strip()[:80] for q in raw_queries.split(",") if q.strip()))
    try:
        interval = max(60, int(os.environ.get("STOCKLENS_AUTO_FETCH_INTERVAL", "300")))
    except ValueError:
        interval = 300
    return queries, interval


def status():
    queries, interval = settings()
    with _lock:
        last_results = list(_last_results)
    return {"enabled": bool(queries), "queries": queries, "interval_seconds": interval,
            "last_results": last_results}


def _run():
    global _last_results
    while True:
        queries, interval = settings()
        if _stop.wait(interval):
            return
        results = []
        for query in queries:
            if _stop.is_set():
                return
            try:
                result = ingest(query)
                results.append({"query": query, "inserted": result["inserted"],
                                "fetched": result["fetched"], "fetched_at": result["fetched_at"]})
                LOGGER.info("Auto-fetch %s: inserted=%s fetched=%s", query,
                            result["inserted"], result["fetched"])
            except Exception:
                LOGGER.exception("Auto-fetch failed for %s", query)
                results.append({"query": query, "error": "抓取失败，请检查后端日志"})
        with _lock:
            _last_results = results


def start():
    global _thread
    queries, _ = settings()
    if not queries:
        LOGGER.info("Automatic intelligence fetching is disabled")
        return
    if _thread and _thread.is_alive():
        return
    _stop.clear()
    _thread = threading.Thread(target=_run, name="stocklens-intel-scheduler", daemon=True)
    _thread.start()
    LOGGER.info("Automatic intelligence fetching enabled: queries=%s", queries)


def stop():
    _stop.set()
    if _thread and _thread.is_alive():
        _thread.join(timeout=2)
