"""Bounded ingestion jobs with optional durable state and restart recovery."""
import copy
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

if __package__:
    from . import state_store
else:
    import state_store


class QueueFull(RuntimeError):
    pass


class IntelJobs:
    def __init__(self, max_workers=2, max_pending=8, retention_seconds=3600, persistent=False):
        self._executor = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="intel-job")
        self._lock = threading.Lock()
        self._jobs = {}
        self._active = {}
        self._max_pending = max_pending
        self._retention = retention_seconds
        self._persistent = persistent

    def _save(self, job):
        job["updated_at"] = time.time()
        if self._persistent:
            state_store.job_put(self._public(job), job["updated_at"])

    def restore(self, workers):
        if not self._persistent:
            return
        saved = state_store.jobs_get(time.time() - self._retention)
        with self._lock:
            for job in reversed(saved):
                job_id, query = job["job_id"], job["query"]
                if job_id in self._jobs:
                    continue
                kind = job.get("kind", "ingest")
                self._jobs[job_id] = job
                if job["state"] in {"queued", "running"}:
                    if kind not in workers:
                        job.update(state="failed", error={"code":"UNKNOWN_JOB","message":"任务类型已变更，请重新提交"}, _finished=time.monotonic())
                        self._save(job)
                    else:
                        job["state"] = "queued"
                        self._active[(kind, query)] = job_id
                        self._save(job)
                        self._executor.submit(self._run, job_id, query, workers[kind])
                else:
                    job["_finished"] = time.monotonic() - max(0, time.time() - job.get("updated_at", time.time()))

    def _prune(self):
        cutoff = time.monotonic() - self._retention
        for job_id in list(self._jobs):
            finished = self._jobs[job_id].get("_finished")
            if finished is not None and finished < cutoff:
                del self._jobs[job_id]
        completed = sorted((job["_finished"], key) for key, job in self._jobs.items() if "_finished" in job)
        for _, key in completed[:-128]:
            del self._jobs[key]

    @staticmethod
    def _public(job):
        return copy.deepcopy({k: v for k, v in job.items() if not k.startswith("_")})

    def submit(self, query, worker, kind="ingest", reuse_seconds=0):
        with self._lock:
            self._prune()
            key = (kind, query)
            if key in self._active:
                return self._public(self._jobs[self._active[key]])
            if reuse_seconds:
                for past in reversed(self._jobs.values()):
                    if (past.get("kind", "ingest"), past["query"]) != key:
                        continue
                    if (past["state"] == "succeeded" and past["result"].get("fetched", 0)
                            and not past["result"].get("source_errors")
                            and time.monotonic() - past["_finished"] < reuse_seconds):
                        return {**self._public(past), "cached": True}
                    break
            if len(self._active) >= self._max_pending:
                raise QueueFull("抓取任务较多，请稍后重试")
            job_id = uuid.uuid4().hex
            job = {"job_id": job_id, "query": query, "state": "queued", "kind": kind,
                   "submitted_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
            self._jobs[job_id] = job
            self._active[key] = job_id
            self._save(job)
            self._executor.submit(self._run, job_id, query, worker)
            return self._public(job)

    def _run(self, job_id, query, worker):
        with self._lock:
            self._jobs[job_id]["state"] = "running"
            self._save(self._jobs[job_id])
        try:
            result = worker(query)
            outcome = {"state": "succeeded", "result": result}
        except Exception as exc:
            outcome = {"state": "failed", "error": {"code": "INTEL_FETCH_FAILED", "message": str(exc)}}
        with self._lock:
            self._jobs[job_id].update(outcome, _finished=time.monotonic())
            self._active.pop((self._jobs[job_id].get("kind", "ingest"), query), None)
            self._save(self._jobs[job_id])

    def get(self, job_id):
        with self._lock:
            self._prune()
            job = self._jobs.get(job_id)
            return self._public(job) if job else None

    def close(self):
        self._executor.shutdown(wait=True)


jobs = IntelJobs(persistent=True)
