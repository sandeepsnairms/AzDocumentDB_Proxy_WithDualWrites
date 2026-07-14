#!/usr/bin/env python3
"""
Proxy load-generator + secondary-lag probe.

Emits one JSON line per LOG_EVERY_SEC seconds (per op-type) suitable for LAW ingest,
plus a final summary block on exit. All configuration comes from environment variables.

Workload modes (WORKLOAD_MODE)
------------------------------
mixed      (default) insert/update/read/delete mix per the RATIO envs.
txn        Multi-doc transactions: OPS_PER_TXN writes then commit or abort per TXN_ABORT_RATIO.
           If the server rejects startTransaction, the mode logs 'txn_unsupported' once and
           workers exit; the run still produces a final_summary.
bulk       insert_many batches of BATCH_SIZE docs.
bulk_fail  Same as bulk, but BULK_FAILURE_RATIO of batches force a duplicate _id to trigger
           BulkWriteError (measures partial-success behavior).
large      Single writes with LARGE_DOC_BYTES payload (default 4 MiB; Mongo cap ~16 MiB).
query      Complex reads: filter+sort+limit finds and aggregation pipelines.
seed_only  Just runs the (parallel, idempotent) seed phase and exits. Use to bulk-load the
           collection once (e.g. 20M docs) and then re-run other modes against it.

Env vars
--------
PROXY_CONNSTR         (required)  mongodb://... — target for reads + writes (through proxy)
SECONDARY_CONNSTR     (optional)  mongodb://... — direct read handle to secondary; enables lag probe
DB_NAME               (loadgen)   database name
COLL_NAME             (records)   collection name
WORKLOAD_MODE         (mixed)     mixed | txn | bulk | bulk_fail | large | query | seed_only
THREADS               (16)        concurrent worker threads
DURATION_SEC          (300)       measurement window duration
SEED_COUNT            (20000)     records to seed (0 = skip). Idempotent: skipped if the collection
                                  already has >= SEED_SKIP_IF_COUNT_GE (default = SEED_COUNT) docs.
SEED_THREADS          (8)         parallel seed workers (use 32+ for 20M-doc bulk-load)
SEED_SKIP_IF_COUNT_GE (0)         if >0, skip seed when count_documents({}) >= this value
DOC_SIZE_BYTES        (512)       target document size for mixed/txn/bulk modes
LARGE_DOC_BYTES       (4194304)   document size for 'large' mode (default 4 MiB)
INSERT_RATIO          (0.25)      mixed mode: workload mix — normalized if sum != 1.0
UPDATE_RATIO          (0.25)
READ_RATIO            (0.50)
DELETE_RATIO          (0.00)
BATCH_SIZE            (100)       bulk/bulk_fail: docs per insert_many
BULK_FAILURE_RATIO    (0.10)      bulk_fail: fraction of batches with a forced dup-key
TXN_ABORT_RATIO       (0.20)      txn: fraction of transactions to abort rather than commit
TXN_OPS_PER_TXN       (4)         txn: writes per transaction before commit/abort
QUERY_LIMIT           (50)        query: docs returned by find
QUERY_AGG_MATCH_LIMIT (1000)      query: $match limit inside aggregation pipeline
LAG_PROBE_HZ          (1.0)       lag probes per second (0 = disable, ignored w/o SECONDARY_CONNSTR)
LAG_PROBE_TIMEOUT     (30)        seconds to wait for a probe doc to appear on secondary
LOG_EVERY_SEC         (5)         interval between periodic stat prints
WARMUP_SEC            (10)        stats collected during warmup are discarded
RAMP_CONNECTIONS      (0)         if >0, spread thread startup over N seconds to smooth burst
"""
import json
import math
import os
import random
import signal
import statistics
import string
import sys
import threading
import time
import uuid
from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Any

from pymongo import MongoClient, ReadPreference
from pymongo.collection import Collection
from pymongo.errors import BulkWriteError, OperationFailure, PyMongoError


# ---------- config ----------

def _env_str(k: str, default: str | None = None, required: bool = False) -> str:
    v = os.environ.get(k, default)
    if required and not v:
        print(json.dumps({"level": "fatal", "msg": f"env {k} required"}), flush=True)
        sys.exit(2)
    return v or ""


def _env_int(k: str, default: int) -> int:
    return int(os.environ.get(k, str(default)))


def _env_float(k: str, default: float) -> float:
    return float(os.environ.get(k, str(default)))


PROXY_URI       = _env_str("PROXY_CONNSTR", required=True)
SECONDARY_URI   = _env_str("SECONDARY_CONNSTR")
DB_NAME         = _env_str("DB_NAME", "loadgen")
COLL_NAME       = _env_str("COLL_NAME", "records")
THREADS         = _env_int("THREADS", 16)
DURATION_SEC    = _env_int("DURATION_SEC", 300)
SEED_COUNT      = _env_int("SEED_COUNT", 20000)
DOC_SIZE_BYTES  = _env_int("DOC_SIZE_BYTES", 512)
INSERT_RATIO    = _env_float("INSERT_RATIO", 0.25)
UPDATE_RATIO    = _env_float("UPDATE_RATIO", 0.25)
READ_RATIO      = _env_float("READ_RATIO", 0.50)
DELETE_RATIO    = _env_float("DELETE_RATIO", 0.0)
LAG_PROBE_HZ    = _env_float("LAG_PROBE_HZ", 1.0)
LAG_PROBE_TO_S  = _env_int("LAG_PROBE_TIMEOUT", 30)
LOG_EVERY_SEC   = _env_int("LOG_EVERY_SEC", 5)
WARMUP_SEC      = _env_int("WARMUP_SEC", 10)
RAMP_SEC        = _env_int("RAMP_CONNECTIONS", 0)

WORKLOAD_MODE          = _env_str("WORKLOAD_MODE", "mixed").lower()
SEED_THREADS           = _env_int("SEED_THREADS", 8)
SEED_SKIP_IF_COUNT_GE  = _env_int("SEED_SKIP_IF_COUNT_GE", 0)
LARGE_DOC_BYTES        = _env_int("LARGE_DOC_BYTES", 4 * 1024 * 1024)
BATCH_SIZE             = _env_int("BATCH_SIZE", 100)
BULK_FAILURE_RATIO     = _env_float("BULK_FAILURE_RATIO", 0.10)
TXN_ABORT_RATIO        = _env_float("TXN_ABORT_RATIO", 0.20)
TXN_OPS_PER_TXN        = _env_int("TXN_OPS_PER_TXN", 4)
QUERY_LIMIT            = _env_int("QUERY_LIMIT", 50)
QUERY_AGG_MATCH_LIMIT  = _env_int("QUERY_AGG_MATCH_LIMIT", 1000)

# Business-key update mode: when BIZKEY_FIELD is set, mixed-mode updates filter by a
# non-_id equality predicate (e.g. sku) instead of {_id: ...}. This reproduces the
# production risprod.inventory workload where updates carry no top-level _id, so the
# proxy sees DocumentKey-only writes. Seed docs are tagged with the same field so the
# filters match. BIZKEY_CARDINALITY distinct keys are used (must be <= SEED_COUNT for
# every key to exist). Without this, updates filter by _id and the shard/lane hash
# fans out trivially — masking the <no-id> collapse.
BIZKEY_FIELD           = _env_str("BIZKEY_FIELD", "")
BIZKEY_CARDINALITY     = _env_int("BIZKEY_CARDINALITY", 100_000)

_VALID_MODES = {"mixed", "txn", "bulk", "bulk_fail", "large", "query", "seed_only"}
if WORKLOAD_MODE not in _VALID_MODES:
    print(json.dumps({"level": "fatal", "msg": f"unknown WORKLOAD_MODE={WORKLOAD_MODE!r}",
                      "valid": sorted(_VALID_MODES)}), flush=True)
    sys.exit(2)

_ratio_sum = INSERT_RATIO + UPDATE_RATIO + READ_RATIO + DELETE_RATIO
if WORKLOAD_MODE == "mixed" and abs(_ratio_sum - 1.0) > 0.001:
    print(json.dumps({
        "level": "warn",
        "msg": f"ratios sum to {_ratio_sum:.3f}, expected 1.0; normalizing"
    }), flush=True)
    INSERT_RATIO /= _ratio_sum
    UPDATE_RATIO /= _ratio_sum
    READ_RATIO /= _ratio_sum
    DELETE_RATIO /= _ratio_sum

# Shared state a mode can set to make workers exit early (e.g. txn unsupported).
MODE_UNSUPPORTED: dict[str, str] = {}


# ---------- stats ----------

class OpStats:
    __slots__ = ("count", "errors", "samples")

    def __init__(self) -> None:
        self.count = 0
        self.errors = 0
        # bounded latency reservoir per interval (ns)
        self.samples: deque[int] = deque(maxlen=10000)


class MetricsRegistry:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._current: dict[str, OpStats] = defaultdict(OpStats)
        self._lifetime: dict[str, OpStats] = defaultdict(OpStats)
        self._lag_current: deque[int] = deque(maxlen=10000)
        self._lag_lifetime: list[int] = []
        self._probe_timeouts = 0
        self._probe_timeouts_lifetime = 0

    def record(self, op: str, latency_ns: int, ok: bool) -> None:
        with self._lock:
            cur = self._current[op]
            life = self._lifetime[op]
            if ok:
                cur.count += 1
                life.count += 1
                cur.samples.append(latency_ns)
                life.samples.append(latency_ns)
            else:
                cur.errors += 1
                life.errors += 1

    def record_lag(self, lag_ns: int) -> None:
        with self._lock:
            self._lag_current.append(lag_ns)
            self._lag_lifetime.append(lag_ns)

    def record_probe_timeout(self) -> None:
        with self._lock:
            self._probe_timeouts += 1
            self._probe_timeouts_lifetime += 1

    def snapshot_and_reset(self) -> dict[str, Any]:
        with self._lock:
            snap = {op: (s.count, s.errors, list(s.samples))
                    for op, s in self._current.items()}
            lag = list(self._lag_current)
            timeouts = self._probe_timeouts
            self._current.clear()
            self._lag_current.clear()
            self._probe_timeouts = 0
        return {"ops": snap, "lag_ns": lag, "probe_timeouts": timeouts}

    def lifetime_summary(self) -> dict[str, Any]:
        with self._lock:
            summary = {}
            for op, s in self._lifetime.items():
                summary[op] = _lat_stats(list(s.samples), s.count, s.errors)
            lag_summary = _lat_stats(self._lag_lifetime, len(self._lag_lifetime), 0) \
                if self._lag_lifetime else None
            return {
                "ops": summary,
                "lag_secondary": lag_summary,
                "probe_timeouts": self._probe_timeouts_lifetime,
            }


def _pctile(sorted_vals: list[int], q: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0] / 1e6
    k = (len(sorted_vals) - 1) * q
    lo = math.floor(k)
    hi = math.ceil(k)
    if lo == hi:
        return sorted_vals[lo] / 1e6
    d = k - lo
    return (sorted_vals[lo] * (1 - d) + sorted_vals[hi] * d) / 1e6


def _lat_stats(samples: list[int], count: int, errors: int) -> dict[str, Any]:
    if not samples:
        return {"count": count, "errors": errors, "p50_ms": None,
                "p95_ms": None, "p99_ms": None, "max_ms": None, "mean_ms": None}
    s = sorted(samples)
    return {
        "count": count,
        "errors": errors,
        "p50_ms": round(_pctile(s, 0.50), 3),
        "p95_ms": round(_pctile(s, 0.95), 3),
        "p99_ms": round(_pctile(s, 0.99), 3),
        "max_ms": round(s[-1] / 1e6, 3),
        "mean_ms": round(statistics.fmean(s) / 1e6, 3),
    }


# ---------- workload ----------

STOP = threading.Event()
METRICS = MetricsRegistry()
_ID_UNIVERSE_LOCK = threading.Lock()
_ID_UNIVERSE: list[str] = []


def _make_payload(size_bytes: int) -> str:
    # Cheap high-entropy padding; deterministic per-thread would be fine too.
    take = max(0, size_bytes - 128)  # leave room for keys/_id
    return "".join(random.choices(string.ascii_letters + string.digits, k=take))


def seed_phase(coll: Collection) -> None:
    if SEED_COUNT <= 0:
        _log({"level": "info", "phase": "seed", "msg": "skipped (SEED_COUNT=0)"})
        _hydrate_id_universe(coll)
        return

    skip_at = SEED_SKIP_IF_COUNT_GE if SEED_SKIP_IF_COUNT_GE > 0 else SEED_COUNT
    try:
        # count_documents({}) is expensive on huge collections — use estimated_document_count.
        existing = coll.estimated_document_count()
    except PyMongoError as e:
        _log({"level": "warn", "phase": "seed", "msg": "estimated_document_count failed, proceeding",
              "err": str(e)[:200]})
        existing = 0
    if existing >= skip_at:
        _log({"level": "info", "phase": "seed",
              "msg": f"skipping seed — collection already has ~{existing} docs (>= {skip_at})"})
        _hydrate_id_universe(coll)
        return

    n_threads = max(1, SEED_THREADS)
    _log({"level": "info", "phase": "seed",
          "msg": f"inserting {SEED_COUNT} records with {n_threads} threads (existing={existing})"})
    t0 = time.perf_counter()
    batch_size = 500
    total = SEED_COUNT
    inserted = [0]  # ref via list for closure
    inserted_lock = threading.Lock()
    slice_size = math.ceil(total / n_threads)

    def _seed_worker(start: int, end: int) -> None:
        i = start
        while i < end and not STOP.is_set():
            n = min(batch_size, end - i)
            docs = []
            new_ids: list[str] = []
            for j in range(n):
                _id = str(uuid.uuid4())
                doc = {"_id": _id, "payload": _make_payload(DOC_SIZE_BYTES),
                       "kind": "seed"}
                if BIZKEY_FIELD:
                    # Deterministic key in [0, BIZKEY_CARDINALITY) so every key exists
                    # after seeding and non-_id filters reliably match.
                    doc[BIZKEY_FIELD] = f"{BIZKEY_FIELD}-{(i + j) % BIZKEY_CARDINALITY}"
                docs.append(doc)
                new_ids.append(_id)
            try:
                coll.insert_many(docs, ordered=False)
            except PyMongoError as e:
                _log({"level": "warn", "phase": "seed", "err": str(e)[:200]})
            # Keep id_universe bounded even at 20M; only remember the last ~100k.
            with _ID_UNIVERSE_LOCK:
                _ID_UNIVERSE.extend(new_ids)
                if len(_ID_UNIVERSE) > 100_000:
                    del _ID_UNIVERSE[: len(_ID_UNIVERSE) - 100_000]
            with inserted_lock:
                inserted[0] += n
                cur = inserted[0]
            # Progress heartbeat every ~10% of total or every 100k, whichever is smaller.
            step = min(max(total // 10, 1), 100_000)
            if cur % step < batch_size:
                _log({"level": "info", "phase": "seed", "progress": cur, "target": total,
                      "pct": round(100.0 * cur / total, 1)})
            i += n

    with ThreadPoolExecutor(max_workers=n_threads) as pool:
        futures = []
        for w in range(n_threads):
            s = w * slice_size
            e = min(total, s + slice_size)
            if s >= e:
                break
            futures.append(pool.submit(_seed_worker, s, e))
        for f in as_completed(futures):
            try:
                f.result()
            except Exception as ex:  # noqa: BLE001
                _log({"level": "warn", "phase": "seed", "err": str(ex)[:200]})

    dt = time.perf_counter() - t0
    rate = inserted[0] / dt if dt > 0 else 0.0
    _log({"level": "info", "phase": "seed", "msg": f"done in {dt:.1f}s",
          "inserted": inserted[0], "docs_per_sec": round(rate, 1),
          "id_universe": len(_ID_UNIVERSE)})


def _hydrate_id_universe(coll: Collection) -> None:
    """Populate the in-memory id pool from an existing collection so mixed/query/txn
    modes have something to work with even when seed was skipped."""
    try:
        cursor = coll.find({}, projection={"_id": 1}).limit(50_000)
        n = 0
        with _ID_UNIVERSE_LOCK:
            for d in cursor:
                _ID_UNIVERSE.append(d["_id"])
                n += 1
        if n:
            _log({"level": "info", "phase": "seed", "msg": f"hydrated {n} existing ids from collection"})
    except PyMongoError as e:
        _log({"level": "warn", "phase": "seed", "msg": "id hydration failed",
              "err": str(e)[:200]})


def _pick_id() -> str | None:
    with _ID_UNIVERSE_LOCK:
        if not _ID_UNIVERSE:
            return None
        return _ID_UNIVERSE[random.randrange(len(_ID_UNIVERSE))]


def worker_loop(tid: int, coll: Collection) -> None:
    if RAMP_SEC > 0 and tid > 0:
        # Spread startup evenly across RAMP_SEC seconds to smooth connection burst.
        delay = (tid / max(1, THREADS - 1)) * RAMP_SEC
        time.sleep(delay)

    rng = random.Random(tid ^ int(time.time_ns()))
    while not STOP.is_set():
        r = rng.random()
        try:
            if r < INSERT_RATIO:
                _do_insert(coll, rng)
            elif r < INSERT_RATIO + UPDATE_RATIO:
                _do_update(coll, rng)
            elif r < INSERT_RATIO + UPDATE_RATIO + READ_RATIO:
                _do_read(coll, rng)
            else:
                _do_delete(coll, rng)
        except Exception as e:  # noqa: BLE001
            METRICS.record("worker_uncaught", 0, ok=False)
            _log({"level": "warn", "err": str(e)[:200]})


def _timed(op: str, fn) -> None:
    t0 = time.perf_counter_ns()
    ok = True
    try:
        fn()
    except PyMongoError:
        ok = False
    finally:
        METRICS.record(op, time.perf_counter_ns() - t0, ok)


def _do_insert(coll: Collection, rng: random.Random) -> None:
    _id = str(uuid.uuid4())
    doc = {"_id": _id, "payload": _make_payload(DOC_SIZE_BYTES), "kind": "run"}
    _timed("insert", lambda: coll.insert_one(doc))
    with _ID_UNIVERSE_LOCK:
        _ID_UNIVERSE.append(_id)


def _do_update(coll: Collection, rng: random.Random) -> None:
    if BIZKEY_FIELD:
        # Filter by a non-_id business key (reproduces risprod.inventory): the proxy
        # sees a DocumentKey with no top-level _id, exercising BucketForDocumentKey.
        key = f"{BIZKEY_FIELD}-{rng.randrange(BIZKEY_CARDINALITY)}"
        _timed("update", lambda: coll.update_one(
            {BIZKEY_FIELD: key}, {"$set": {"upd_at": time.time_ns()}}))
        return
    _id = _pick_id()
    if _id is None:
        _do_insert(coll, rng)
        return
    _timed("update", lambda: coll.update_one({"_id": _id}, {"$set": {"upd_at": time.time_ns()}}))


def _do_read(coll: Collection, rng: random.Random) -> None:
    _id = _pick_id()
    if _id is None:
        _do_insert(coll, rng)
        return
    _timed("read", lambda: coll.find_one({"_id": _id}, projection={"payload": 0}))


def _do_delete(coll: Collection, rng: random.Random) -> None:
    _id = _pick_id()
    if _id is None:
        return
    with _ID_UNIVERSE_LOCK:
        try:
            _ID_UNIVERSE.remove(_id)
        except ValueError:
            pass
    _timed("delete", lambda: coll.delete_one({"_id": _id}))


# ---------- bulk / bulk_fail workers ----------

def bulk_worker_loop(tid: int, coll: Collection, force_failures: bool) -> None:
    if RAMP_SEC > 0 and tid > 0:
        time.sleep((tid / max(1, THREADS - 1)) * RAMP_SEC)
    rng = random.Random(tid ^ int(time.time_ns()))
    last_batch_ids: list[str] = []
    op_batch  = "bulk_batch"
    op_doc    = "bulk_doc"
    op_partial = "bulk_batch_partial"
    op_err    = "bulk_batch_error"

    while not STOP.is_set():
        docs = []
        ids: list[str] = []
        for _ in range(BATCH_SIZE):
            _id = str(uuid.uuid4())
            docs.append({"_id": _id, "payload": _make_payload(DOC_SIZE_BYTES), "kind": "bulk"})
            ids.append(_id)

        # Optionally inject a duplicate _id from the last batch to force a per-doc failure.
        forced_dup = False
        if force_failures and last_batch_ids and rng.random() < BULK_FAILURE_RATIO:
            dup_id = last_batch_ids[rng.randrange(len(last_batch_ids))]
            # Replace a random doc's _id with the duplicate.
            docs[rng.randrange(len(docs))]["_id"] = dup_id
            forced_dup = True

        t0 = time.perf_counter_ns()
        inserted_count = 0
        try:
            result = coll.insert_many(docs, ordered=False)
            inserted_count = len(result.inserted_ids)
            METRICS.record(op_batch, time.perf_counter_ns() - t0, ok=True)
        except BulkWriteError as bwe:
            n_errs = len(bwe.details.get("writeErrors", []))
            inserted_count = max(0, len(docs) - n_errs)
            # partial success: batch operation itself is not a hard failure.
            METRICS.record(op_partial, time.perf_counter_ns() - t0, ok=True)
            if not forced_dup:
                _log({"level": "warn", "op": op_partial, "write_errors": n_errs,
                      "sample": str(bwe.details.get("writeErrors", [{}])[0])[:200]})
        except PyMongoError as e:
            METRICS.record(op_err, time.perf_counter_ns() - t0, ok=False)
            _log({"level": "warn", "op": op_err, "err": str(e)[:200]})

        # Count per-doc throughput.
        for _ in range(inserted_count):
            METRICS.record(op_doc, 0, ok=True)

        # Track ids we successfully inserted so we can force future dups.
        if inserted_count > 0:
            last_batch_ids = ids[:inserted_count]
        with _ID_UNIVERSE_LOCK:
            _ID_UNIVERSE.extend(ids[:inserted_count])
            if len(_ID_UNIVERSE) > 100_000:
                del _ID_UNIVERSE[: len(_ID_UNIVERSE) - 100_000]


# ---------- large-doc worker ----------

def large_worker_loop(tid: int, coll: Collection) -> None:
    if RAMP_SEC > 0 and tid > 0:
        time.sleep((tid / max(1, THREADS - 1)) * RAMP_SEC)
    # Pre-generate one big payload per thread to avoid recomputing it each op.
    payload = _make_payload(LARGE_DOC_BYTES)
    while not STOP.is_set():
        _id = str(uuid.uuid4())
        doc = {"_id": _id, "payload": payload, "kind": "large",
               "size_bytes": LARGE_DOC_BYTES}
        _timed("large_insert", lambda: coll.insert_one(doc))
        # Also read it back to characterize large-doc read path.
        _timed("large_read", lambda: coll.find_one({"_id": _id}))


# ---------- query worker ----------

def query_worker_loop(tid: int, coll: Collection) -> None:
    if RAMP_SEC > 0 and tid > 0:
        time.sleep((tid / max(1, THREADS - 1)) * RAMP_SEC)
    rng = random.Random(tid ^ int(time.time_ns()))
    while not STOP.is_set():
        if rng.random() < 0.5:
            _timed("query_find_sort_limit",
                   lambda: list(coll.find({"kind": "seed"},
                                          projection={"payload": 0})
                                    .sort([("_id", 1)])
                                    .limit(QUERY_LIMIT)))
        else:
            pipeline = [
                {"$match": {"kind": "seed"}},
                {"$limit": QUERY_AGG_MATCH_LIMIT},
                {"$group": {"_id": None, "n": {"$sum": 1},
                            "avg_payload_len": {"$avg": {"$strLenBytes": "$payload"}}}},
            ]
            _timed("query_aggregate", lambda: list(coll.aggregate(pipeline)))


# ---------- transaction worker ----------

def txn_worker_loop(tid: int, client: MongoClient) -> None:
    if MODE_UNSUPPORTED.get("txn"):
        return
    if RAMP_SEC > 0 and tid > 0:
        time.sleep((tid / max(1, THREADS - 1)) * RAMP_SEC)
    coll = client[DB_NAME][COLL_NAME]
    rng  = random.Random(tid ^ int(time.time_ns()))

    while not STOP.is_set():
        want_abort = rng.random() < TXN_ABORT_RATIO
        t0 = time.perf_counter_ns()
        session = None
        try:
            session = client.start_session()
            session.start_transaction()
            for _ in range(TXN_OPS_PER_TXN):
                if STOP.is_set():
                    break
                _id = str(uuid.uuid4())
                doc = {"_id": _id, "payload": _make_payload(DOC_SIZE_BYTES), "kind": "txn"}
                coll.insert_one(doc, session=session)
                METRICS.record("txn_op_write", 0, ok=True)
            if want_abort:
                session.abort_transaction()
                METRICS.record("txn_abort", time.perf_counter_ns() - t0, ok=True)
            else:
                session.commit_transaction()
                METRICS.record("txn_commit", time.perf_counter_ns() - t0, ok=True)
        except OperationFailure as e:
            # Detect "feature not supported" style failures and mark the whole mode dead.
            msg = (e.details or {}).get("errmsg", str(e))
            unsupported_hint = any(k in msg.lower() for k in
                                   ("not supported", "unrecognized", "unimplemented",
                                    "not implemented", "cannot start transaction",
                                    "startsession is not supported"))
            if unsupported_hint and "txn" not in MODE_UNSUPPORTED:
                MODE_UNSUPPORTED["txn"] = msg[:500]
                _log({"level": "warn", "kind": "txn_unsupported",
                      "msg": "server rejected transaction; workers exiting",
                      "server_err": msg[:500]})
                METRICS.record("txn_unsupported", time.perf_counter_ns() - t0, ok=False)
                try:
                    if session is not None:
                        session.abort_transaction()
                except Exception:  # noqa: BLE001
                    pass
                break
            METRICS.record("txn_error", time.perf_counter_ns() - t0, ok=False)
            _log({"level": "warn", "kind": "txn_error", "err": msg[:200]})
        except PyMongoError as e:
            METRICS.record("txn_error", time.perf_counter_ns() - t0, ok=False)
            _log({"level": "warn", "kind": "txn_error", "err": str(e)[:200]})
        finally:
            if session is not None:
                try:
                    session.end_session()
                except Exception:  # noqa: BLE001
                    pass


# ---------- lag probe ----------

def lag_probe_loop(proxy_coll: Collection, secondary_coll: Collection) -> None:
    if LAG_PROBE_HZ <= 0:
        return
    interval = 1.0 / LAG_PROBE_HZ
    while not STOP.is_set():
        loop_t0 = time.perf_counter()
        _id = "probe-" + str(uuid.uuid4())
        doc = {"_id": _id, "probe": True,
               "wall_utc": datetime.now(timezone.utc).isoformat()}
        insert_t0 = time.perf_counter_ns()
        try:
            proxy_coll.insert_one(doc)
        except PyMongoError as e:
            METRICS.record("probe_insert", time.perf_counter_ns() - insert_t0, ok=False)
            _log({"level": "warn", "op": "probe_insert", "err": str(e)[:200]})
            _sleep_remaining(loop_t0, interval)
            continue
        insert_done_ns = time.perf_counter_ns()
        METRICS.record("probe_insert", insert_done_ns - insert_t0, ok=True)

        deadline_ns = insert_done_ns + LAG_PROBE_TO_S * 1_000_000_000
        found = False
        while time.perf_counter_ns() < deadline_ns and not STOP.is_set():
            try:
                if secondary_coll.find_one({"_id": _id}, projection={"_id": 1}) is not None:
                    found = True
                    break
            except PyMongoError:
                pass  # secondary may not yet be readable; retry
            time.sleep(0.02)
        if found:
            lag_ns = time.perf_counter_ns() - insert_done_ns
            METRICS.record_lag(lag_ns)
        else:
            METRICS.record_probe_timeout()
            _log({"level": "warn", "op": "probe", "msg": f"not visible on secondary in {LAG_PROBE_TO_S}s",
                  "id": _id})
        _sleep_remaining(loop_t0, interval)


def _sleep_remaining(loop_t0: float, interval: float) -> None:
    elapsed = time.perf_counter() - loop_t0
    if elapsed < interval:
        STOP.wait(interval - elapsed)


# ---------- reporter ----------

def reporter_loop() -> None:
    next_tick = time.monotonic() + LOG_EVERY_SEC
    while not STOP.is_set():
        wait = max(0.0, next_tick - time.monotonic())
        if STOP.wait(wait):
            break
        snap = METRICS.snapshot_and_reset()
        for op, (count, errs, samples) in snap["ops"].items():
            record = {
                "level": "info",
                "kind": "op_stats",
                "op": op,
                "window_sec": LOG_EVERY_SEC,
                "count": count,
                "errors": errs,
                "ops_per_sec": round(count / LOG_EVERY_SEC, 2),
                **_lat_stats(samples, count, errs),
            }
            _log(record)
        if snap["lag_ns"]:
            record = {
                "level": "info",
                "kind": "lag_stats",
                "window_sec": LOG_EVERY_SEC,
                "count": len(snap["lag_ns"]),
                "probe_timeouts": snap["probe_timeouts"],
                **_lat_stats(snap["lag_ns"], len(snap["lag_ns"]), 0),
            }
            record["p50_lag_ms"] = record.pop("p50_ms")
            record["p95_lag_ms"] = record.pop("p95_ms")
            record["p99_lag_ms"] = record.pop("p99_ms")
            record["max_lag_ms"] = record.pop("max_ms")
            record["mean_lag_ms"] = record.pop("mean_ms")
            _log(record)
        elif snap["probe_timeouts"]:
            _log({"level": "warn", "kind": "lag_stats",
                  "window_sec": LOG_EVERY_SEC, "count": 0,
                  "probe_timeouts": snap["probe_timeouts"]})
        next_tick += LOG_EVERY_SEC


# ---------- driver ----------

def _log(record: dict[str, Any]) -> None:
    record.setdefault("t", datetime.now(timezone.utc).isoformat())
    print(json.dumps(record, default=str), flush=True)


def _install_signal_handlers() -> None:
    def _handle(signum, _frame):
        _log({"level": "info", "msg": f"received signal {signum}, stopping"})
        STOP.set()
    signal.signal(signal.SIGINT, _handle)
    signal.signal(signal.SIGTERM, _handle)


def main() -> int:
    _install_signal_handlers()
    _log({"level": "info", "msg": "loadgen starting",
          "workload_mode": WORKLOAD_MODE,
          "threads": THREADS, "duration_sec": DURATION_SEC,
          "ratios": {"insert": INSERT_RATIO, "update": UPDATE_RATIO,
                     "read": READ_RATIO, "delete": DELETE_RATIO},
          "doc_size_bytes": DOC_SIZE_BYTES,
          "large_doc_bytes": LARGE_DOC_BYTES,
          "batch_size": BATCH_SIZE,
          "bulk_failure_ratio": BULK_FAILURE_RATIO,
          "txn_abort_ratio": TXN_ABORT_RATIO,
          "txn_ops_per_txn": TXN_OPS_PER_TXN,
          "query_limit": QUERY_LIMIT,
          "seed_count": SEED_COUNT,
          "seed_threads": SEED_THREADS,
          "seed_skip_if_count_ge": SEED_SKIP_IF_COUNT_GE,
          "lag_probe_hz": LAG_PROBE_HZ if SECONDARY_URI else 0,
          "ramp_sec": RAMP_SEC,
          "db": DB_NAME, "coll": COLL_NAME})

    proxy_client = MongoClient(
        PROXY_URI,
        maxPoolSize=max(THREADS + 4, 32),
        retryWrites=False,      # proxy handles mirror; keep client simple
        serverSelectionTimeoutMS=15000,
        connectTimeoutMS=15000,
        socketTimeoutMS=60000,
        appname=f"dwp-loadgen-{WORKLOAD_MODE}",
    )
    proxy_coll = proxy_client[DB_NAME][COLL_NAME]

    secondary_coll: Collection | None = None
    if SECONDARY_URI and LAG_PROBE_HZ > 0:
        sec_client = MongoClient(
            SECONDARY_URI,
            maxPoolSize=8,
            read_preference=ReadPreference.PRIMARY_PREFERRED,
            serverSelectionTimeoutMS=15000,
            connectTimeoutMS=15000,
            socketTimeoutMS=15000,
            appname="dwp-loadgen-probe",
        )
        secondary_coll = sec_client[DB_NAME][COLL_NAME]

    # Ping both.
    try:
        proxy_client.admin.command("ping")
        _log({"level": "info", "msg": "proxy ping ok"})
    except PyMongoError as e:
        _log({"level": "fatal", "msg": "proxy ping failed", "err": str(e)[:400]})
        return 3
    if secondary_coll is not None:
        try:
            secondary_coll.database.client.admin.command("ping")
            _log({"level": "info", "msg": "secondary ping ok"})
        except PyMongoError as e:
            _log({"level": "warn", "msg": "secondary ping failed, disabling lag probe",
                  "err": str(e)[:400]})
            secondary_coll = None

    seed_phase(proxy_coll)

    if WORKLOAD_MODE == "seed_only":
        _log({"level": "info", "kind": "final_summary",
              "workload_mode": WORKLOAD_MODE,
              "ops": {}, "lag_secondary": None, "probe_timeouts": 0,
              "notes": "seed_only run \u2014 no workload phase executed"})
        _log({"level": "info", "msg": "loadgen finished"})
        return 0

    if WARMUP_SEC > 0:
        _log({"level": "info", "phase": "warmup",
              "msg": f"discarding first {WARMUP_SEC}s of stats"})

    reporter = threading.Thread(target=reporter_loop, name="reporter", daemon=True)
    reporter.start()

    workers: list[threading.Thread] = []
    for i in range(THREADS):
        if WORKLOAD_MODE == "mixed":
            target, args = worker_loop, (i, proxy_coll)
        elif WORKLOAD_MODE == "bulk":
            target, args = bulk_worker_loop, (i, proxy_coll, False)
        elif WORKLOAD_MODE == "bulk_fail":
            target, args = bulk_worker_loop, (i, proxy_coll, True)
        elif WORKLOAD_MODE == "large":
            target, args = large_worker_loop, (i, proxy_coll)
        elif WORKLOAD_MODE == "query":
            target, args = query_worker_loop, (i, proxy_coll)
        elif WORKLOAD_MODE == "txn":
            target, args = txn_worker_loop, (i, proxy_client)
        else:
            raise RuntimeError(f"unhandled WORKLOAD_MODE {WORKLOAD_MODE}")
        t = threading.Thread(target=target, name=f"w{i}", args=args, daemon=True)
        t.start()
        workers.append(t)

    probe_thread: threading.Thread | None = None
    if secondary_coll is not None:
        probe_thread = threading.Thread(target=lag_probe_loop, name="probe",
                                        args=(proxy_coll, secondary_coll), daemon=True)
        probe_thread.start()

    # Warmup — reset stats after WARMUP_SEC.
    if WARMUP_SEC > 0 and not STOP.wait(WARMUP_SEC):
        METRICS.snapshot_and_reset()
        _log({"level": "info", "phase": "measure", "msg": "warmup complete, measurement window starts now"})

    STOP.wait(DURATION_SEC)
    STOP.set()

    _log({"level": "info", "msg": "stopping workers"})
    for t in workers:
        t.join(timeout=5)
    if probe_thread is not None:
        probe_thread.join(timeout=5)
    reporter.join(timeout=2)

    summary = METRICS.lifetime_summary()
    summary["workload_mode"] = WORKLOAD_MODE
    summary["duration_sec"]  = DURATION_SEC
    if MODE_UNSUPPORTED:
        summary["mode_unsupported"] = dict(MODE_UNSUPPORTED)
    _log({"level": "info", "kind": "final_summary", **summary})
    _log({"level": "info", "msg": "loadgen finished"})
    return 0


if __name__ == "__main__":
    sys.exit(main())
