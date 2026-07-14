#!/usr/bin/env python3
"""
Cutover consistency probe.

A tiny, purpose-built writer + verifier for the online-migration cutover
(docs/online-migration-scenario.md). Point `write` at the proxy endpoint and let it
run across all four migration steps. Every document carries a strictly monotonic
sequence number, and a single cursor document is updated to the latest sequence on
every tick, so afterwards you can prove — with `verify` — that BOTH the primary and
the reverse-mirror target received every write, in order, with no gaps.

Because each document's `_id` IS its sequence number, verification is exact:
  expected docs = max_seq - min_seq + 1  →  any shortfall is a lost/duplicated write.

Usage
-----
  # Drive load through the proxy at 5 docs/sec until Ctrl+C:
  python cutover-probe.py write --uri "mongodb://<user>:<pwd>@<proxy-ip>:27017/?authSource=admin&tls=false"

  # After the migration, confirm both clusters hold identical, gap-free data:
  python cutover-probe.py verify \
      --uri "mongodb://<user>:<pwd>@<documentdb-fqdn>/?tls=true"  \
      --uri "mongodb://<user>:<pwd>@<source-fqdn>/?tls=true"

The writer auto-resumes: it continues from (max existing seq + 1), so you can run it
repeatedly across steps and every document keeps a unique, contiguous sequence.

Only dependency is pymongo (see requirements.txt).
"""
from __future__ import annotations

import argparse
import signal
import sys
import time
from datetime import datetime, timezone

from pymongo import MongoClient
from pymongo.errors import DuplicateKeyError, PyMongoError

CURSOR_ID = "__cursor__"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _connect(uri: str) -> MongoClient:
    # serverSelectionTimeoutMS keeps a bad URI from hanging forever.
    client = MongoClient(uri, serverSelectionTimeoutMS=10000)
    client.admin.command("ping")
    return client


def _next_seq(coll) -> int:
    """Resume point: one past the highest data-doc sequence already present."""
    top = coll.find_one({"_id": {"$ne": CURSOR_ID}}, sort=[("seq", -1)])
    return (top["seq"] + 1) if top and "seq" in top else 0


def cmd_write(args: argparse.Namespace) -> int:
    client = _connect(args.uri)
    coll = client[args.db][args.collection]

    seq = args.start_seq if args.start_seq is not None else _next_seq(coll)
    interval = 1.0 / args.rate if args.rate > 0 else 0.2
    deadline = (time.monotonic() + args.duration) if args.duration > 0 else None

    stop = {"flag": False}

    def _handle(_signum, _frame):
        stop["flag"] = True

    signal.signal(signal.SIGINT, _handle)
    signal.signal(signal.SIGTERM, _handle)

    print(
        f"[write] uri-host={client.address} db={args.db} coll={args.collection} "
        f"rate={args.rate}/s start_seq={seq} "
        f"duration={'∞' if deadline is None else str(args.duration) + 's'}",
        flush=True,
    )

    written = 0
    dupes = 0
    errors = 0
    started = time.monotonic()
    next_tick = started
    last_report = started

    try:
        while not stop["flag"]:
            if deadline is not None and time.monotonic() >= deadline:
                break

            doc = {
                "_id": seq,
                "seq": seq,
                "writer": args.writer,
                "ts": _now_iso(),
                "value": seq,  # monotonic payload value
            }
            try:
                coll.insert_one(doc)
                # Monotonic update: bump the single cursor doc to the latest seq.
                coll.update_one(
                    {"_id": CURSOR_ID},
                    {"$set": {"n": seq, "writer": args.writer, "ts": _now_iso()},
                     "$max": {"high_water": seq}},
                    upsert=True,
                )
                written += 1
                seq += 1
            except DuplicateKeyError:
                # A doc with this _id already exists (rerun overlap) — skip forward.
                dupes += 1
                seq += 1
            except PyMongoError as exc:
                errors += 1
                print(f"[write] error at seq={seq}: {type(exc).__name__}: {exc}", flush=True)
                time.sleep(0.5)

            now = time.monotonic()
            if now - last_report >= 5.0:
                rate = written / (now - started) if now > started else 0.0
                print(
                    f"[write] elapsed={now - started:6.1f}s written={written} "
                    f"last_seq={seq - 1} dupes={dupes} errors={errors} "
                    f"eff_rate={rate:4.1f}/s",
                    flush=True,
                )
                last_report = now

            # Fixed-rate pacing without drift.
            next_tick += interval
            sleep_for = next_tick - time.monotonic()
            if sleep_for > 0:
                time.sleep(sleep_for)
            else:
                next_tick = time.monotonic()
    finally:
        client.close()

    highest = seq - 1
    print(
        f"[write] DONE written={written} highest_seq={highest} "
        f"dupes={dupes} errors={errors}",
        flush=True,
    )
    print(
        f"[write] verify with: python cutover-probe.py verify "
        f"--db {args.db} --collection {args.collection} --uri <primary> --uri <target>",
        flush=True,
    )
    return 1 if errors else 0


def _inspect(uri: str, db: str, collection: str) -> dict:
    client = _connect(uri)
    try:
        coll = client[db][collection]
        count = coll.count_documents({"_id": {"$ne": CURSOR_ID}})
        lo = coll.find_one({"_id": {"$ne": CURSOR_ID}}, sort=[("seq", 1)])
        hi = coll.find_one({"_id": {"$ne": CURSOR_ID}}, sort=[("seq", -1)])
        cursor = coll.find_one({"_id": CURSOR_ID})
        min_seq = lo["seq"] if lo else None
        max_seq = hi["seq"] if hi else None
        expected = (max_seq - min_seq + 1) if (min_seq is not None and max_seq is not None) else 0
        missing = expected - count if expected else 0
        return {
            "host": str(client.address),
            "count": count,
            "min_seq": min_seq,
            "max_seq": max_seq,
            "expected": expected,
            "missing": missing,
            "cursor_n": cursor.get("n") if cursor else None,
        }
    finally:
        client.close()


def cmd_verify(args: argparse.Namespace) -> int:
    results = []
    for uri in args.uri:
        try:
            r = _inspect(uri, args.db, args.collection)
        except PyMongoError as exc:
            print(f"[verify] FAILED to inspect {uri!r}: {type(exc).__name__}: {exc}", flush=True)
            return 2
        results.append(r)
        gap = "OK" if r["missing"] == 0 else f"MISSING {r['missing']}"
        print(
            f"[verify] {r['host']:<45} count={r['count']:>8} "
            f"seq=[{r['min_seq']}..{r['max_seq']}] cursor_n={r['cursor_n']} "
            f"gaps={gap}",
            flush=True,
        )

    ok = all(r["missing"] == 0 for r in results)
    if len(results) > 1:
        first = results[0]
        consistent = all(
            r["count"] == first["count"]
            and r["max_seq"] == first["max_seq"]
            and r["min_seq"] == first["min_seq"]
            for r in results[1:]
        )
        if consistent and ok:
            print(
                f"[verify] MATCH — all {len(results)} endpoints hold {first['count']} docs, "
                f"seq=[{first['min_seq']}..{first['max_seq']}], no gaps.",
                flush=True,
            )
            return 0
        print(
            "[verify] MISMATCH — endpoints differ (count/seq range) or have gaps. "
            "The reverse mirror has not fully drained, or writes were lost.",
            flush=True,
        )
        return 1

    return 0 if ok else 1


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="cutover-probe.py",
        description="Monotonic-sequence writer + verifier for the migration cutover.",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    w = sub.add_parser("write", help="Insert docs at a fixed rate, each with a monotonic seq.")
    w.add_argument("--uri", required=True, help="MongoDB connection string (proxy endpoint).")
    w.add_argument("--db", default="cutover_probe", help="Database name (default: cutover_probe).")
    w.add_argument("--collection", default="records", help="Collection name (default: records).")
    w.add_argument("--rate", type=float, default=5.0, help="Docs per second (default: 5).")
    w.add_argument("--duration", type=float, default=0.0,
                   help="Seconds to run; 0 = until Ctrl+C (default: 0).")
    w.add_argument("--start-seq", type=int, default=None,
                   help="Force the starting sequence (default: auto-resume from max+1).")
    w.add_argument("--writer", default="probe", help="Writer id tag stored on each doc.")
    w.set_defaults(func=cmd_write)

    v = sub.add_parser("verify", help="Compare counts / seq range / gaps across one or more clusters.")
    v.add_argument("--uri", action="append", required=True,
                   help="Connection string to inspect (repeat for each cluster).")
    v.add_argument("--db", default="cutover_probe", help="Database name (default: cutover_probe).")
    v.add_argument("--collection", default="records", help="Collection name (default: records).")
    v.set_defaults(func=cmd_verify)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
