"""Summarizes lease conflicts and DeleteActor delays from ate-api-server logs.

Usage: python3 holders.py [--all-keys] [LOG ...]  (reads stdin without LOG)
"""
import argparse
import collections
import json
import re
import sys
from datetime import datetime, timedelta

LEASE_TTL = timedelta(seconds=30)
CANCELED = re.compile(r"context canceled|deadline exceeded|DeadlineExceeded|code = Canceled", re.I)


def ts(s):
    head, frac = s.rstrip("Z").split(".")
    return datetime.fromisoformat(f"{head}.{frac[:6]}")


def go_duration(s):
    total = 0.0
    for num, unit in re.findall(r"([\d.]+)(ns|us|µs|ms|s|m|h)", s):
        total += float(num) * {"ns": 1e-9, "us": 1e-6, "µs": 1e-6, "ms": 1e-3, "s": 1, "m": 60, "h": 3600}[unit]
    return timedelta(seconds=total)


def short(op):
    return op.split(".")[-1] if op else "?"


def pct(xs, p):
    return xs[min(len(xs) - 1, int(len(xs) * p))]


def fmt_ms(xs):
    if not xs:
        return "-"
    xs = sorted(x.total_seconds() * 1000 for x in xs)
    return f"p50 {pct(xs, 0.5):.0f}ms  p90 {pct(xs, 0.9):.0f}ms  max {xs[-1]:.0f}ms"


def load(lines, all_keys):
    acquires, conflicts, errors, releases, rpcs = {}, [], [], {}, {}
    for line in lines:
        try:
            d = json.loads(line)
        except ValueError:
            continue
        t = ts(d["time"])
        if d.get("msg") == "Handle RPC":
            if "trace_id" in d:
                rpcs[d["trace_id"]] = {"end": t, "start": t - go_duration(d.get("elapsed-time", "0s")),
                                       "method": d.get("method", ""), "err": d.get("err") or "",
                                       "req": d.get("req") or {}}
            continue
        if "diag_token" not in d:
            continue
        key = d.get("key", "")
        if not all_keys and not key.startswith("lease:actor:"):
            continue
        ev = {"t": t, "key": key, "token": d["diag_token"], "op": short(d.get("diag_op")),
              "trace": d.get("trace_id"), "err": d.get("diag_err")}
        if d["msg"] == "PostgreSQL lease released":
            releases[ev["token"]] = ev
        elif d.get("acquired"):
            acquires[ev["token"]] = ev
        elif ev["err"]:
            errors.append(ev)
        else:
            conflicts.append(ev)
    return acquires, conflicts, errors, releases, rpcs


def canceled_by_caller(rpcs, trace):
    rpc = rpcs.get(trace)
    return bool(rpc and CANCELED.search(rpc["err"]))


def index_by_key(evs):
    out = collections.defaultdict(list)
    for e in evs:
        out[e["key"]].append(e)
    return out


def holder_of(c, idx, releases, rpcs):
    """Returns a label for whoever held c's key at c's time, and for how long."""
    acquires, errors, early = idx["acquires"][c["key"]], idx["errors"][c["key"]], idx["early"][c["key"]]
    live = [a for a in acquires
            if a["t"] <= c["t"] and (a["token"] not in releases or releases[a["token"]]["t"] >= c["t"])]
    if live:
        h = max(live, key=lambda a: a["t"])
        label = h["op"] + (" (its caller gave up)" if canceled_by_caller(rpcs, h["trace"]) else "")
        return label, c["t"] - h["t"]
    orphan = [e for e in errors if c["t"] - LEASE_TTL <= e["t"] <= c["t"]]
    if orphan:
        e = max(orphan, key=lambda e: e["t"])
        kind = "canceled" if CANCELED.search(e["err"]) else "failed"
        return f"orphan: {e['op']} acquire {kind}", c["t"] - e["t"]
    if any(r["t"] >= c["t"] for r in early):
        return "held since before the logs", None
    return "unknown", None


def delete_delays(rpcs):
    """Per actor, the time from a DeleteActor lost to a lease conflict until one succeeds."""
    by_actor = collections.defaultdict(list)
    for r in rpcs.values():
        if r["method"].endswith("/DeleteActor"):
            a = r["req"].get("actor") or {}
            by_actor[(a.get("atespace"), a.get("name"))].append(r)
    delays, stuck = [], 0
    for calls in by_actor.values():
        calls.sort(key=lambda r: r["start"])
        first_conflict = None
        for r in calls:
            if "lease conflict" in r["err"]:
                first_conflict = first_conflict or r["start"]
            elif not r["err"] and first_conflict:
                delays.append(r["end"] - first_conflict)
                first_conflict = None
        stuck += first_conflict is not None
    return delays, stuck


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--all-keys", action="store_true", help="include tag, template, and worker leases")
    ap.add_argument("logs", nargs="*")
    args = ap.parse_args()
    lines = (l for f in args.logs for l in open(f)) if args.logs else sys.stdin
    acquires, conflicts, errors, releases, rpcs = load(lines, args.all_keys)

    idx = {"acquires": index_by_key(acquires.values()), "errors": index_by_key(errors),
           "early": index_by_key(r for r in releases.values() if r["token"] not in acquires)}
    pairs = collections.Counter()
    ages = collections.defaultdict(list)
    for c in conflicts:
        label, age = holder_of(c, idx, releases, rpcs)
        pairs[(c["op"], label)] += 1
        if age is not None:
            ages[(c["op"], label)].append(age)

    print("== lease conflicts: loser, holder, count, how long the holder had held it")
    for (loser, holder), n in pairs.most_common():
        print(f"{n:>6}  {loser:<24} {holder:<40} {fmt_ms(ages[(loser, holder)])}")

    print("\n== failed acquires (a canceled one may leave the row for the lease TTL)")
    errs = collections.Counter((e["op"], "canceled" if CANCELED.search(e["err"]) else "other") for e in errors)
    for (op, kind), n in errs.most_common():
        print(f"{n:>6}  {op:<24} {kind}")

    delays, stuck = delete_delays(rpcs)
    print("\n== DeleteActor: from the first lease conflict until a delete succeeds, per actor")
    print(f"{len(delays):>6}  recovered  {fmt_ms(delays)}")
    print(f"{stuck:>6}  no success before the logs end")

    unreleased = sum(1 for t in acquires if t not in releases)
    unpaired = sum(1 for t in releases if t not in acquires)
    print("\n== log coverage")
    print(f"{unreleased:>6}  acquires with no release (held at the end, or a lost log line)")
    print(f"{unpaired:>6}  releases with no acquire (acquired before the logs start)")


if __name__ == "__main__":
    main()
