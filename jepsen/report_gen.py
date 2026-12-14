#!/usr/bin/env python3
"""Generate jepsen/REPORT.md from the per-suite Jepsen evidence.

Reads jepsen/jepsen-data/<suite>/latest/results.edn for each suite and writes
a Markdown report: consistency verdict (the bar) plus informational
throughput/latency stats (no SLA). Exits 1 if any suite is missing, invalid,
or carries failures.

Usage: python3 jepsen/report_gen.py
"""

import os
import re
import sys

SUITE_ORDER = [
    "register",
    "register-multi",
    "kill-leader",
    "double-kill",
    "churn",
    "partition-halves",
    "partition-random",
    "mixed",
    "snapshot-install",
    "soak",
    "marathon",
    "endurance-smoke",
    "endurance",
    "endurance-hot",
    "endurance-extreme",
]

SUITE_DESC = {
    "register": "Baseline: 1 key, concurrency 1, no faults (10 ops).",
    "register-multi": "5 keys x 10 ops, concurrency 10, occasional node kill/start cycle.",
    "kill-leader": "5 keys x 10 ops, concurrency 10, repeated random-node kill/start cycles.",
    "double-kill": "5 keys x 10 ops, concurrency 10, two distinct nodes killed concurrently — the thinnest possible quorum (3 of 5) carries the run.",
    "churn": "5 keys x 10 ops, concurrency 10, six rapid kill/start flaps with 1-2 s spacing — leadership changes faster than Raft's election timeout.",
    "partition-halves": "5 keys x 10 ops, concurrency 10, two 2v3 partition/heal cycles.",
    "partition-random": "5 keys x 10 ops, concurrency 10, two single-node isolation/heal cycles.",
    "mixed": "5 keys x 10 ops, concurrency 10, interleaved kill/start + partition/heal.",
    "snapshot-install": "5 keys x 200 ops (1000 data ops), concurrency 10: one node is killed at t~0 and held down 15 s so the other four commit 512+ ops and the leader compacts past its index; on restart the target's volatile log is empty, so it MUST adopt a snapshot (state + idempotency-token set) and traffic keeps flowing through it — the only suite that exercises the InstallSnapshot path end-to-end.",
    "soak": "Long-duration soak: 5 keys x 20 ops (100 data ops), concurrency 10, 8 kill/start cycles + 2 partition/heal cycles (~82 s of fault injection).",
    "marathon": "Long consistency + stress gauntlet: 5 keys x 400 ops (2000 data ops), concurrency 10, ~2.5-3 min of fault injection — every node is a fault victim at least once, three distinct nodes held down 15 s each (each forces a leader compaction + snapshot install on restart, so the token-through-snapshot path runs up to 3x per run), interleaved with double-kills at the thinnest quorum (3 of 5), 2v3 + single-node partitions, and churn bursts.",
    "endurance-smoke": "Fast smoke of the endurance harness: 5 keys at 20 ops/s over 3 chaos rotations (kill/start cycles plus one 2v3 partition/heal), ~6.7 min — verifies the rotation loop, token propagation, and the snapshot path at realistic pace before the long runs.",
    "endurance": "Long-duration consistency soak: 5 keys at 20 ops/s through 80 chaos rotations with 75 s holds (single and double kills at the thinnest 3-of-5 quorum, 2v3 partitions, churn bursts, single-node isolations), ~2 h 45 m — sustained traffic across repeated leadership changes and snapshot installs.",
    "endurance-hot": "High-load soak: 50 keys at 120 ops/s under the same 70-rotation chaos profile as `endurance` (~2 h 30 m). Pushes throughput, memory, and network while the unbounded idempotency-token set stays sized under the 320 MB per-node heap ceiling, so an OOM kill cannot masquerade as a consistency RED.",
    "endurance-extreme": "Highest-load soak: a HUNDRED WGL-validated keys at a 180 ops/s target (1.5x `endurance-hot`) under the same 75 s-hold chaos (50 rotations, every restart a forced snapshot install), ~1 h 30 m. The write count stays inside `endurance-hot`'s proven ~540k appliedWriteTokens budget, so the token set and its snapshot-install double-hold stay under the 320 MB per-node heap ceiling.",
}

# ── Minimal EDN reader (sufficient for Jepsen results.edn) ────────────────────

class Tagged:
    """A #tagged EDN value, e.g. #knossos.model.Register{:value 526}."""
    def __init__(self, tag, val):
        self.tag = tag
        self.val = val
    def __repr__(self):
        return "#" + self.tag + repr(self.val)


def _tokenize(s):
    toks = []
    i, n = 0, len(s)
    while i < n:
        c = s[i]
        if c in " \t\r\n,":
            i += 1
        elif c == ";":
            while i < n and s[i] != "\n":
                i += 1
        elif c in "{}[]()":
            toks.append(c)
            i += 1
        elif c == '"':
            j, buf = i + 1, []
            while j < n and s[j] != '"':
                if s[j] == "\\" and j + 1 < n:
                    _esc = {110: "\n", 116: "\t", 114: "\r", 34: "\u0022", 92: "\u005c"}
                    buf.append(_esc.get(ord(s[j + 1]), s[j + 1]))
                    j += 2
                else:
                    buf.append(s[j])
                    j += 1
            toks.append(("str", "".join(buf)))
            i = j + 1
        elif c == "#":
            j = i + 1
            if j < n and s[j] in "([":
                toks.append("#" + s[j])
                i = j + 1
            else:
                while j < n and (s[j].isalnum() or s[j] in "-._/"):
                    j += 1
                toks.append("#" + s[i + 1:j])
                i = j
        else:
            j = i
            while j < n and s[j] not in " \t\r\n{}[]();\"\u002c":
                j += 1
            toks.append(s[i:j])
            i = j
    return toks


def _atom(text):
    if text == "true":
        return True
    if text == "false":
        return False
    if text == "nil":
        return None
    if text.startswith(":"):
        return text[1:]
    if re.fullmatch(r"-?\d+", text):
        return int(text)
    if re.fullmatch(r"-?\d+\.\d+([Ee][+-]?\d+)?", text):
        return float(text)
    return text


class Edn:
    def __init__(self, text):
        self.toks = _tokenize(text)
        self.i = 0

    def peek(self):
        return self.toks[self.i] if self.i < len(self.toks) else None

    def take(self):
        t = self.toks[self.i]
        self.i += 1
        return t

    def keyish(self, t):
        if isinstance(t, str) and not t.startswith("#"):
            return _atom(t)
        if isinstance(t, tuple) and t[0] == "str":
            return t[1]
        raise ValueError("bad EDN key: %r" % (t,))

    def value(self):
        t = self.peek()
        if t == "{":
            self.take()
            d = {}
            while True:
                t = self.take()
                if t == "}":
                    return d
                d[self.keyish(t)] = self.value()
        if t == "[":
            self.take()
            v = []
            while True:
                t = self.take()
                if t == "]":
                    return v
                v.append(self.revalue(t))
        if t == "(":
            self.take()
            v = []
            while True:
                t = self.take()
                if t == ")":
                    return v
                v.append(self.revalue(t))
        return self.revalue(self.take())

    def revalue(self, t):
        if isinstance(t, str) and t.startswith("#") and len(t) > 1:
            return Tagged(t[1:], self.value())
        if isinstance(t, tuple):
            if t[0] == "str":
                return t[1]
            raise ValueError("unexpected token %r" % (t,))
        return _atom(t)


def load_edn(path):
    with open(path, "r", encoding="utf-8") as f:
        return Edn(f.read()).value()


# ── Report pieces ──────────────────────────────────────────────────────────────

def get(d, *path, default=None):
    cur = d
    for k in path:
        if not isinstance(cur, dict):
            return default
        cur = cur.get(k)
        if cur is None:
            return default
    return cur


def fmt(x, nd=1):
    if x is None:
        return "–"
    if isinstance(x, float):
        if x == int(x):
            return "%.0f" % x
        return ("%%.%df" % nd) % x
    return str(x)


def full_span_s(history_path):
    """Total run span (first op -> last op) in seconds, from history.edn.

    For soak-style suites this includes the fault-injection tail after the last
    data op completed; for fault-free suites it is ~= the data span."""
    times = []
    with open(history_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line.startswith("{"):
                continue
            d = Edn(line).value()
            t = d.get("time")
            if isinstance(t, int):
                times.append(t)
    if len(times) < 2:
        return None
    return (max(times) - min(times)) / 1e9


def summary_row(name, res, run_s):
    valid = res.get("valid?")
    lin_valid = get(res, "linearizability", "valid?")
    perf = get(res, "perf", "perf", default={})
    byf = get(perf, "data-completions", "by-f", default={})
    ok_r = get(byf, "read", "ok", default=0)
    ok_w = get(byf, "write", "ok", default=0)
    info = get(byf, "read", "info", default=0) + get(byf, "write", "info", default=0)
    total = get(perf, "data-completions", "total", default=0)
    dur = perf.get("duration-s")
    tp = perf.get("throughput-ops-per-s")
    rl = get(perf, "latency-ms", "read", default={})
    wl = get(perf, "latency-ms", "write", default={})

    def lat(q, m):
        return fmt(m.get(q)) if isinstance(m, dict) else "–"

    verdict = "GREEN" if valid and lin_valid else "RED"
    return ("| %s | %s | %s | %d/%d | %s | %s | %s | %s | %s/%s | %s/%s | %d |" % (
        name,
        verdict,
        "valid" if lin_valid else "INVALID",
        ok_r, ok_w,
        info,
        fmt(run_s),
        fmt(dur),
        fmt(tp),
        lat("p50", rl), lat("p99", rl),
        lat("p50", wl), lat("p99", wl),
        perf.get("nemesis-ops", 0),
    ))


def detail_section(name, res, run_s=None):
    lines = ["### %s" % name, "", SUITE_DESC[name], ""]
    perf = get(res, "perf", "perf", default={})
    if not perf or perf.get("error"):
        lines += ["_Perf stats unavailable: %s_" % (perf.get("error", "missing"),), ""]
        return "\n".join(lines)
    dur = perf.get("duration-s", 0.0) or 0.0
    if run_s and dur and run_s > 1.5 * dur:
        lines.append("Data ops were issued within a %ss span of a %ss-long run: the clients" % (fmt(dur), fmt(run_s)))
        lines.append("blocked and retried through the fault windows, then completed in bursts —")
        lines.append("the window table below is therefore relative to the data span, not the full run.")
        lines.append("")

    # Latency quantiles
    lines += ["**Latency (ms, `:ok` ops only):**", "",
              "| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |",
              "|---|---|---|---|---|---|---|---|---|---|"]
    for f in ("read", "write"):
        m = get(perf, "latency-ms", f, default={})
        if isinstance(m, dict) and m.get("count"):
            lines.append("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
                f, m["count"], fmt(m["min"]), fmt(m["mean"]),
                fmt(m["p50"]), fmt(m["p75"]), fmt(m["p90"]),
                fmt(m["p99"]), fmt(m["p999"]), fmt(m["max"])))
    lines.append("")

    # Windows: completed data ops in 10 equal time windows
    wins = perf.get("windows", [])
    if wins and dur > 0:
        wsec = dur / 10.0
        wsec_s = ("%.2f" if wsec < 1 else "%.1f") % wsec
        lines.append("**Throughput over time (10 equal windows of %ss):**" % wsec_s)
        lines.append("")
        lines.append("| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |")
        lines.append("|---|---|---|---|---|---|---|---|---|---|---|")
        lines.append("| ops | %s |" % " | ".join(str(w) for w in wins))
        lines.append("| ops/s | %s |" % " | ".join(fmt(w / wsec) for w in wins))
        lines.append("")

    # Completion mix
    byf = get(perf, "data-completions", "by-f", default={})
    if byf:
        parts = []
        for f in sorted(byf):
            c = byf[f]
            parts.append("%s: %d ok / %d info / %d fail" % (f, c.get("ok", 0), c.get("info", 0), c.get("fail", 0)))
        lines.append("Completions — %s; nemesis ops: %d." % ("; ".join(parts), perf.get("nemesis-ops", 0)))
        lines.append("")
    return "\n".join(lines)


def main():
    root = os.path.dirname(os.path.abspath(__file__))
    data = os.path.join(root, "jepsen-data")
    out_path = os.path.join(root, "REPORT.md")

    results = {}
    runs = {}
    problems = []
    for name in SUITE_ORDER:
        p = os.path.join(data, name, "latest", "results.edn")
        if not os.path.exists(p):
            problems.append("%s: missing evidence at %s" % (name, p))
            continue
        results[name] = load_edn(p)
        h = os.path.join(os.path.dirname(p), "history.edn")
        if os.path.exists(h):
            runs[name] = full_span_s(h)

    all_green = (set(results) == set(SUITE_ORDER)
                 and all(r.get("valid?") and get(r, "linearizability", "valid?") for r in results.values()))

    L = []
    L.append("# RaftCache Jepsen Report")
    L.append("")
    L.append("5-node Docker cluster (`node1`–`node5`), Jepsen 0.3.16.")
    L.append("")
    L.append("**Consistency bar:** WGL write-linearizability over the Knossos")
    L.append("`Register` model, per key (both writes and read return values are")
    L.append("validated). The driver contract forbids `:fail` data ops; liveness")
    L.append("is enforced by the client (ops retry to `:ok`).")
    L.append("")
    L.append("> **Throughput/latency numbers are informational only.** No SLA or")
    L.append("> performance target was set; the perf checker always reports")
    L.append("> `:valid? true` and cannot affect the consistency verdict. Treat")
    L.append("> every number below as an observation, not a guarantee.")
    L.append("")
    L.append("## Verdict")
    L.append("")
    if all_green:
        L.append("**GREEN — all %d suites validate linearizability** under WGL, with zero `:fail` data ops." % len(SUITE_ORDER))
    else:
        L.append("**RED — one or more suites failed or are missing:**")
        for p in problems:
            L.append("- " + p)
        for name in SUITE_ORDER:
            if name in results and not (results[name].get("valid?") and get(results[name], "linearizability", "valid?")):
                L.append("- %s: not valid" % name)
    L.append("")
    L.append("## Summary")
    L.append("")
    L.append("| suite | verdict | linearizability | ok read/write | info ops | run (s) | data span (s) | throughput (ops/s) | read p50/p99 (ms) | write p50/p99 (ms) | fault ops |")
    L.append("|---|---|---|---|---|---|---|---|---|---|---|")
    for name in SUITE_ORDER:
        if name in results:
            L.append(summary_row(name, results[name], runs.get(name)))
        else:
            L.append("| %s | NO EVIDENCE | – | – | – | – | – | – | –/– | –/– | – |" % name)
    L.append("")
    L.append("`run` is the full wall-clock span of the run (first to last op, including fault")
    L.append("injection); `data span` is the span over which data ops were issued, which is the")
    L.append("basis of the throughput and latency numbers. Under sustained faults the client")
    L.append("threads block-retry, so the two differ (see `soak`).")
    L.append("")
    L.append("## Per-suite detail")
    L.append("")
    for name in SUITE_ORDER:
        if name in results:
            L.append(detail_section(name, results[name], runs.get(name)))
    L.append("## Reproduction & evidence")
    L.append("")
    L.append("Each suite's history and result are on disk under `jepsen/jepsen-data/<suite>/latest/`")
    L.append("(`history.edn`, `results.edn`). Run a single suite with:")
    L.append("")
    L.append("```sh")
    L.append('CP="$(cat <jepsen-classpath>):jepsen/src/clj"')
    L.append("java -Xmx1g -cp \"$CP\" clojure.main -m raftcache.runner <suite>")
    L.append("```")
    L.append("")
    L.append("where `<suite>` is one of: " + " | ".join(SUITE_ORDER) + " | `all`.")
    L.append("")

    with open(out_path, "w", encoding="utf-8") as f:
        f.write("\n".join(L))

    print("wrote %s" % out_path)
    print("verdict: %s" % ("GREEN" if all_green else "RED"))
    sys.exit(0 if all_green else 1)


if __name__ == "__main__":
    main()
