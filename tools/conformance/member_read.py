"""member_read.py <out-dir> <host:port,...> <R>

Reads every key member_workload.py judged from EVERY live node with a raw g/G (a node that is not an
owner answers W), compares the owners' copies with what the acknowledged operations imply, and groups
the verdicts by (command class, offset bucket). The offset is the start of the sequence relative to the
`go` mark. Output: <out-dir>/member_report.json and a table on stdout.

Per key, one of: ok | lost (absent where a value was expected) | wrong (another value) |
resurrected (present where absent was expected) | partial (owners disagree) | counter (wrong total) |
ttl_extended | ttl_shortened | ttl_spread | ttl_unreadable (no owner reported a TTL; a replica's W on the
increment-by-0 probe is expected, the primary alone answers it) | cas_bad | pia_bad | unjudged (a sequence
recorded as done without saying what its key must hold).  Keys whose sequence raised are counted as
`err` and not judged. `owners`: the nodes that claimed the key (answered anything but W) were not R.

Exit status: 1 when any key is judged bad, apart from the accepted behaviour in ACCEPTED, or when too
little was judged for the run to mean anything (see README.md, "Membership invariants").
"""
import base64
import collections
import json
import os
import socket
import sys
import time

out_dir = sys.argv[1]
nodes = [n.rsplit(":", 1) for n in sys.argv[2].split(",")]
R = int(sys.argv[3])
# Verdicts that do not fail the run: behaviour docs/architecture.html lists under "Accepted behaviour".
# Each entry is a function of the bad key's detail that says whether it is within what was accepted.
def _parallel_counter_lost_a_few(detail):
    """Increments of one counter issued in parallel during a join's forwarding window can lose a few (one to
    three usually, five seen with twelve increments): the owners end below the expected total, never above it."""
    want = detail["want"]
    try:
        held = [int(v) for st, v in detail["owners"].values() if st == "V"]
    except ValueError:
        return False
    return bool(held) and all(want - MAX_PARALLEL_LOSS <= n < want for n in held)


def _clear_new_key_missing(detail):
    """Writes a client makes right after clear() returned can be missing on one or more owners during a forwarding
    window, every owner included: a forwarded copy of the clear lands after them and drops them (a miss, not a stale
    read). Only keys set after the clear, and any owner that answers one answers its value; a key set before the
    clear back on any owner is a resurrection and is never accepted."""
    if not detail.get("bad_keys"):
        return False
    if any(not bad_key.startswith("b") for bad_key in detail["bad_keys"]):
        return False
    return all(v == detail["want"] for st, v in detail.get("owners", {}).values() if st == "V")


# The most increments a parallel counter was seen to lose (five, in eight joinjoin cells at R=2; a rewind loses
# every increment issued since the stale write), plus one. A bound, not a derivation: a higher loss is read as new.
MAX_PARALLEL_LOSS = 6
ACCEPTED = {("incrpar", "counter"): _parallel_counter_lost_a_few, ("clear", "partial"): _clear_new_key_missing,
            ("clear", "lost"): _clear_new_key_missing}
# A run where more than this share of the sequences raised, or none was judged, proves nothing.
MAX_ERR_SHARE = 0.25
EDGES = [0, 5, 15, 30, 65]
LABELS = ["<0", "0-5", "5-15", "15-30", "30-65", ">=65"]


def bucket(off):
    for i, e in enumerate(EDGES):
        if off < e:
            return LABELS[i]
    return LABELS[-1]


class Conn:
    def __init__(self, host, port):
        self.s = socket.create_connection((host, int(port)), timeout=5)
        self.buf = b""

    def _line(self):
        while b"\n" not in self.buf:
            d = self.s.recv(65536)
            if not d:
                raise EOFError("closed")
            self.buf += d
        line, _, self.buf = self.buf.partition(b"\n")
        return line

    def _bytes(self, n):
        while len(self.buf) < n:
            d = self.s.recv(65536)
            if not d:
                raise EOFError("closed")
            self.buf += d
        data, self.buf = self.buf[:n], self.buf[n:]
        return data

    def get(self, ns, key):
        self.s.sendall(f"g {len(ns)} {len(key)}\n".encode() + ns + key)
        line = self._line()
        if line.startswith(b"V "):
            return ("V", self._bytes(int(line[2:])))
        return (line.decode(), None)

    def ttl(self, ns, key):
        """The key's remaining TTL as the node reports it on an increment by 0: an int, None when the node
        answered without one, or "W" when it declined because it is an owner but not the key's primary
        (i is the primary's alone: a replica answers W even though it holds the copy)."""
        self.s.sendall(f"i {len(ns)} {len(key)} 0\n".encode() + ns + key)
        line = self._line()
        if line.startswith(b"I "):
            p = line.split()
            self._bytes(int(p[1]))
            return int(p[2]) if len(p) > 2 else None
        if line == b"W":
            return "W"
        return None


def clear_bad_keys(r, conns):
    """Every key of a clear sequence whose owners disagree with it (a key set after the clear must be on all
    live owners, a key set before it on none), with how many owners answered a value."""
    out = []
    for e in r["exp"]:
        key = base64.b64decode(e["key"])
        ns = e.get("nsraw", r["ns"]).encode()
        got = {}
        for name, c in conns.items():
            st, val = c.get(ns, key)
            if st != "W":
                got[name] = (st, val)
        if e["k"] == "absent":
            ok = not any(st == "V" for st, _ in got.values())
        else:
            want = base64.b64decode(e["v"])
            ok = bool(got) and all(st == "V" and v == want for st, v in got.values())
        if not ok:
            out.append(f"{key.decode('latin-1')}:{sum(1 for st, _ in got.values() if st == 'V')}/{len(got)}")
    return out


ops = []
marks = {}
for line in open(os.path.join(out_dir, "ops.jsonl")):
    r = json.loads(line)
    if "mark" in r:
        marks[r["mark"]] = r
    else:
        ops.append(r)
go = marks["go"]["t"]
conns = {f"{h}:{p}": Conn(h, p) for h, p in nodes}
now = time.time()

table = collections.defaultdict(lambda: collections.Counter())
examples = collections.defaultdict(list)
owner_counts = collections.Counter()
bad_by_class = collections.defaultdict(list)  # class -> offsets of bad sequences
violations = []  # (class, verdict, offset, key, detail) for every bad sequence not within ACCEPTED
accepted_n = collections.Counter()

for r in ops:
    cls = r["cls"] + ("@ns" if r["ns"] and r["cls"] != "clear" else "")
    if r["cls"] == "clear":
        cls = "clear"
    off = r["t0"] - go
    cell = (cls, bucket(off))
    if r["status"] != "ok":
        table[cell]["err"] += 1
        continue
    bad = None if r["exp"] else ("unjudged", {"note": r.get("note")})
    for e in r["exp"]:
        key = base64.b64decode(e["key"])
        ns = e.get("nsraw", r["ns"]).encode()
        k = e["k"]
        if k in ("cas_bad", "pia_bad"):
            bad = (k, e)
            break
        got = {}
        for name, c in conns.items():
            st, val = c.get(ns, key)
            if st != "W":
                got[name] = (st, val)
        owner_counts[len(got)] += 1
        if len(got) != R:
            bad = ("owners", {"owners": sorted(got)})
            break
        vals = {(st, val) for st, val in got.values()}
        if k == "absent_after" and now < e["tw"] + e["ttl"] + 3:
            continue  # not expired yet when we read: nothing to judge
        if k == "absent" or k == "absent_after":
            if any(st == "V" for st, _ in got.values()):
                bad = ("resurrected", {"owners": {n: (st, (v or b"")[:12].decode("latin-1")) for n, (st, v) in got.items()}})
                break
        elif k in ("val", "ttl"):
            want = base64.b64decode(e["v"])
            present = {n for n, (st, v) in got.items() if st == "V"}
            if not present:
                bad = ("lost", {"want": want.decode("latin-1")})
                break
            if any(st == "V" and v != want for st, v in got.values()):
                kind = "partial" if any(st == "V" and v == want for st, v in got.values()) or len(vals) > 1 else "wrong"
                bad = (kind, {"want": want.decode("latin-1"), "owners": {n: (st, (v or b"")[:12].decode("latin-1")) for n, (st, v) in got.items()}})
                break
            if len(present) < len(got):
                bad = ("partial", {"want": want.decode("latin-1"), "owners": {n: (st, (v or b"")[:12].decode("latin-1")) for n, (st, v) in got.items()}})
                break
            if k == "ttl":
                ttls = {n: conns[n].ttl(ns, key) for n in present}
                vs = [t for t in ttls.values() if isinstance(t, int)]
                expect = e["ttl"] - (time.time() - e["tw"])
                if not vs or any(t is None for t in ttls.values()):  # a replica's W is expected; no TTL at all is not
                    bad = ("ttl_unreadable", {"ttls": ttls})
                    break
                if max(vs) - min(vs) > 2:
                    bad = ("ttl_spread", {"ttls": ttls})
                    break
                if max(vs) > expect + 2:
                    bad = ("ttl_extended", {"ttls": ttls, "expect": round(expect)})
                    break
                # the node stored the TTL when it got the write, up to the whole call earlier than the ack; a handoff sends
                # the remaining TTL in whole seconds, so each join the copy went through can take up to a second more
                if min(vs) < expect - 4 - (r["t1"] - r["t0"]):
                    bad = ("ttl_shortened", {"ttls": ttls, "expect": round(expect)})
                    break
        elif k == "ctr":
            want = str(e["n"]).encode()
            present = {n: v for n, (st, v) in got.items() if st == "V"}
            if not present:
                bad = ("lost", {"want": e["n"]})
                break
            if any(v != want for v in present.values()) or len(present) < len(got):
                bad = ("counter", {"want": e["n"], "owners": {n: (st, (v or b"").decode("latin-1")) for n, (st, v) in got.items()}, "results": r.get("results")})
                break
    if bad:
        if r["cls"] == "clear":  # the sequence has no key of its own: name every one that broke
            bad[1]["ns"] = r["ns"]
            bad[1]["bad_keys"] = clear_bad_keys(r, conns)
        table[cell][bad[0]] += 1
        bad_by_class[cls].append(off)
        within = ACCEPTED.get((cls, bad[0]))
        if within and within(bad[1]):
            accepted_n[(cls, bad[0])] += 1
        else:
            violations.append((cls, bad[0], round(off, 1), base64.b64decode(r["key"]).decode("latin-1") if r["key"] else "", bad[1]))
        if len(examples[(cls, bad[0])]) < 2:
            examples[(cls, bad[0])].append({"off": round(off, 1), "key": base64.b64decode(r["key"]).decode("latin-1")[-30:] if r["key"] else "", **{"detail": bad[1]}})
    else:
        table[cell]["ok"] += 1

report = {"R": R, "nodes": [":".join(n) for n in nodes], "go": go, "marks": {k: v.get("t", None) for k, v in marks.items()}, "owner_counts": dict(owner_counts), "stats": marks.get("stats", {}).get("stats"),
          "cells": {f"{c}|{b}": dict(v) for (c, b), v in sorted(table.items())},
          "last_bad_offset": {c: round(max(v), 1) for c, v in bad_by_class.items()},
          "first_bad_offset": {c: round(min(v), 1) for c, v in bad_by_class.items()},
          "examples": {f"{c}|{k}": v for (c, k), v in examples.items()}}
json.dump(report, open(os.path.join(out_dir, "member_report.json"), "w"), indent=1)

classes = sorted({c for c, _ in table})
print(f"R={R} nodes={len(nodes)} owners/key={dict(owner_counts)} marks={ {k: round(v.get('t', 0) - go, 1) for k, v in marks.items() if 't' in v} }")
print(f"{'class':12}" + "".join(f"{l:>14}" for l in LABELS))
for c in classes:
    row = ""
    for l in LABELS:
        t = table.get((c, l))
        if not t:
            row += f"{'-':>14}"
            continue
        n = sum(v for k, v in t.items() if k != "err")
        b = n - t.get("ok", 0)
        row += f"{(str(b) + '/' + str(n)) + (' e' + str(t['err']) if t.get('err') else ''):>14}"
    print(f"{c:12}{row}")
print("bad/judged per bucket (e = sequences that raised, not judged)")
for (c, k), v in sorted(examples.items()):
    for ex in v:
        print(f"  e.g. {c} {k}:", json.dumps(ex)[:300])
print("first/last bad offset (s after go):", {c: (report["first_bad_offset"][c], report["last_bad_offset"][c]) for c in report["last_bad_offset"]})
print("client stats:", report["stats"])

judged = sum(v for t in table.values() for k, v in t.items() if k != "err")
errs = sum(t.get("err", 0) for t in table.values())
print()
for (c, k), n in sorted(accepted_n.items()):
    print(f"accepted behaviour: {n} x {c} {k}")
if not judged or errs > MAX_ERR_SHARE * (judged + errs):
    print(f"VERDICT FAIL: {judged} sequences judged, {errs} raised (more than {MAX_ERR_SHARE:.0%} of the run raised, or nothing was judged)")
    sys.exit(1)
if violations:
    print(f"VERDICT FAIL: {len(violations)} of {judged} sequences violate the invariants")
    for v in violations[:10]:
        print("  ", json.dumps(v)[:300])
    sys.exit(1)
print(f"VERDICT PASS: {judged} sequences judged, {errs} raised, {sum(accepted_n.values())} within accepted behaviour")
