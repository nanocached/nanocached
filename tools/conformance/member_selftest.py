"""Self-test of the membership checker on hand-made input, no cluster. Run: python3 member_selftest.py

member_workload.py's sequences run against a client stub, their records go through member_read.py, and
member_read.py reads the keys from a fake node that answers every get with one fixed reply.
"""
import ast
import asyncio
import base64
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
WORKLOAD_NAMES = {"OP_LIMIT", "PRELOAD_VALUE", "b64", "ack", "preloaded_key_missing", "run_seq"}


def load_run_seq():
    """`run_seq` and what it calls: member_workload.py connects to a cluster when imported."""
    with open(os.path.join(HERE, "member_workload.py")) as f:
        tree = ast.parse(f.read())

    def wanted(node):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            return node.name in WORKLOAD_NAMES
        return isinstance(node, ast.Assign) and node.targets[0].id in WORKLOAD_NAMES

    scope = {"asyncio": asyncio, "base64": base64, "time": time}
    exec(compile(ast.Module(body=[n for n in tree.body if wanted(n)], type_ignores=[]), "member_workload.py", "exec"), scope)
    return scope["run_seq"]


run_seq = load_run_seq()


class KeyGone:
    async def get_with_token(self, key):
        return None


class KeyHeld:
    def __init__(self):
        self.value, self.token = b"v0", 0

    async def get_with_token(self, key):
        return None if self.value is None else (self.value, self.token)

    async def replace(self, key, token, value):
        if self.value is None or token != self.token:
            return False
        self.value, self.token = value, self.token + 1
        return True

    async def delete_if_matches(self, key, token):
        if self.value is None or token != self.token:
            return False
        self.value = None
        return True


class FakeNode:
    """Answers every get with `reply` (b"N\\n", or a value frame), whatever the key."""

    def __init__(self, reply):
        self.reply = reply
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.address = "127.0.0.1:%d" % self.listener.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                conn, _ = self.listener.accept()
            except OSError:
                return
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn):
        with conn, conn.makefile("rb") as frames:
            while True:
                header = frames.readline()
                if not header:
                    return
                _, ns_len, key_len = header.split()
                frames.read(int(ns_len) + int(key_len))
                conn.sendall(self.reply)

    def close(self):
        self.listener.close()


def value_frame(value):
    return b"V %d\n" % len(value) + value


def record(cls, exp, **extra):
    key = base64.b64encode(f"m:selftest:{cls}".encode()).decode()
    at = time.time() - 90
    return {"cls": cls, "ns": "", "key": key, "t0": at, "t1": at, "status": "ok", "exp": exp, **extra}


def sequence(cls, handle):
    key = f"m:selftest:{cls}".encode()
    exp, extra = asyncio.run(run_seq(cls, False, key, handle, True))
    return record(cls, [{**e, "key": base64.b64encode(e["key"]).decode()} for e in exp], **extra)


def read_back(records, node_reply):
    """member_read.py's exit status and VERDICT line for `records`, read from one node (R=1)."""
    node = FakeNode(node_reply)
    try:
        with tempfile.TemporaryDirectory() as out_dir:
            with open(os.path.join(out_dir, "ops.jsonl"), "w") as f:
                f.write(json.dumps({"mark": "go", "t": time.time() - 100}) + "\n")
                for r in records:
                    f.write(json.dumps(r) + "\n")
            done = subprocess.run([sys.executable, os.path.join(HERE, "member_read.py"), out_dir, node.address, "1"],
                                  capture_output=True, text=True, timeout=60)
            with open(os.path.join(out_dir, "member_report.json")) as f:
                cells = json.load(f)["cells"]
    finally:
        node.close()
    verdict = next((line for line in done.stdout.splitlines() if line.startswith("VERDICT")), done.stderr)
    return done.returncode, verdict, cells


def judged_delete():
    return record("delete", [{"key": base64.b64encode(b"m:selftest:delete").decode(), "k": "absent"}])


class PreloadedKeyMissing(unittest.TestCase):
    def test_a_sequence_whose_preloaded_key_is_gone_from_the_cluster_fails_the_run_as_lost(self):
        for cls in ("cas", "casdel", "casseq"):
            with self.subTest(cls=cls):
                status, verdict, cells = read_back([judged_delete(), sequence(cls, KeyGone())], b"N\n")
                self.assertEqual((status, verdict), (1, "VERDICT FAIL: 1 of 2 sequences violate the invariants"))
                self.assertEqual(cells[f"{cls}|5-15"], {"lost": 1})

    def test_a_first_read_that_missed_a_key_the_cluster_still_holds_fails_the_run_as_cas_bad(self):
        for cls in ("cas", "casdel", "casseq"):
            with self.subTest(cls=cls):
                status, verdict, cells = read_back([sequence(cls, KeyGone())], value_frame(b"v0"))
                self.assertEqual((status, verdict), (1, "VERDICT FAIL: 1 of 1 sequences violate the invariants"))
                self.assertEqual(cells[f"{cls}|5-15"], {"cas_bad": 1})

    def test_a_record_without_an_expectation_fails_the_run_as_unjudged(self):
        gone = record("cas", [], note="preloaded key missing before cas")
        status, verdict, cells = read_back([judged_delete()] * 20 + [gone], b"N\n")
        self.assertEqual((status, verdict), (1, "VERDICT FAIL: 1 of 21 sequences violate the invariants"))
        self.assertEqual(cells["cas|5-15"], {"unjudged": 1})


class PreloadedKeyHeld(unittest.TestCase):
    def test_sequences_that_found_their_key_pass(self):
        status, verdict, _ = read_back([sequence("cas", KeyHeld())], value_frame(b"w0"))
        self.assertEqual((status, verdict), (0, "VERDICT PASS: 1 sequences judged, 0 raised, 0 within accepted behaviour"))
        status, verdict, _ = read_back([sequence("casseq", KeyHeld())], value_frame(b"v2"))
        self.assertEqual((status, verdict), (0, "VERDICT PASS: 1 sequences judged, 0 raised, 0 within accepted behaviour"))
        status, verdict, _ = read_back([sequence("casdel", KeyHeld()), judged_delete()], b"N\n")
        self.assertEqual((status, verdict), (0, "VERDICT PASS: 2 sequences judged, 0 raised, 0 within accepted behaviour"))


if __name__ == "__main__":
    unittest.main()
