#!/usr/bin/env python3
"""Indexed submit battery (spec 053): history is stat-ed, not
parsed; a rewritten record is never served from the index; a
corrupt index rebuilds loudly; an unreadable record refuses; the
submit lock makes the duplicate check and the save one act.
Throwaway queues only, no live config, queue, or network."""
import builtins, io, json, os, sys, tempfile, threading, time, types, unittest
from contextlib import redirect_stdout, redirect_stderr
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import gk

class Base(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp()
        gk.QUEUE_DIR = os.path.join(self.d, "queue"); os.makedirs(gk.QUEUE_DIR)
        gk.LEDGER = os.path.join(self.d, "ledger.jsonl")
        gk.HLOG = os.path.join(self.d, "gk.log")
    def job(self, jid, **kw):
        j = {"id": jid, "key": "k-" + jid, "program": "p",
             "state": "completed", "run_id": None, "pad": "x" * 2000}
        j.update(kw)
        with open(os.path.join(gk.QUEUE_DIR, jid + ".json"), "w") as f:
            json.dump(j, f, indent=2, sort_keys=True)
        return j
    def submit(self, key="new", **kw):
        a = dict(key=key, program="p", workflow="grab.yml", lane="quick",
                 cwd=None, expected_min=5.0, script=None,
                 grab_path="/x/file.bin", maintenance=False, priority=None,
                 notify_chat=None)
        a.update(kw)
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            rc = gk.cmd_submit(types.SimpleNamespace(**a))
        return rc, out.getvalue(), err.getvalue()
    def queued(self):
        return sorted(os.listdir(gk.QUEUE_DIR))

class Indexed(Base):
    def test_history_stated_not_parsed_and_duplicates_bind(self):
        for i in range(60):
            self.job("old%03d" % i)
        self.job("live", state="submitted")
        rc, out, _ = self.submit("first")          # warms the index
        self.assertEqual(rc, 0, out)
        opened = []
        real = builtins.open
        def tracking(path, *a, **kw):
            if isinstance(path, str) and path.startswith(gk.QUEUE_DIR) \
                    and path.endswith(".json"):
                opened.append(os.path.basename(path))
            return real(path, *a, **kw)
        gk.open = tracking
        try:
            rc, out, _ = self.submit("second")
        finally:
            del gk.open
        self.assertEqual(rc, 0, out)
        self.assertFalse([n for n in opened if n.startswith("old")],
                         "inactive history was parsed: %s" % opened)
        rc, out, _ = self.submit("k-live")         # active duplicate
        self.assertEqual((rc, "duplicate" in out), (3, True))
        rc, out, _ = self.submit("k-old001")       # inactive key is free
        self.assertEqual(rc, 0, out)

    def test_same_size_mtime_preserved_rewrite_is_reparsed(self):
        j = self.job("ghost", state="cancelled")   # 9 chars, like submitted
        self.assertEqual(self.submit("warm")[0], 0)
        path = os.path.join(gk.QUEUE_DIR, "ghost.json")
        st = os.stat(path)
        j["state"] = "submitted"
        with open(path, "w") as f:
            json.dump(j, f, indent=2, sort_keys=True)
        os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns))
        self.assertEqual(os.stat(path).st_size, st.st_size)
        rc, out, _ = self.submit("k-ghost")
        self.assertEqual((rc, "duplicate" in out), (3, True),
                         "index served a rewritten record")

    def test_corrupt_or_foreign_index_rebuilds_loudly(self):
        self.job("live", state="submitted"); self.job("old")
        self.assertEqual(self.submit("warm")[0], 0)
        for payload in ("{nope", json.dumps(
                {"schema": gk.QUEUE_INDEX_SCHEMA, "queue": "/elsewhere",
                 "inactive": {}})):
            with open(gk._queue_index_path(), "w") as f:
                f.write(payload)
            rc, out, err = self.submit("k-live")
            self.assertEqual(rc, 3)                # duplicate still seen
            self.assertIn("rebuilding", err)

    def test_unreadable_record_refuses_and_queues_nothing(self):
        self.job("old")
        with open(os.path.join(gk.QUEUE_DIR, "husk.json"), "w") as f:
            f.write("{partial")
        before = self.queued()
        rc, out, _ = self.submit("new")
        self.assertEqual(rc, 5); self.assertIn("husk.json", out)
        self.assertEqual(self.queued(), before)

    def test_submit_lock_locked_reread(self):
        # A holder writes the active duplicate while this submit
        # waits on the lock; the check must run after the lock.
        self.job("old")
        def holder():
            with gk._submit_lock():
                time.sleep(0.3)
                self.job("racer", key="raced", state="submitted")
        t = threading.Thread(target=holder); t.start()
        time.sleep(0.05)
        rc, out, _ = self.submit("raced")
        t.join()
        self.assertEqual((rc, "duplicate" in out), (3, True))

    def test_adopt_indexed_and_readback_verifies_own_record(self):
        for i in range(20):
            self.job("old%02d" % i)
        self.job("live", state="watching", run_id=77)
        a = types.SimpleNamespace(key="ad", program="p", workflow="grab.yml",
                                  lane="quick", expected_min=5.0, run_id=77,
                                  notify_chat=None)
        with redirect_stdout(io.StringIO()):
            self.assertEqual(gk.cmd_adopt(a), 3)   # active run id
        real_save = gk.save_job
        def tamper(job):
            real_save(job)
            job = dict(job, state="cancelled"); real_save(job)
        gk.save_job = tamper
        try:
            rc, out, _ = self.submit("tampered")
        finally:
            gk.save_job = real_save
        self.assertEqual(rc, 4); self.assertIn("did not verify", out)

if __name__ == "__main__":
    unittest.main(verbosity=2)
