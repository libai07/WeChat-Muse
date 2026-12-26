"""Offline unit tests for wechat-muse. No network, no real token.

Run:  ../.venv/bin/python -m unittest discover -s tests -v
  or: python3 -m unittest discover -s tests -v   (crypto tests need cryptography)
"""
import base64
import contextlib
import io
import json
import os
import sys
import tempfile
import time
import unittest
from http.client import RemoteDisconnected
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import bridge as wb


OWNER = "owner@im.wechat"
STRANGER = "stranger@im.wechat"


def text_msg(mid, uid=OWNER, text="hi", ctx="ctx-1"):
    return {"message_id": mid, "message_type": 1, "from_user_id": uid,
            "context_token": ctx,
            "item_list": [{"type": 1, "text_item": {"text": text}}]}


class FakeTransport:
    """Scripted transport: queue of responses / exceptions, records calls."""

    def __init__(self, script):
        self.script = list(script)
        self.calls = []

    def __call__(self, method, path, body=None, token=None, timeout=40):
        self.calls.append({"method": method, "path": path, "body": body})
        if not self.script:
            raise AssertionError(f"unexpected API call: {method} {path}")
        item = self.script.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


class BridgeTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.cfg = wb.Config(data_dir=root / "data", state_dir=root / "state")
        wb.atomic_write_json(self.cfg.session_file,
                             {"bot_token": "test-token", "cursor": "cur0"})
        wb.atomic_write_json(self.cfg.owner_file,
                             {"owner_id": OWNER, "owner_ids": [OWNER]})

    def tearDown(self):
        self.tmp.cleanup()

    def make(self, script, **kw):
        transport = FakeTransport(script)
        # Default: no real typing subprocess.
        self.typing_spawns = []
        kw.setdefault("typing_spawner", self.typing_spawns.append)
        self.typing_stops = []
        kw.setdefault("typing_stop_spawner", self.typing_stops.append)
        self.media_kicks = []
        kw.setdefault("media_spawner", lambda: self.media_kicks.append(True))
        kw.setdefault("sleep", lambda s: None)
        kw.setdefault("retry_delays", (0, 0, 0))
        b = wb.Bridge(self.cfg, transport=transport, **kw)
        return b, transport


class TestParseAndDedup(BridgeTestCase):
    def test_parse_text_and_advance_cursor(self):
        b, _ = self.make([])
        msgs, commit = b.parse_updates(
            {"msgs": [text_msg(1, text="hello")], "get_updates_buf": "cur1"},
            "cur0")
        self.assertEqual(len(msgs), 1)
        self.assertEqual(msgs[0]["text"], "hello")
        self.assertEqual(msgs[0]["kind"], "text")
        self.assertEqual(commit, {"cursor": "cur1", "ids": ["1"]})

    def test_seen_ids_are_deduped(self):
        b, _ = self.make([])
        wb.atomic_write_json(self.cfg.seen_file, ["1"])
        msgs, commit = b.parse_updates(
            {"msgs": [text_msg(1), text_msg(2)], "get_updates_buf": "c"}, "cur0")
        self.assertEqual([m["message_id"] for m in msgs], ["2"])
        self.assertEqual(commit["ids"], ["2"])

    def test_stranger_filtered_and_recorded(self):
        b, _ = self.make([])
        msgs, _ = b.parse_updates(
            {"msgs": [text_msg(1, uid=STRANGER), text_msg(2)],
             "get_updates_buf": "c"}, "cur0")
        self.assertEqual([m["message_id"] for m in msgs], ["2"])
        unknown = wb.read_json(self.cfg.unknown_file, {})
        self.assertEqual(unknown[STRANGER]["count"], 1)

    def test_non_inbound_ignored(self):
        b, _ = self.make([])
        outbound = text_msg(1)
        outbound["message_type"] = 2
        msgs, _ = b.parse_updates({"msgs": [outbound], "get_updates_buf": "c"},
                                  "cur0")
        self.assertEqual(msgs, [])

    def test_unknown_item_type(self):
        b, _ = self.make([])
        m = text_msg(1)
        m["item_list"] = [{"type": 99}]
        msgs, _ = b.parse_updates({"msgs": [m], "get_updates_buf": "c"}, "cur0")
        self.assertEqual(msgs[0]["kind"], "unknown_99")

    def test_contacts_context_saved(self):
        b, _ = self.make([])
        b.parse_updates({"msgs": [text_msg(1, ctx="ctx-9")],
                         "get_updates_buf": "c"}, "cur0")
        self.assertEqual(b.contacts()[OWNER]["context_token"], "ctx-9")


class TestPollRetry(BridgeTestCase):
    def test_transient_error_retried_in_same_poll(self):
        ok = {"code": 0, "msgs": [text_msg(1)], "get_updates_buf": "cur1"}
        b, t = self.make([RemoteDisconnected("closed"), ok])
        msgs, commit = b.poll_once()
        self.assertEqual(len(msgs), 1)
        self.assertEqual(len(t.calls), 2)          # retried, not next cycle
        log = self.cfg.log_file.read_text()
        self.assertIn("api_retry", log)
        self.assertIn("RemoteDisconnected", log)
        self.assertNotIn("hi", log)                # no message bodies in log

    def test_retry_exhaustion_reports_poll_error(self):
        b, t = self.make([RemoteDisconnected("x")] * 4)
        result = b.poll_once()
        self.assertEqual(result, "POLL_ERROR:RemoteDisconnected")
        self.assertEqual(len(t.calls), 4)          # 1 try + 3 retries
        health = wb.read_json(self.cfg.health_file, {})
        self.assertFalse(health["last_poll_ok"])
        self.assertEqual(health["consecutive_errors"], 1)

    def test_no_token(self):
        wb.atomic_write_json(self.cfg.session_file, {})
        b, _ = self.make([])
        self.assertEqual(b.poll_once(), "NO_TOKEN")


class TestTokenStale(BridgeTestCase):
    def test_first_minus14_is_stale_then_expired_after_window(self):
        b, _ = self.make([])
        self.assertEqual(b.token_status(), "TOKEN_STALE")
        # Simulate first sighting more than the grace window ago.
        wb.atomic_write_json(self.cfg.stale_file,
                             {"first_seen": int(time.time())
                              - wb.TOKEN_STALE_WINDOW - 1})
        self.assertEqual(b.token_status(), "TOKEN_EXPIRED")
        # first_seen is kept: a further -14 must not restart the grace
        # window and flip back to TOKEN_STALE.
        self.assertEqual(b.token_status(), "TOKEN_EXPIRED")

    def test_poll_minus14_returns_stale(self):
        b, _ = self.make([{"code": -14}])
        self.assertEqual(b.poll_once(), "TOKEN_STALE")


class TestSendIdempotency(BridgeTestCase):
    def test_same_key_sends_once(self):
        b, t = self.make([{"code": 0, "message_id": 42}])
        rc1 = b.cmd_send_text(OWNER, "ctx", "hello", key="msg-1")
        rc2 = b.cmd_send_text(OWNER, "ctx", "hello", key="msg-1")
        self.assertEqual((rc1, rc2), (0, 0))
        self.assertEqual(len(t.calls), 1)          # second was ledger hit

    def test_failed_send_reuses_client_id_on_retry(self):
        b, t = self.make([{"code": 1}, {"code": 0, "message_id": 7}])
        self.assertEqual(b.cmd_send_text(OWNER, "ctx", "hi", key="k"), 1)
        self.assertEqual(b.cmd_send_text(OWNER, "ctx", "hi", key="k"), 0)
        ids = [c["body"]["msg"]["client_id"] for c in t.calls]
        self.assertEqual(ids[0], ids[1])

    def test_proactive_needs_context_token(self):
        b, _ = self.make([])
        self.assertEqual(b.cmd_send_text(OWNER, None, "hi", proactive=True), 1)

    def test_empty_text_rejected(self):
        b, _ = self.make([])
        self.assertEqual(b.cmd_send_text(OWNER, "ctx", "  "), 1)


class TestQueueClaimMerge(BridgeTestCase):
    def updates(self, *msgs):
        return {"code": 0, "msgs": list(msgs), "get_updates_buf": "curX"}

    def test_single_wake_then_silent_while_processing(self):
        b, _ = self.make([self.updates(text_msg(1)),
                          self.updates(), self.updates()])
        # typing start would call getconfig; stub it out
        b.cmd_typing = lambda uid, action, quiet=False: 0
        d1 = b.hook_cycle()
        self.assertEqual(d1["action"], "wake")
        self.assertEqual(d1["count"], 1)
        self.assertTrue(self.cfg.processing_file.exists())
        # Next cycles must NOT wake again for the same batch (old double-wake).
        self.assertEqual(b.hook_cycle()["action"], "silent")
        self.assertEqual(b.hook_cycle()["action"], "silent")

    def test_burst_while_busy_queued_and_merged(self):
        b, _ = self.make([self.updates(text_msg(1, text="one")),
                          self.updates(text_msg(2, text="two")),
                          self.updates(text_msg(3, text="three"))])
        b.cmd_typing = lambda uid, action, quiet=False: 0
        self.assertEqual(b.hook_cycle()["action"], "wake")     # claims msg 1
        self.assertEqual(b.hook_cycle()["action"], "silent")   # msg 2 queued
        with wb.file_lock(self.cfg.state_lock_file):
            merged, added = b._merge_queue_locked()           # worker merges
        self.assertEqual([m["text"] for m in merged], ["one", "two"])
        self.assertEqual(b.finish(), 0)
        # Msg 3 arrives after finish: claimed and woken exactly once.
        d = b.hook_cycle()
        self.assertEqual((d["action"], d["count"]), ("wake", 1))
        batch = wb.read_json(self.cfg.processing_file, {})
        self.assertEqual([m["text"] for m in batch["msgs"]], ["three"])

    def test_queue_survives_worker_finish_without_merge(self):
        b, _ = self.make([self.updates(text_msg(1)),
                          self.updates(text_msg(2)),
                          self.updates()])
        b.cmd_typing = lambda uid, action, quiet=False: 0
        b.hook_cycle()                       # wake, processing = [1]
        b.hook_cycle()                       # [2] queued while busy
        self.assertEqual(b.finish(), 1)      # worker replies to [1] only
        d = b.hook_cycle()                   # leftover queue claimed, no poll
        self.assertEqual((d["action"], d["count"]), ("wake", 1))

    def test_stale_processing_requeued(self):
        b, _ = self.make([self.updates()])
        b.cmd_typing = lambda uid, action, quiet=False: 0
        wb.atomic_write_json(self.cfg.processing_file,
                             {"msgs": [{"message_id": "9", "text": "old",
                                        "from_user_id": OWNER}]})
        old = time.time() - wb.PROCESSING_STALE_SECS - 10
        os.utime(self.cfg.processing_file, (old, old))
        d = b.hook_cycle()
        self.assertEqual((d["action"], d["count"]), ("wake", 1))

    def test_token_expired_wake_throttled_hourly(self):
        b, _ = self.make([{"code": -14}, {"code": -14}])
        # Push past the stale grace window so -14 means expired.
        wb.atomic_write_json(self.cfg.stale_file,
                             {"first_seen": int(time.time())
                              - wb.TOKEN_STALE_WINDOW - 1})
        d1 = b.hook_cycle()
        self.assertEqual((d1["action"], d1["reason"]),
                         ("wake", "token_expired"))
        wb.atomic_write_json(self.cfg.stale_file,
                             {"first_seen": int(time.time())
                              - wb.TOKEN_STALE_WINDOW - 1})
        d2 = b.hook_cycle()
        self.assertEqual(d2["action"], "silent")   # throttled


class TestCoreImprovements(BridgeTestCase):
    """Regression tests for the two measured defects of the old setup:
    2-4 wakes per message, and ~9.5% of poll cycles dying on a transient
    disconnect until the next cycle."""

    def test_same_batch_wakes_exactly_once_over_many_cycles(self):
        # One message, then many empty cycles while the worker is busy:
        # old code woke again every ~5s (pending_wechat_messages).
        script = [{"code": 0, "msgs": [text_msg(1)], "get_updates_buf": "c"}]
        script += [{"code": 0, "msgs": [], "get_updates_buf": "c"}] * 6
        b, _ = self.make(script)
        b.cmd_typing = lambda uid, action, quiet=False: 0
        decisions = [b.hook_cycle() for _ in range(7)]
        wakes = [d for d in decisions if d["action"] == "wake"]
        self.assertEqual(len(wakes), 1)
        self.assertEqual(decisions[0]["action"], "wake")

    def test_typing_start_is_async_so_decision_json_stays_clean(self):
        # Regression (live): _typing_start printed TYPING_OK
        # to stdout ahead of the hook-cycle decision JSON, watch.sh failed
        # to parse it, and a claimed message never woke a worker. Typing
        # now fires via a detached subprocess spawner: cmd_typing is never
        # called synchronously and stdout stays empty.
        script = [{"code": 0, "msgs": [text_msg(1, text="帮我查个东西")],
                   "get_updates_buf": "c"}]
        b, _ = self.make(script)
        sync_calls = []
        b.cmd_typing = lambda uid, action, quiet=False: \
            sync_calls.append((uid, action)) or 0
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            decision = b.hook_cycle()
        self.assertEqual(decision["action"], "wake")
        self.assertEqual(sync_calls, [])            # not synchronous
        self.assertEqual(self.typing_spawns, [OWNER])  # spawned async
        self.assertEqual(out.getvalue(), "")        # stdout unpolluted

    def test_double_disconnect_recovers_within_same_poll(self):
        ok = {"code": 0, "msgs": [text_msg(1)], "get_updates_buf": "cur1"}
        b, t = self.make([RemoteDisconnected("closed"),
                          RemoteDisconnected("closed again"), ok])
        msgs, _ = b.poll_once()
        self.assertEqual(len(msgs), 1)
        self.assertEqual(len(t.calls), 3)   # all inside one poll_once call
        health = wb.read_json(self.cfg.health_file, {})
        self.assertTrue(health["last_poll_ok"])
        self.assertEqual(health["consecutive_errors"], 0)


class TestWakePayloadAndReply(BridgeTestCase):
    """Wake payload carries sanitized msgs; reply does merge-check +
    send + typing stop + finish in one call."""

    def updates(self, *msgs):
        return {"code": 0, "msgs": list(msgs), "get_updates_buf": "curX"}

    def claim_one(self, b, text="hi", ctx="ctx-secret"):
        wb.atomic_write_json(self.cfg.processing_file, {"msgs": [
            {"from_user_id": OWNER, "context_token": ctx, "kind": "text",
             "text": text, "message_id": "1"}]})
        self.typing_calls = []
        b.cmd_typing = lambda uid, action, quiet=False: \
            self.typing_calls.append((uid, action)) or 0

    def test_wake_payload_carries_msgs_without_context_token(self):
        b, _ = self.make([self.updates(text_msg(1, text="hello",
                                                ctx="ctx-secret"))])
        b.cmd_typing = lambda uid, action, quiet=False: 0
        d = b.hook_cycle()
        self.assertEqual(d["action"], "wake")
        self.assertEqual(d["msgs"][0]["text"], "hello")
        self.assertFalse(d["truncated"])
        self.assertNotIn("context_token", json.dumps(d))
        self.assertNotIn("ctx-secret", json.dumps(d))

    def test_wake_payload_truncates_long_text(self):
        b, _ = self.make([self.updates(text_msg(1, text="x" * 20000,
                                                ctx="ctx-secret"))])
        b.cmd_typing = lambda uid, action, quiet=False: 0
        d = b.hook_cycle()
        self.assertTrue(d["truncated"])
        self.assertLessEqual(
            len(json.dumps(d["msgs"], ensure_ascii=False)),
            wb.WAKE_PAYLOAD_MAX_CHARS)
        self.assertNotIn("ctx-secret", json.dumps(d))
        # Full text still available via the claimed batch fallback.
        batch = wb.read_json(self.cfg.processing_file, {})
        self.assertEqual(len(batch["msgs"][0]["text"]), 20000)

    def test_public_msgs_drops_unknown_fields(self):
        public, truncated = wb.public_msgs([
            {"from_user_id": OWNER, "context_token": "s3cret",
             "kind": "image", "message_id": "5", "media_status": "ready",
             "media_path": "/tmp/x.jpg", "file_name": "x.jpg",
             "bot_token": "nope"}])
        self.assertFalse(truncated)
        self.assertEqual(public[0]["media_path"], "/tmp/x.jpg")
        self.assertNotIn("context_token", public[0])
        self.assertNotIn("bot_token", public[0])

    def test_reply_empty_queue_sends_typing_stop_and_finishes(self):
        import contextlib, io
        b, t = self.make([{"code": 0, "message_id": 42}])
        self.claim_one(b)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = b.reply(text="answer")
        self.assertEqual(rc, 0)
        result = json.loads(out.getvalue())
        self.assertEqual(result["status"], "sent")
        self.assertEqual(len(t.calls), 1)
        sent = t.calls[0]["body"]["msg"]
        self.assertEqual(sent["to_user_id"], OWNER)
        self.assertEqual(sent["context_token"], "ctx-secret")
        self.assertEqual(sent["item_list"][0]["text_item"]["text"], "answer")
        self.assertEqual(self.typing_stops, [OWNER])
        self.assertFalse(self.cfg.processing_file.exists())

    def test_reply_new_messages_defers_then_second_reply_sends_once(self):
        import contextlib, io
        b, t = self.make([{"code": 0, "message_id": 42}])
        self.claim_one(b)
        b._enqueue([{"from_user_id": OWNER, "context_token": "ctx-2",
                     "kind": "text", "text": "and another",
                     "message_id": "2"}])
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = b.reply(text="first draft")
        self.assertEqual(rc, 0)
        result = json.loads(out.getvalue())
        self.assertEqual(result["status"], "new_messages")
        self.assertEqual(result["msgs"][0]["text"], "and another")
        self.assertNotIn("ctx-2", out.getvalue())   # no credential leaks
        self.assertEqual(len(t.calls), 0)           # nothing sent yet
        batch = wb.read_json(self.cfg.processing_file, {})
        self.assertEqual(len(batch["msgs"]), 2)     # merged into batch
        # Revised reply: sends once, to the freshest context_token.
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = b.reply(text="merged answer")
        self.assertEqual(rc, 0)
        self.assertEqual(json.loads(out.getvalue())["status"], "sent")
        self.assertEqual(len(t.calls), 1)
        self.assertEqual(t.calls[0]["body"]["msg"]["context_token"], "ctx-2")
        # Idempotent: same batch retried (e.g. after a crash) does not resend.
        self.claim_one(b)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = b.reply(text="merged answer")
        self.assertEqual(rc, 0)
        self.assertEqual(json.loads(out.getvalue())["status"], "sent")
        self.assertEqual(len(t.calls), 1)

    def test_reply_send_failure_keeps_batch_for_requeue(self):
        import contextlib, io
        b, t = self.make([{"code": 1}])
        self.claim_one(b)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = b.reply(text="answer")
        self.assertEqual(rc, 1)
        self.assertEqual(json.loads(out.getvalue())["status"], "send_failed")
        self.assertTrue(self.cfg.processing_file.exists())  # not lost
        self.assertEqual(self.typing_stops, [OWNER])

    def test_reply_force_sends_and_leaves_queue_for_next_wake(self):
        import contextlib, io
        b, t = self.make([{"code": 0, "message_id": 42}])
        self.claim_one(b)
        b._enqueue([{"from_user_id": OWNER, "context_token": "ctx-2",
                     "kind": "text", "text": "later", "message_id": "2"}])
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = b.reply(text="answer", force=True)
        self.assertEqual(rc, 0)
        self.assertEqual(json.loads(out.getvalue())["queued_batches"], 1)
        self.assertFalse(self.cfg.processing_file.exists())
        self.assertEqual(len(list(self.cfg.queue_dir.glob("*.json"))), 1)

    def test_reply_media_image(self):
        import contextlib, io
        b, t = self.make([{"code": 0, "message_id": 43}])
        self.claim_one(b)
        img = Path(self.tmp.name) / "pic.jpg"
        img.write_bytes(b"\xff\xd8fake-jpeg")
        b.upload_media = lambda uid, data, kind_id, token: {
            "media": {"encrypt_query_param": "p", "aes_key": "k",
                      "encrypt_type": 1},
            "md5": "m", "rawsize": len(data), "cipher_size": len(data) + 16}
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = b.reply(media_path=str(img), kind_id=2)
        self.assertEqual(rc, 0)
        self.assertEqual(json.loads(out.getvalue())["status"], "sent")
        item = t.calls[0]["body"]["msg"]["item_list"][0]
        self.assertEqual(item["type"], 2)
        self.assertIn("image_item", item)
        self.assertFalse(self.cfg.processing_file.exists())

    def test_reply_invalid_text_and_no_processing(self):
        import contextlib, io
        b, t = self.make([])
        self.claim_one(b)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(b.reply(text="  "), 2)
        self.assertEqual(json.loads(out.getvalue())["status"], "invalid")
        self.assertTrue(self.cfg.processing_file.exists())  # untouched
        self.cfg.processing_file.unlink()
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(b.reply(text="answer"), 2)
        self.assertEqual(json.loads(out.getvalue())["status"],
                         "no_processing")
        self.assertEqual(len(t.calls), 0)


class TestTyping(BridgeTestCase):
    """Instant typing on wake: detached, silent, failure-proof."""

    def updates(self, *msgs):
        return {"code": 0, "msgs": list(msgs), "get_updates_buf": "curX"}

    def test_typing_subprocess_is_detached_and_silent(self):
        # Default spawner: Popen with all stdio DEVNULL (watch.sh captures
        # hook-cycle stdout via $(...); inheriting it would block/pollute),
        # new session so it cannot hold the hook flock.
        b, _ = self.make([], typing_spawner=None)
        calls = []
        orig = wb.subprocess.Popen
        wb.subprocess.Popen = lambda argv, **kw: calls.append((argv, kw))
        try:
            b._typing_start_async({"from_user_id": OWNER,
                                   "context_token": "ctx-secret"})
        finally:
            wb.subprocess.Popen = orig
        self.assertEqual(len(calls), 1)
        argv, kw = calls[0]
        self.assertEqual(argv[1:], [str(wb.Path(wb.__file__).resolve()),
                                    "typing", OWNER, "start", "--quiet"])
        self.assertNotIn("ctx-secret", " ".join(argv))  # no credential argv
        self.assertIs(kw["stdin"], wb.subprocess.DEVNULL)
        self.assertIs(kw["stdout"], wb.subprocess.DEVNULL)
        self.assertIs(kw["stderr"], wb.subprocess.DEVNULL)
        self.assertTrue(kw["start_new_session"])
        self.assertEqual(kw["env"]["WECHAT_MUSE_DATA_DIR"],
                         str(self.cfg.data_dir))
        # Batch context_token handed over via contacts, not argv/log.
        self.assertEqual(b.contacts()[OWNER]["context_token"], "ctx-secret")

    def test_typing_spawner_failure_is_silent(self):
        def boom(uid):
            raise RuntimeError("nope")
        b, _ = self.make([self.updates(text_msg(17, text="查一下航班"))],
                         typing_spawner=boom)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            d = b.hook_cycle()
        self.assertEqual(d["action"], "wake")           # wake unaffected
        self.assertEqual(out.getvalue(), "")


class TestRetryBackoff(BridgeTestCase):
    """Short backoff: first retry after ~0.25s, total ~2s over 3 retries,
    same attempt counts and same ledger client_id on send retries."""

    def test_default_delays_are_short(self):
        self.assertEqual(wb.POLL_RETRY_DELAYS, (0.25, 0.6, 1.2))
        self.assertLessEqual(wb.POLL_RETRY_DELAYS[0], 0.3)
        self.assertLess(sum(wb.POLL_RETRY_DELAYS), 2.5)

    def test_api_retry_sleeps_use_short_backoff(self):
        sleeps = []
        b, t = self.make([RemoteDisconnected("x")] * 3
                         + [{"code": 0, "msgs": [], "get_updates_buf": "c"}],
                         sleep=sleeps.append,
                         retry_delays=wb.POLL_RETRY_DELAYS)
        msgs, _commit = b.poll_once()
        self.assertEqual(msgs, [])
        self.assertEqual(len(t.calls), 4)          # 1 try + 3 retries
        self.assertEqual(sleeps, [0.25, 0.6, 1.2])

    def test_send_retry_reuses_client_id_after_short_delay(self):
        sleeps = []
        b, t = self.make([RemoteDisconnected("closed"),
                          {"code": 0, "message_id": 7}],
                         sleep=sleeps.append,
                         retry_delays=wb.POLL_RETRY_DELAYS)
        self.assertEqual(b.cmd_send_text(OWNER, "ctx", "hi", key="k1"), 0)
        self.assertEqual(sleeps, [0.25])           # not the old 1s
        self.assertEqual(len(t.calls), 2)          # exactly one retry
        ids = [c["body"]["msg"]["client_id"] for c in t.calls]
        self.assertEqual(ids[0], ids[1])           # server can dedupe
        ledger = wb.read_json(self.cfg.ledger_file, {})
        self.assertEqual(ledger["k1"]["status"], "sent")


class TestMediaCrypto(unittest.TestCase):
    def test_aes_roundtrip(self):
        key = bytes(range(16))
        for payload in (b"", b"a", b"hello wechat" * 100, os.urandom(4096)):
            ct = wb.aes_ecb_encrypt(payload, key)
            self.assertEqual(len(ct) % 16, 0)
            self.assertEqual(wb.aes_ecb_decrypt(ct, key), payload)

    def test_parse_aes_key_forms(self):
        key = bytes(range(16))
        self.assertEqual(
            wb.parse_aes_key(base64.b64encode(key).decode()), key)
        self.assertEqual(
            wb.parse_aes_key(base64.b64encode(key.hex().encode()).decode()), key)
        with self.assertRaises(Exception):
            wb.parse_aes_key(base64.b64encode(b"short").decode())

    def test_valid_https_url(self):
        self.assertTrue(wb.valid_https_url(
            "https://novac2c.cdn.weixin.qq.com/x", ("weixin.qq.com",)))
        self.assertFalse(wb.valid_https_url("http://x.weixin.qq.com/"))
        self.assertFalse(wb.valid_https_url("https://evil.example.com/",
                                            ("weixin.qq.com",)))
        self.assertFalse(wb.valid_https_url("https://user:pw@x.weixin.qq.com/"))


class TestHealth(BridgeTestCase):
    def test_health_offline_ok_and_bad(self):
        b, _ = self.make([])
        self.assertEqual(b.cmd_health(offline=True), 0)
        wb.atomic_write_json(self.cfg.session_file, {})
        self.assertEqual(b.cmd_health(offline=True), 2)


if __name__ == "__main__":
    unittest.main()


class TestDaemonCoordination(BridgeTestCase):
    def test_hook_cycle_consumes_daemon_wake_without_polling(self):
        b, transport = self.make([])          # any API call would raise
        wb.atomic_write_json(self.cfg.wake_file,
                             {"action": "wake", "reason": "new_wechat_messages",
                              "count": 1, "msgs": [], "truncated": False})
        decision = b.hook_cycle()
        self.assertEqual(decision["action"], "wake")
        self.assertFalse(self.cfg.wake_file.exists())
        self.assertEqual(transport.calls, [])

    def test_hook_cycle_does_not_poll_while_daemon_fresh(self):
        b, transport = self.make([])
        wb.atomic_write_json(self.cfg.daemon_heartbeat_file, {"pid": 1})
        decision = b.hook_cycle()
        self.assertEqual(decision, {"action": "silent",
                                    "reason": "daemon active"})
        self.assertEqual(transport.calls, [])

    def test_poller_lock_is_exclusive(self):
        b, _ = self.make([])
        with b._poller_lock() as first:
            self.assertTrue(first)
            with b._poller_lock() as second:
                self.assertFalse(second)

    def test_hook_wait_returns_daemon_wake(self):
        b, _ = self.make([])
        wb.atomic_write_json(self.cfg.daemon_heartbeat_file, {"pid": 1})
        wb.atomic_write_json(self.cfg.wake_file,
                             {"action": "wake", "reason": "new_wechat_messages",
                              "count": 1, "msgs": [], "truncated": False})
        self.assertEqual(wb.hook_wait(b, seconds=2)["action"], "wake")

    def test_hook_wait_kill_switch_uses_direct_cycle(self):
        b, transport = self.make(
            [{"msgs": [], "get_updates_buf": "cur1"}])
        self.cfg.no_daemon_file.write_text("")
        decision = wb.hook_wait(b, seconds=2)
        self.assertEqual(decision["reason"], "no new messages")
        self.assertEqual(transport.calls[0]["path"], "ilink/bot/getupdates")


class TestDaemonTransport(BridgeTestCase):
    def _serve_once(self, handler):
        import socket as _socket
        import threading as _threading
        srv = _socket.socket(_socket.AF_UNIX, _socket.SOCK_STREAM)
        srv.bind(str(self.cfg.daemon_socket))
        srv.listen(1)
        seen = {}

        def run():
            conn, _ = srv.accept()
            buf = b""
            while b"\n" not in buf:
                buf += conn.recv(65536)
            seen.update(json.loads(buf.decode()))
            conn.sendall((json.dumps(handler(seen)) + "\n").encode())
            conn.close()
            srv.close()
        _threading.Thread(target=run, daemon=True).start()
        return seen

    def test_routes_via_socket_without_token(self):
        seen = self._serve_once(lambda req: {"ok": True,
                                             "result": {"code": 0}})
        t = wb.DaemonTransport(self.cfg)
        result = t("POST", "ilink/bot/sendmessage", body={"msg": {}},
                   token="secret-token", timeout=5)
        self.assertEqual(result, {"code": 0})
        self.assertTrue(seen["auth"])
        self.assertNotIn("secret-token", json.dumps(seen))

    def test_daemon_error_raises_transient(self):
        self._serve_once(lambda req: {"ok": False,
                                      "error_type": "RemoteDisconnected"})
        t = wb.DaemonTransport(self.cfg)
        with self.assertRaises(wb.RemoteDisconnected):
            t("POST", "ilink/bot/sendmessage", body={}, token="x", timeout=5)

    def test_falls_back_to_direct_when_daemon_absent(self):
        t = wb.DaemonTransport(self.cfg)      # no socket file exists
        orig = wb.http_transport
        wb.http_transport = lambda *a, **kw: {"direct": True}
        try:
            self.assertEqual(
                t("POST", "ilink/bot/sendmessage", body={}, token="x"),
                {"direct": True})
            # getupdates is never routed to the daemon
            self.assertEqual(
                t("POST", "ilink/bot/getupdates", body={}, token="x"),
                {"direct": True})
        finally:
            wb.http_transport = orig


class TestKeepAliveTransport(unittest.TestCase):
    def test_reuses_connection_and_reconnects_after_error(self):
        t = wb.KeepAliveTransport(host="example.invalid")
        made = []

        class FakeResp:
            will_close = False
            def read(self, amt=None):
                return b'{"code": 0}'

        class FakeConn:
            def __init__(self, fail=False):
                self.fail = fail
                self.sock = type("S", (), {"settimeout": lambda s, x: None})()
            def request(self, *a, **kw):
                if self.fail:
                    raise wb.RemoteDisconnected("closed")
            def getresponse(self):
                return FakeResp()
            def close(self):
                pass

        def fake_connect(timeout):
            conn = FakeConn()
            made.append(conn)
            t.connects += 1
            return conn
        t._connect = fake_connect
        self.assertEqual(t("POST", "ilink/bot/sendmessage", body={}),
                         {"code": 0})
        self.assertEqual(len(made), 1)
        with self.assertRaises(wb.RemoteDisconnected):
            # server closed idle conn: first call on it fails...
            t._conn = FakeConn(fail=True)
            t("POST", "ilink/bot/sendmessage", body={})
        # ...and the retry reconnects
        self.assertEqual(t("POST", "ilink/bot/sendmessage", body={}),
                         {"code": 0})
        self.assertEqual(len(made), 2)


class _FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def _fake_conn_factory(transport, made, fail_first=False):
    class FakeResp:
        will_close = False

        def read(self, amt=None):
            return b'{"code": 0}'

    class FakeConn:
        def __init__(self, fail=False):
            self.fail = fail
            self.closed = False
            self.sock = type("S", (), {"settimeout": lambda s, x: None})()

        def request(self, *a, **kw):
            if self.fail:
                raise wb.RemoteDisconnected("closed")

        def getresponse(self):
            return FakeResp()

        def close(self):
            self.closed = True

    def fake_connect(timeout):
        conn = FakeConn(fail=fail_first and not made)
        made.append(conn)
        transport.connects += 1
        return conn
    return fake_connect


class TestKeepAliveIdle(BridgeTestCase):
    def test_proactively_reconnects_after_long_idle(self):
        clock = _FakeClock()
        t = wb.KeepAliveTransport(host="example.invalid", clock=clock,
                                  max_idle_secs=45)
        made = []
        t._connect = _fake_conn_factory(t, made)
        t("POST", "ilink/bot/sendmessage", body={})
        clock.now += 20                      # short idle: reuse
        t("POST", "ilink/bot/sendmessage", body={})
        self.assertEqual(len(made), 1)
        clock.now += 46                      # past max idle: reconnect
        t("POST", "ilink/bot/sendmessage", body={})   # before sending
        self.assertEqual(len(made), 2)
        self.assertTrue(made[0].closed)
        self.assertEqual(t.idle_seconds(), 0)

    def test_warm_establishes_without_request(self):
        clock = _FakeClock()
        t = wb.KeepAliveTransport(host="example.invalid", clock=clock)
        made = []
        t._connect = _fake_conn_factory(t, made)
        self.assertIsNone(t.idle_seconds())
        t.warm()
        self.assertEqual(len(made), 1)
        clock.now += 10
        self.assertEqual(t.idle_seconds(), 10)
        t.warm()                             # already connected: no-op
        self.assertEqual(len(made), 1)

    def _daemon_with_fake_send(self, idle, script=None):
        d = wb.Daemon(self.cfg)
        wb.atomic_write_json(self.cfg.contacts_file,
                             {OWNER: {"context_token": "ctx-1"}})
        calls = []

        class FakeSend:
            def idle_seconds(self):
                return idle

            def warm(self, timeout=15):
                calls.append(("warm", timeout))

            def __call__(self, method, path, body=None, token=None,
                         timeout=40):
                calls.append((method, path))
                if script and isinstance(script[0], BaseException):
                    raise script.pop(0)
                return {"typing_ticket": "t"}
        d.send_transport = FakeSend()
        return d, calls

    def test_keepalive_probes_getconfig_when_idle(self):
        d, calls = self._daemon_with_fake_send(
            idle=wb.SEND_KEEPALIVE_IDLE_SECS + 1)
        self.assertTrue(d._send_keepalive_once())
        self.assertEqual(calls, [("POST", "ilink/bot/getconfig")])

    def test_keepalive_skips_when_recently_used(self):
        d, calls = self._daemon_with_fake_send(idle=3)
        self.assertFalse(d._send_keepalive_once())
        self.assertEqual(calls, [])

    def test_keepalive_warms_when_no_owner_ctx(self):
        d, calls = self._daemon_with_fake_send(idle=None)
        wb.atomic_write_json(self.cfg.contacts_file, {})
        self.assertTrue(d._send_keepalive_once())
        self.assertEqual(calls, [("warm", 10)])

    def test_keepalive_failure_is_silent_in_loop(self):
        d, calls = self._daemon_with_fake_send(
            idle=999, script=[wb.RemoteDisconnected("dropped")])
        # one-shot surfaces the error (transport dropped the conn);
        # the loop suppresses it and retries next cycle
        with self.assertRaises(wb.RemoteDisconnected):
            d._send_keepalive_once()
        self.assertEqual(calls, [("POST", "ilink/bot/getconfig")])


class TestAuditFixes(BridgeTestCase):
    def test_claim_dedups_redelivered_message(self):
        b, _ = self.make([])
        msg = {"from_user_id": OWNER, "context_token": "ctx", "kind": "text",
               "text": "hi", "message_id": "m1"}
        b._enqueue([msg]); b._enqueue([dict(msg)])
        with wb.file_lock(b.cfg.state_lock_file):
            claimed = b._claim_locked()
        self.assertEqual(len(claimed), 1)

    def test_finish_does_not_delete_newer_batch(self):
        b, _ = self.make([])
        wb.atomic_write_json(b.cfg.processing_file,
                             {"msgs": [{"message_id": "new"}],
                              "claimed_at": 222})
        b.finish(expected_claimed_at=111)
        self.assertTrue(b.cfg.processing_file.exists())
        b.finish(expected_claimed_at=222)
        self.assertFalse(b.cfg.processing_file.exists())

    def test_poll_non_dict_response_is_error_not_crash(self):
        b, _ = self.make([["not", "a", "dict"]])
        self.assertEqual(b.poll_once(), "POLL_ERROR:BadResponse")

    def test_log_rotates_past_cap(self):
        b, _ = self.make([])
        with open(b.cfg.log_file, "wb") as fh:
            fh.write(b"x" * (wb.LOG_MAX_BYTES + 1))
        b.log.event("poll_ok", msgs=0)
        self.assertTrue((b.cfg.data_dir / "bridge.log.1").exists())
        self.assertLess(b.cfg.log_file.stat().st_size, 1024)

    def test_prune_media_removes_only_old(self):
        b, _ = self.make([])
        old = b.cfg.media_dir / "old.jpg"; old.write_bytes(b"x")
        new = b.cfg.media_dir / "new.jpg"; new.write_bytes(b"x")
        past = time.time() - wb.MEDIA_RETENTION_SECS - 10
        os.utime(old, (past, past))
        self.assertEqual(b.prune_media(), 1)
        self.assertFalse(old.exists()); self.assertTrue(new.exists())

    def test_upload_full_url_allowlist(self):
        b, _ = self.make([{"upload_full_url": "https://evil.example.com/up"}])
        with self.assertRaises(RuntimeError):
            b.upload_media(OWNER, b"data", 2, "tok")


    def test_stdout_paths_never_leak_context_token(self):
        # show-processing output lands in tool logs; the
        # context_token must stay on disk even in the full-batch fallback.
        b, _ = self.make([])
        wb.atomic_write_json(self.cfg.processing_file, {
            "claimed_at": 123,
            "msgs": [{"from_user_id": OWNER, "context_token": "ctx-secret",
                      "kind": "text", "text": "hi", "message_id": "1"}]})
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(wb.main(["show-processing"], bridge=b), 0)
        self.assertNotIn("ctx-secret", out.getvalue())
        self.assertIn("hi", out.getvalue())


class TestUpdateFixes(BridgeTestCase):
    """2026-12-26 update batch: -- text, fetch sleep, ledger pre-check,
    socket close, async media, periodic prune, async typing stop."""

    def image_msg(self, mid=9):
        m = text_msg(mid)
        m["item_list"] = [{"type": 2, "image_item": {"media": {
            "aes_key": "AAAA", "encrypt_query_param": "p"}}}]
        return m

    def test_dashdash_text_is_sent_not_rejected(self):
        b, t = self.make([{"code": 0, "message_id": 1},
                          {"code": 0, "message_id": 2}])
        self.assertEqual(b.cmd_send_text(OWNER, "ctx", "---\n分隔线"), 0)
        self.assertEqual(b.cmd_send_text(OWNER, "ctx", "--help 说明"), 0)
        texts = [c["body"]["msg"]["item_list"][0]["text_item"]["text"]
                 for c in t.calls]
        self.assertEqual(texts, ["---\n分隔线", "--help 说明"])

    def test_reply_dashdash_text(self):
        b, t = self.make([{"code": 0, "message_id": 3}])
        wb.atomic_write_json(self.cfg.processing_file, {"msgs": [
            {"from_user_id": OWNER, "context_token": "ctx", "kind": "text",
             "text": "hi", "message_id": "1"}]})
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(b.reply(text="---\nanswer"), 0)
        self.assertEqual(json.loads(out.getvalue())["status"], "sent")

    def test_fetch_bytes_no_sleep_after_last_attempt(self):
        sleeps = []
        b, _ = self.make([], sleep=sleeps.append)
        orig = wb._OPENER.open
        wb._OPENER.open = lambda req, timeout=0: (_ for _ in ()).throw(
            OSError("down"))
        try:
            buf, err = b.fetch_bytes("https://wx.qq.com/x")
        finally:
            wb._OPENER.open = orig
        self.assertIsNone(buf)
        self.assertEqual(err, "incomplete")
        self.assertEqual(sleeps, [2, 4, 6])     # not [2, 4, 6, 8]

    def test_send_media_already_sent_skips_upload(self):
        b, t = self.make([])
        wb.atomic_write_json(self.cfg.ledger_file,
                             {"k1": {"client_id": "wb-x", "at": int(time.time()),
                                     "status": "sent"}})
        uploads = []
        b.upload_media = lambda *a: uploads.append(a)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = b.cmd_send_media(OWNER, "ctx", "/nonexistent.jpg", 2,
                                  key="k1")
        self.assertEqual(rc, 0)
        self.assertIn("SEND_ALREADY_SENT", out.getvalue())
        self.assertEqual(uploads, [])           # no re-upload
        self.assertEqual(t.calls, [])

    def test_connect_failure_closes_socket(self):
        import socket as socket_mod
        closed = []

        class FakeSock:
            def sendall(self, data): pass
            def recv(self, n): return b""        # proxy closes immediately
            def close(self): closed.append(True)

        orig = wb.socket.create_connection
        wb.socket.create_connection = lambda addr, timeout=0: FakeSock()
        old = os.environ.get("https_proxy")
        os.environ["https_proxy"] = "http://127.0.0.1:3128"
        try:
            with self.assertRaises(RemoteDisconnected):
                wb.KeepAliveTransport()._connect(5)
        finally:
            wb.socket.create_connection = orig
            if old is None:
                os.environ.pop("https_proxy", None)
            else:
                os.environ["https_proxy"] = old
        self.assertEqual(closed, [True])

    def test_daemon_transport_connect_failure_closes_socket(self):
        closed = []
        real_socket = wb.socket.socket

        class FakeSock:
            def settimeout(self, t): pass
            def connect(self, path): raise OSError("no daemon")
            def close(self): closed.append(True)

        wb.socket.socket = lambda *a: FakeSock()
        orig_http = wb.http_transport
        wb.http_transport = lambda *a, **k: {"code": 0}
        try:
            cfg = wb.Config(data_dir=self.cfg.data_dir,
                            state_dir=self.cfg.state_dir)
            result = wb.DaemonTransport(cfg)("POST", "ilink/bot/sendmessage")
        finally:
            wb.socket.socket = real_socket
            wb.http_transport = orig_http
        self.assertEqual(result, {"code": 0})   # fell back to direct
        self.assertEqual(closed, [True])

    def test_media_parse_is_pending_not_blocking(self):
        b, _ = self.make([])
        downloads = []
        b.download_media = lambda item, kind: downloads.append(kind)
        msgs, _ = b.parse_updates(
            {"msgs": [self.image_msg(), text_msg(10, text="after")],
             "get_updates_buf": "c"}, "cur0")
        self.assertEqual(downloads, [])         # poll path never downloads
        self.assertEqual(msgs[0]["media_status"], "pending")
        self.assertEqual(msgs[1]["text"], "after")
        # Raw item (aes key) must not leak into the wake payload.
        public, _ = wb.public_msgs(msgs)
        self.assertNotIn("_media_item", json.dumps(public))
        self.assertNotIn("AAAA", json.dumps(public))

    def test_resolve_pending_media_ready_and_failed(self):
        b, _ = self.make([])
        msgs, _ = b.parse_updates(
            {"msgs": [self.image_msg(9), self.image_msg(11)],
             "get_updates_buf": "c"}, "cur0")
        b._enqueue(msgs)
        outcomes = iter([(self.cfg.media_dir / "x.jpg", None),
                         (None, "incomplete")])
        b.download_media = lambda item, kind: next(outcomes)
        self.assertEqual(b.resolve_pending_media(), 2)
        batch = wb.read_json(list(self.cfg.queue_dir.glob("*.json"))[0], {})
        by_id = {m["message_id"]: m for m in batch["msgs"]}
        self.assertEqual(by_id["9"]["media_status"], "ready")
        self.assertTrue(by_id["9"]["media_path"].endswith("x.jpg"))
        self.assertEqual(by_id["11"]["media_status"], "failed")
        self.assertEqual(by_id["11"]["media_error"], "incomplete")
        for m in batch["msgs"]:
            self.assertNotIn("_media_item", m)  # descriptor cleaned up
        self.assertEqual(b.resolve_pending_media(), 0)   # idempotent

    def test_wait_media_resolves_claimed_batch(self):
        b, _ = self.make([])
        msgs, _ = b.parse_updates({"msgs": [self.image_msg(9)],
                                   "get_updates_buf": "c"}, "cur0")
        wb.atomic_write_json(self.cfg.processing_file,
                             {"msgs": msgs, "claimed_at": 5})
        b.download_media = lambda item, kind: (
            self.cfg.media_dir / "y.jpg", None)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(b.wait_media(10), 0)
        result = json.loads(out.getvalue())
        self.assertEqual(result["msgs"][0]["media_status"], "ready")
        self.assertTrue(result["msgs"][0]["media_path"].endswith("y.jpg"))

    def test_claim_kicks_media_download(self):
        kicks = []
        b, _ = self.make(
            [{"code": 0, "msgs": [self.image_msg(9)],
              "get_updates_buf": "c"}],
            media_spawner=lambda: kicks.append(True))
        d = b.hook_cycle()
        self.assertEqual(d["action"], "wake")
        self.assertEqual(d["msgs"][0]["media_status"], "pending")
        self.assertEqual(kicks, [True])

    def test_daemon_maybe_prune_rotates_and_throttles(self):
        d = wb.Daemon.__new__(wb.Daemon)
        d.cfg = self.cfg
        d.bridge, _ = self.make([])
        d._last_prune = 0.0
        old = self.cfg.media_dir / "old.jpg"; old.write_bytes(b"x")
        past = time.time() - wb.MEDIA_RETENTION_SECS - 10
        os.utime(old, (past, past))
        with open(self.cfg.daemon_log_file, "wb") as fh:
            fh.write(b"x" * (wb.LOG_MAX_BYTES + 1))
        d._maybe_prune()
        self.assertFalse(old.exists())
        self.assertTrue((self.cfg.data_dir / "daemon.log.1").exists())
        # Throttled: a second immediate call does nothing.
        old.write_bytes(b"x"); os.utime(old, (past, past))
        d._maybe_prune()
        self.assertTrue(old.exists())
