#!/usr/bin/env python3
"""wechat-muse: our own WeChat (Tencent iLink) bridge client for Muse.

Written from the iLink protocol facts (endpoints / message shapes).
Design highlights:

- Single-wake guarantee: the hook cycle atomically claims a queued batch into
  processing.json *before* waking a worker, so one batch can never produce a
  "new" wake followed by a "pending" wake. Messages arriving while a worker
  is busy go to a queue directory; the worker merges the queue right before
  replying (one reply for a burst), and anything arriving after that merge is
  claimed by a later hook cycle. Nothing is lost or duplicated.
- Poll resilience: transient network errors (RemoteDisconnected, resets,
  timeouts, incomplete reads) are retried inside the same poll with short
  0.25s/0.6s/1.2s backoff instead of waiting for the next hook cycle.
  Sends retry once after 0.25s, reusing the same ledger client_id.
- Observability: structured JSON-line log (timestamps, event types, counts,
  error types) with no message bodies and no credentials; health reports
  auth / owners / last poll outcome.
- Instant typing: on wake, typing-start fires asynchronously so
  "正在输入" shows within ~1s without blocking or polluting the decision
  JSON on stdout. Every owner message wakes a worker, which always
  answers with a single reply message.
- Kept from before: owner whitelist + unknown-sender log, send idempotency
  ledger, token -14 grace window, AES-128-ECB media up/download, typing.

Daemon: a resident process (supervised by the hook, which respawns it if
the heartbeat goes stale) long-polls continuously on a keep-alive TLS
connection (a fresh proxy CONNECT+TLS handshake costs ~0.6s here), fires typing
immediately, claims batches into the same state
machine and leaves wake decisions in state_dir/wake.json. The hook script
blocks in hook-wait consuming those decisions, so wakes are near-instant
instead of waiting for the next poll cycle. Worker sends go through the
daemon's second keep-alive connection over a local unix socket; if the
daemon is unavailable every path falls back to the direct per-process
transport. A poller flock guarantees daemon and direct fallback never
poll the same token at once. Kill switch: create data_dir/no-daemon and
run daemon-stop to return to the pure hook-cycle scheme.

Commands:
  bridge.py qrcode | login <qrcode> [wait] | bind [wait]
  bridge.py daemon                   (resident poller; singleton via flock)
  bridge.py daemon-status|daemon-stop
  bridge.py hook-wait [secs]         (hook: block for daemon wake decisions,
                                      respawn daemon if stale, direct fallback)
  bridge.py hook-cycle               (one hook poll+claim cycle, prints decision JSON;
                                      wake decisions carry sanitized msgs for the worker)
  bridge.py reply [--force]          (worker shortcut: reply text from stdin; merges
                                      queued bursts or sends+typing-stop+finish in one call)
  bridge.py reply-image|reply-file|reply-video <path> [--force]
  bridge.py show-processing          (worker: print claimed batch; truncated-payload fallback)
  bridge.py wait-media [secs]        (worker: wait until claimed media downloads finish)
  bridge.py fetch-media              (resolve pending media downloads in background)
  bridge.py touch-processing         (worker: refresh claim age during long work)
  bridge.py send <to> <ctx> <text|-> [--key id]
  bridge.py proactive <to> <text|-> [--key id]
  bridge.py send-image|send-file|send-video <to> <ctx> <path> [--key id]
  bridge.py proactive-image|proactive-file|proactive-video <to> <path> [--key id]
  bridge.py typing <to> start|stop
  bridge.py health [--offline]

Environment:
  WECHAT_MUSE_DATA_DIR   default ~/wechat-muse-data
  WECHAT_MUSE_STATE_DIR  default ~/hooks/state/wechat-muse
"""
from __future__ import annotations

import base64
import contextlib
import hashlib
import http.client
import json
import os
import random
import re
import secrets
import signal
import socket
import ssl
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from http.client import IncompleteRead, RemoteDisconnected
from pathlib import Path
from urllib.parse import quote, unquote, urlparse

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    fcntl = None

API_BASE = "https://ilinkai.weixin.qq.com"
CDN_BASE = "https://novac2c.cdn.weixin.qq.com/c2c"
CHANNEL_VERSION = "2.4.10"

SEEN_CAP = 2000
LEDGER_TTL = 7 * 86400
TOKEN_STALE_WINDOW = 3600          # -14 grace: first hour = "stale", then "expired"
MEDIA_MAX_BYTES = 100 * 1024 * 1024
PROCESSING_STALE_SECS = 600        # claimed batch older than this is requeued
TOKEN_REMIND_INTERVAL = 3600       # wake main chat about expiry at most hourly
POLL_RETRY_DELAYS = (0.25, 0.6, 1.2)   # short backoff; total ~2s over 3 retries
WAKE_PAYLOAD_MAX_CHARS = 8000      # cap on msgs embedded in a wake payload
LOG_MAX_BYTES = 5 * 1024 * 1024    # bridge.log rotates to bridge.log.1 past this
MEDIA_RETENTION_SECS = 30 * 86400  # downloaded media pruned after this age
API_MAX_RESPONSE_BYTES = 16 * 1024 * 1024

ITEM_KIND = {1: "text", 2: "image", 3: "voice", 4: "file", 5: "video"}
ITEM_FIELD = {2: "image_item", 3: "voice_item", 4: "file_item", 5: "video_item"}
UPLOAD_TYPE = {2: 1, 3: 4, 4: 3, 5: 2}   # getuploadurl uses its own enum


# --------------------------------------------------------------------------- #
# Small storage helpers
# --------------------------------------------------------------------------- #

def atomic_write_json(path: Path, data, mode: int = 0o600) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp-{os.getpid()}-{secrets.token_hex(3)}")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp.unlink()
        raise


def read_json(path: Path, default):
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default
    return data if isinstance(data, type(default)) else default


@contextlib.contextmanager
def file_lock(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        if fcntl is not None:
            fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        if fcntl is not None:
            with contextlib.suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


@dataclass
class Config:
    data_dir: Path = field(default_factory=lambda: Path(
        os.environ.get("WECHAT_MUSE_DATA_DIR", "~/wechat-muse-data")).expanduser())
    state_dir: Path = field(default_factory=lambda: Path(
        os.environ.get("WECHAT_MUSE_STATE_DIR",
                       "~/hooks/state/wechat-muse")).expanduser())

    def __post_init__(self):
        self.data_dir = Path(self.data_dir)
        self.state_dir = Path(self.state_dir)
        for d in (self.data_dir, self.data_dir / "media",
                  self.state_dir, self.state_dir / "queue"):
            d.mkdir(parents=True, exist_ok=True)
            with contextlib.suppress(OSError):
                os.chmod(d, 0o700)

    # data files
    @property
    def session_file(self): return self.data_dir / "session.json"
    @property
    def owner_file(self): return self.data_dir / "owner.json"
    @property
    def contacts_file(self): return self.data_dir / "contacts.json"
    @property
    def unknown_file(self): return self.data_dir / "unknown_senders.json"
    @property
    def seen_file(self): return self.data_dir / "seen_ids.json"
    @property
    def ledger_file(self): return self.data_dir / "send_ledger.json"
    @property
    def stale_file(self): return self.data_dir / "token_stale.json"
    @property
    def health_file(self): return self.data_dir / "health.json"
    @property
    def log_file(self): return self.data_dir / "bridge.log"
    @property
    def media_dir(self): return self.data_dir / "media"
    # hook state files
    @property
    def queue_dir(self): return self.state_dir / "queue"
    @property
    def processing_file(self): return self.state_dir / "processing.json"
    @property
    def state_lock_file(self): return self.state_dir / ".lock"
    @property
    def expired_flag_file(self): return self.state_dir / "token-expired-notified"
    @property
    def wake_file(self): return self.state_dir / "wake.json"
    # daemon files
    @property
    def daemon_socket(self): return self.data_dir / "daemon.sock"
    @property
    def daemon_heartbeat_file(self): return self.data_dir / "daemon.json"
    @property
    def daemon_log_file(self): return self.data_dir / "daemon.log"
    @property
    def poller_lock_file(self): return self.data_dir / "poller.lock"
    @property
    def no_daemon_file(self): return self.data_dir / "no-daemon"


class Logger:
    """Structured JSON-lines log. Never receives bodies or credentials."""

    def __init__(self, path: Path):
        self.path = path

    def event(self, name: str, **fields) -> None:
        record = {"ts": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "event": name}
        record.update(fields)
        try:
            try:
                if self.path.stat().st_size > LOG_MAX_BYTES:
                    os.replace(self.path,
                               self.path.with_name(self.path.name + ".1"))
            except OSError:
                pass
            fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            with os.fdopen(fd, "ab") as fh:
                fh.write((json.dumps(record, ensure_ascii=False) + "\n").encode())
        except OSError:
            pass


# --------------------------------------------------------------------------- #
# Wake-payload sanitizing
# --------------------------------------------------------------------------- #

# Only these fields may ride in a wake payload / reply result. In particular
# context_token (a credential) must never be included: wake payloads land in
# the hook invocation log.
_PUBLIC_MSG_FIELDS = ("from_user_id", "kind", "text", "message_id",
                      "media_path", "media_status", "media_error", "file_name")


def public_msgs(msgs, max_chars=WAKE_PAYLOAD_MAX_CHARS):
    """Return (sanitized_msgs, truncated) safe to embed in a wake payload.

    Whitelists fields (dropping context_token and anything else), then clips
    text/file_name and, if still over budget, drops trailing messages until
    the JSON form fits max_chars. truncated=True tells the worker to fall
    back to show-processing for the full batch."""
    entries = [{k: m[k] for k in _PUBLIC_MSG_FIELDS if k in m}
               for m in (msgs or []) if isinstance(m, dict)]

    def size(items):
        return len(json.dumps(items, ensure_ascii=False))

    if size(entries) <= max_chars:
        return entries, False
    # Clip the longest clippable field repeatedly until it fits.
    while size(entries) > max_chars:
        candidates = [(len(str(e.get(f) or "")), i, f)
                      for i, e in enumerate(entries)
                      for f in ("text", "file_name") if e.get(f)]
        if not candidates:
            break
        length, idx, field_name = max(candidates)
        if length <= 16:
            break
        keep = max(0, length - (size(entries) - max_chars) - 16)
        entries[idx][field_name] = str(entries[idx][field_name])[:keep] \
            + "…[truncated]"
    while entries and size(entries) > max_chars:
        entries.pop()                  # worker falls back to show-processing
    return entries, True


# --------------------------------------------------------------------------- #
# Media crypto (AES-128-ECB, per iLink)
# --------------------------------------------------------------------------- #

def aes_ecb_encrypt(data: bytes, key: bytes) -> bytes:
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
    from cryptography.hazmat.primitives.padding import PKCS7
    padder = PKCS7(128).padder()
    padded = padder.update(data) + padder.finalize()
    enc = Cipher(algorithms.AES(key), modes.ECB()).encryptor()
    return enc.update(padded) + enc.finalize()


def aes_ecb_decrypt(ciphertext: bytes, key: bytes) -> bytes:
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
    from cryptography.hazmat.primitives.padding import PKCS7
    dec = Cipher(algorithms.AES(key), modes.ECB()).decryptor()
    padded = dec.update(ciphertext) + dec.finalize()
    unpadder = PKCS7(128).unpadder()
    return unpadder.update(padded) + unpadder.finalize()


def parse_aes_key(aes_key_b64: str) -> bytes:
    raw = base64.b64decode(aes_key_b64, validate=True)
    if len(raw) == 16:
        return raw
    if len(raw) == 32:                       # hex string of the 16-byte key
        return bytes.fromhex(raw.decode("ascii"))
    raise ValueError(f"bad aes_key length: {len(raw)}")


def valid_https_url(url, allowed_hosts=None) -> bool:
    try:
        p = urlparse(url)
    except Exception:
        return False
    if p.scheme != "https" or p.username is not None or p.password is not None:
        return False
    host = (p.hostname or "").lower()
    if not host or (p.port is not None and p.port != 443):
        return False
    if allowed_hosts is None:
        return True
    return any(host == base or host.endswith("." + base) for base in allowed_hosts)


# --------------------------------------------------------------------------- #
# Transport
# --------------------------------------------------------------------------- #

class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_OPENER = urllib.request.build_opener(_NoRedirect())

TRANSIENT_ERRORS = (RemoteDisconnected, ConnectionResetError, ConnectionAbortedError,
                    TimeoutError, IncompleteRead, urllib.error.URLError)


def http_transport(method: str, path: str, body=None, token=None, timeout=40):
    headers = {
        "Content-Type": "application/json",
        "AuthorizationType": "ilink_bot_token",
        "X-WECHAT-UIN": base64.b64encode(
            str(random.randint(0, 0xFFFFFFFF)).encode()).decode(),
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(f"{API_BASE}/{path}", data=data,
                                 headers=headers, method=method)
    with _OPENER.open(req, timeout=timeout) as resp:
        payload = resp.read(API_MAX_RESPONSE_BYTES + 1)
    if len(payload) > API_MAX_RESPONSE_BYTES:
        raise ValueError("api response too large")
    return json.loads(payload.decode("utf-8"))


def _api_headers(token=None):
    headers = {
        "Content-Type": "application/json",
        "AuthorizationType": "ilink_bot_token",
        "X-WECHAT-UIN": base64.b64encode(
            str(random.randint(0, 0xFFFFFFFF)).encode()).decode(),
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return headers


SEND_KEEPALIVE_IDLE_SECS = 20   # probe the send conn after this much idle
SEND_KEEPALIVE_CHECK_SECS = 5   # daemon keepalive thread cadence
CONN_MAX_IDLE_SECS = 45         # proactively reconnect past this idle age


class KeepAliveTransport:
    """One persistent HTTPS connection to API_BASE, reused across calls.

    A fresh connection here costs ~0.6s (proxy CONNECT + TLS), which the
    per-process urllib transport pays on every API call. The daemon holds
    two of these: one occupied by the long poll, one for sends/typing.
    Thread-safe via an internal lock; reconnects lazily after any error
    (the caller's retry then lands on a fresh connection). Honors the
    https_proxy environment exactly like urllib does; proxy credentials
    stay in memory and are never logged.

    Idle connections get silently dropped by the server/proxy (observed live: first send after an idle spell hit
    RemoteDisconnected and took ~3s with the retry). Two defenses: the
    daemon probes the send connection with a side-effect-free getconfig
    whenever it has been idle SEND_KEEPALIVE_IDLE_SECS, and a call that
    finds the connection idle past max_idle_secs reconnects *before*
    sending instead of failing first."""

    def __init__(self, host=None, clock=time.monotonic,
                 max_idle_secs=CONN_MAX_IDLE_SECS):
        self.host = host or urlparse(API_BASE).hostname
        self._conn = None
        self._lock = threading.Lock()
        self.connects = 0
        self._clock = clock
        self.max_idle_secs = max_idle_secs
        self._last_used = None

    def idle_seconds(self):
        """Seconds since last successful use, or None if not connected."""
        if self._conn is None or self._last_used is None:
            return None
        return self._clock() - self._last_used

    def _drop_locked(self):
        if self._conn is not None:
            with contextlib.suppress(Exception):
                self._conn.close()
            self._conn = None
        self._last_used = None

    def warm(self, timeout=15):
        """Establish the connection if absent (no request sent)."""
        with self._lock:
            if self._conn is None:
                self._conn = self._connect(timeout)
                self._last_used = self._clock()

    def _connect(self, timeout):
        sock = None
        try:
            proxy = os.environ.get("https_proxy") or os.environ.get("HTTPS_PROXY")
            if proxy:
                u = urlparse(proxy)
                sock = socket.create_connection((u.hostname, u.port or 3128),
                                                timeout=timeout)
                lines = [f"CONNECT {self.host}:443 HTTP/1.1",
                         f"Host: {self.host}:443"]
                if u.username:
                    cred = f"{unquote(u.username)}:{unquote(u.password or '')}"
                    lines.append("Proxy-Authorization: Basic " +
                                 base64.b64encode(cred.encode()).decode())
                sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode())
                buf = b""
                while b"\r\n\r\n" not in buf:
                    chunk = sock.recv(4096)
                    if not chunk:
                        raise RemoteDisconnected("proxy CONNECT closed")
                    buf += chunk
                if b" 200" not in buf.split(b"\r\n", 1)[0]:
                    raise RemoteDisconnected("proxy CONNECT refused")
            else:
                sock = socket.create_connection((self.host, 443), timeout=timeout)
            tls = ssl.create_default_context().wrap_socket(
                sock, server_hostname=self.host)
            conn = http.client.HTTPConnection(self.host, 443, timeout=timeout)
            conn.sock = tls
            self.connects += 1
            return conn
        except BaseException:
            if sock is not None:
                with contextlib.suppress(OSError):
                    sock.close()
            raise

    def close(self):
        with self._lock:
            self._drop_locked()

    def __call__(self, method, path, body=None, token=None, timeout=40):
        data = json.dumps(body).encode("utf-8") if body is not None else None
        with self._lock:
            try:
                idle = self.idle_seconds()
                if idle is not None and idle > self.max_idle_secs:
                    # Likely silently dropped while idle; reconnect up
                    # front rather than failing the first real request.
                    self._drop_locked()
                if self._conn is None:
                    self._conn = self._connect(timeout)
                self._conn.sock.settimeout(timeout)
                self._conn.request(method, f"/{path}", body=data,
                                   headers=_api_headers(token))
                resp = self._conn.getresponse()
                payload = resp.read(API_MAX_RESPONSE_BYTES + 1)
                if len(payload) > API_MAX_RESPONSE_BYTES:
                    raise ValueError("api response too large")
                if resp.will_close:
                    self._drop_locked()
                else:
                    self._last_used = self._clock()
                return json.loads(payload.decode("utf-8"))
            except Exception:
                self._drop_locked()
                raise


class DaemonTransport:
    """Client transport: route API calls through the daemon's keep-alive
    connection over a unix socket; fall back to direct http_transport
    when the daemon is unreachable. getupdates is never routed (the
    daemon owns polling; a second poller would steal the cursor).
    The bot token is not sent over the socket: auth=True tells the
    daemon to substitute its own session token."""

    def __init__(self, config):
        self.cfg = config

    def __call__(self, method, path, body=None, token=None, timeout=40):
        if path.split("?")[0].endswith("getupdates"):
            return http_transport(method, path, body=body, token=token,
                                  timeout=timeout)
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            sock.settimeout(min(timeout, 10) + 5)
            sock.connect(str(self.cfg.daemon_socket))
        except OSError:
            sock.close()
            return http_transport(method, path, body=body, token=token,
                                  timeout=timeout)
        try:
            sock.settimeout(timeout + 5)
            req = {"op": "api", "method": method, "path": path, "body": body,
                   "auth": bool(token), "timeout": timeout}
            sock.sendall((json.dumps(req) + "\n").encode())
            buf = b""
            while b"\n" not in buf:
                chunk = sock.recv(65536)
                if not chunk:
                    raise RemoteDisconnected("daemon closed")
                buf += chunk
            resp = json.loads(buf.split(b"\n", 1)[0].decode())
        finally:
            sock.close()
        if resp.get("ok"):
            return resp.get("result")
        # Daemon-side failure: surface as transient so api() retry logic
        # applies; if the daemon died, the retry falls back to direct.
        raise RemoteDisconnected(resp.get("error_type") or "daemon_error")


# --------------------------------------------------------------------------- #
# Client
# --------------------------------------------------------------------------- #

class Bridge:
    def __init__(self, config: Config | None = None, transport=None,
                 sleep=time.sleep, retry_delays=POLL_RETRY_DELAYS,
                 typing_spawner=None, typing_stop_spawner=None,
                 media_spawner=None):
        self.cfg = config or Config()
        # Default: via daemon keep-alive socket, direct fallback inside.
        self.transport = transport or DaemonTransport(self.cfg)
        self.sleep = sleep
        self.retry_delays = retry_delays
        # Callable(uid) that fires typing-start without blocking; tests
        # inject a recorder so no real subprocess/network is touched.
        self.typing_spawner = typing_spawner
        self.typing_stop_spawner = typing_stop_spawner
        # Callable() kicking background media downloads; daemon injects
        # a thread, default is a detached fetch-media subprocess.
        self.media_spawner = media_spawner
        self.log = Logger(self.cfg.log_file)

    # ---- persisted state -------------------------------------------------- #
    def session(self): return read_json(self.cfg.session_file, {})
    def save_session(self, s): atomic_write_json(self.cfg.session_file, s)
    def token(self): return self.session().get("bot_token")

    def owner_ids(self):
        data = read_json(self.cfg.owner_file, {})
        ids = [str(i) for i in (data.get("owner_ids") or []) if i]
        if data.get("owner_id"):
            ids.append(str(data["owner_id"]))
        return set(ids)

    def contacts(self): return read_json(self.cfg.contacts_file, {})

    def update_contacts(self, updates):
        if not updates:
            return
        # Daemon poll thread, typing thread and worker processes all
        # update contacts; lock the read-modify-write so a typing_ticket
        # write cannot clobber a fresh context_token (or vice versa).
        with file_lock(self.cfg.data_dir / "contacts.lock"):
            book = self.contacts()
            for uid, fields in updates.items():
                book.setdefault(str(uid), {}).update(fields)
            atomic_write_json(self.cfg.contacts_file, book)

    def note_unknown(self, uid):
        with file_lock(self.cfg.data_dir / "unknown_senders.lock"):
            self._note_unknown_locked(uid)

    def _note_unknown_locked(self, uid):
        book = read_json(self.cfg.unknown_file, {})
        now = int(time.time())
        entry = book.get(uid) or {"first_seen": now, "count": 0}
        entry["last_seen"] = now
        entry["count"] = entry.get("count", 0) + 1
        book[uid] = entry
        if len(book) > 100:
            book = dict(sorted(book.items(),
                               key=lambda kv: kv[1].get("last_seen", 0))[-100:])
        atomic_write_json(self.cfg.unknown_file, book)
        self.log.event("unknown_sender", count=entry["count"])

    def mark_seen(self, ids):
        if not ids:
            return
        with file_lock(self.cfg.data_dir / "seen_ids.lock"):
            seen = read_json(self.cfg.seen_file, [])
            have = set(seen)
            merged = seen + [str(i) for i in ids if str(i) not in have]
            atomic_write_json(self.cfg.seen_file,
                              merged[-max(SEEN_CAP, len(ids)):])

    # ---- token -14 grace --------------------------------------------------- #
    def token_status(self) -> str:
        """First -14 within the grace window is 'stale'; persistent is 'expired'."""
        now = int(time.time())
        first = int(read_json(self.cfg.stale_file, {}).get("first_seen") or now)
        if now - first < TOKEN_STALE_WINDOW:
            atomic_write_json(self.cfg.stale_file, {"first_seen": first})
            return "TOKEN_STALE"
        # Keep first_seen: deleting it would restart the grace window on
        # the next -14 and flip-flop stale/expired forever. Cleared only
        # by a successful poll/send or a fresh login.
        return "TOKEN_EXPIRED"

    def clear_token_stale(self):
        with contextlib.suppress(OSError):
            self.cfg.stale_file.unlink()

    # ---- API with transient retry ------------------------------------------ #
    def api(self, method, path, body=None, token=None, timeout=40, retries=0):
        attempt = 0
        while True:
            try:
                result = self.transport(method, path, body=body,
                                        token=token, timeout=timeout)
                if attempt:
                    self.log.event("api_retry_ok", path=path.split("?")[0],
                                   attempts=attempt + 1)
                return result
            except TRANSIENT_ERRORS as exc:
                if attempt >= retries:
                    if retries:
                        self.log.event("api_retry_exhausted",
                                       path=path.split("?")[0],
                                       error=type(exc).__name__,
                                       attempts=attempt + 1)
                    raise
                delay = self.retry_delays[min(attempt, len(self.retry_delays) - 1)] \
                    if self.retry_delays else 0
                self.log.event("api_retry", path=path.split("?")[0],
                               error=type(exc).__name__, attempt=attempt + 1,
                               delay=delay)
                self.sleep(delay)
                attempt += 1

    def base_info(self):
        return {"channel_version": CHANNEL_VERSION}

    # ---- login / bind ------------------------------------------------------- #
    def cmd_qrcode(self):
        data = self.api("GET", "ilink/bot/get_bot_qrcode?bot_type=3")
        if not isinstance(data, dict):
            print("QR_FAILED:bad response")
            return 1
        qrcode = data.get("qrcode")
        if not qrcode:
            print("QR_FAILED:no qrcode")
            return 1
        img = data.get("qrcode_img_content") or ""
        if img.startswith("data:image/"):
            header, b64 = img.split(",", 1)
            m = re.search(r"data:image/(\w+)", header)
            path = self.cfg.data_dir / f"qrcode.{m.group(1) if m else 'png'}"
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "wb") as fh:
                fh.write(base64.b64decode(b64))
            print(f"QR_IMAGE:{path}")
        elif img.startswith("http"):
            print(f"QR_URL:{img}")
        print(f"QR_CODE:{qrcode}")
        return 0

    def cmd_login(self, qrcode, wait_secs=300):
        deadline = time.time() + wait_secs
        refreshes = 0
        while time.time() < deadline:
            try:
                st = self.api("GET", "ilink/bot/get_qrcode_status?qrcode="
                              + quote(qrcode, safe=""), timeout=35)
            except Exception as exc:
                print(f"STATUS_ERROR:{type(exc).__name__}", flush=True)
                self.sleep(3)
                continue
            if not isinstance(st, dict):
                print("STATUS_ERROR:BadResponse", flush=True)
                self.sleep(3)
                continue
            status = st.get("status")
            print(f"SCAN_STATUS:{status}", flush=True)
            if (status in ("confirmed", "binded")) and st.get("bot_token"):
                s = self.session()
                s.update({"bot_token": st["bot_token"],
                          "baseurl": st.get("baseurl", ""),
                          "login_at": int(time.time())})
                self.save_session(s)
                self.clear_token_stale()
                self.log.event("login_ok")
                print("LOGIN_OK")
                return 0
            if status == "expired":
                if refreshes >= 3:
                    print("LOGIN_FAILED:expired")
                    return 1
                refreshes += 1
                refreshed = self.api(
                    "GET", "ilink/bot/get_bot_qrcode?bot_type=3")
                qrcode = refreshed.get("qrcode") or "" \
                    if isinstance(refreshed, dict) else ""
                print(f"QR_CODE:{qrcode}", flush=True)
                continue
            if status == "canceled":
                print("LOGIN_FAILED:canceled")
                return 1
            self.sleep(2)
        print("LOGIN_TIMEOUT")
        return 1

    def cmd_bind(self, wait_secs=600):
        owners = self.owner_ids()
        if owners:
            print(f"ALREADY_BOUND:{sorted(owners)[0]}")
            return 0
        token = self.token()
        if not token:
            print("NO_TOKEN")
            return 1
        print(f"BIND_WAITING:{wait_secs}", flush=True)
        deadline = time.time() + wait_secs
        buf = self.session().get("cursor", "")
        while time.time() < deadline:
            try:
                data = self.api("POST", "ilink/bot/getupdates",
                                {"get_updates_buf": buf,
                                 "base_info": self.base_info()},
                                token=token, timeout=40, retries=3)
            except Exception as exc:
                print(f"BIND_ERROR:{type(exc).__name__}", file=sys.stderr, flush=True)
                self.sleep(2)
                continue
            if not isinstance(data, dict):
                self.sleep(2)
                continue
            if data.get("code") == -14:
                print("TOKEN_EXPIRED")
                return 2
            new_buf = data.get("get_updates_buf") or buf
            winner = winner_ctx = None
            ids = []
            for m in data.get("msgs") or []:
                if not isinstance(m, dict):
                    continue
                if m.get("message_id") is not None:
                    ids.append(str(m["message_id"]))
                if m.get("message_type") == 1 and m.get("from_user_id") \
                        and winner is None:
                    winner = str(m["from_user_id"])
                    winner_ctx = m.get("context_token")
            if not winner:
                if new_buf != buf:
                    s = self.session(); s["cursor"] = new_buf
                    self.save_session(s); buf = new_buf
                continue
            atomic_write_json(self.cfg.owner_file,
                              {"owner_id": winner, "owner_ids": [winner]})
            if winner_ctx:
                self.update_contacts({winner: {"context_token": winner_ctx,
                                                "updated_at": int(time.time())}})
            with contextlib.suppress(Exception):
                self.send_item(winner, winner_ctx,
                               {"type": 1, "text_item": {"text": "绑定成功。"}},
                               token, f"wb-bind-{int(time.time())}")
            self.mark_seen(ids)
            if new_buf:
                s = self.session(); s["cursor"] = new_buf
                self.save_session(s)
            self.log.event("bind_ok")
            print(f"BIND_OK:{winner}")
            return 0
        print("BIND_TIMEOUT")
        return 3

    # ---- poll / parse -------------------------------------------------------- #
    def record_poll_health(self, ok, error_type=None, count=0):
        prev = read_json(self.cfg.health_file, {})
        atomic_write_json(self.cfg.health_file, {
            "last_poll_at": int(time.time()),
            "last_poll_ok": ok,
            "last_error_type": error_type,
            "last_msg_count": count,
            "consecutive_errors": 0 if ok
            else int(prev.get("consecutive_errors") or 0) + 1,
        })

    def poll_once(self):
        """One getupdates round. Returns (msgs, commit) or a status string."""
        token = self.token()
        if not token:
            return "NO_TOKEN"
        buf = self.session().get("cursor", "")
        started = time.perf_counter()
        try:
            data = self.api("POST", "ilink/bot/getupdates",
                            {"get_updates_buf": buf, "base_info": self.base_info()},
                            token=token, timeout=40, retries=3)
        except Exception as exc:
            self.record_poll_health(False, type(exc).__name__)
            self.log.event("poll_error", error=type(exc).__name__)
            return f"POLL_ERROR:{type(exc).__name__}"
        if not isinstance(data, dict):
            self.record_poll_health(False, "BadResponse")
            self.log.event("poll_error", error="BadResponse")
            return "POLL_ERROR:BadResponse"
        if data.get("code") == -14:
            self.record_poll_health(False, "token_-14")
            return self.token_status()
        if data.get("code", 0) == 0:
            self.clear_token_stale()
        msgs, commit = self.parse_updates(data, buf)
        self.record_poll_health(True, count=len(msgs))
        self.log.event("poll_ok", msgs=len(msgs),
                       ms=int(1000 * (time.perf_counter() - started)))
        return msgs, commit

    def parse_updates(self, data, buf):
        new_buf = data.get("get_updates_buf") or buf
        seen = set(read_json(self.cfg.seen_file, []))
        owners = self.owner_ids()
        msgs, new_ids, contact_updates = [], [], {}
        for m in data.get("msgs") or []:
            if not isinstance(m, dict):
                continue
            mid = m.get("message_id")
            if mid is not None:
                mid = str(mid)
                if mid in seen:
                    continue
                seen.add(mid)
                new_ids.append(mid)
            if m.get("message_type") != 1:
                continue
            uid = str(m.get("from_user_id") or "")
            if uid not in owners:
                if uid:
                    self.note_unknown(uid)
                continue
            ctx = m.get("context_token")
            if uid and ctx:
                contact_updates.setdefault(uid, {}).update(
                    {"context_token": ctx, "updated_at": int(time.time())})
            for item in m.get("item_list") or []:
                msgs.append(self.parse_item(item, uid, ctx, mid))
        self.update_contacts(contact_updates)
        return msgs, {"cursor": new_buf, "ids": new_ids}

    def parse_item(self, item, uid, ctx, mid):
        kind_id = item.get("type") or 0
        entry = {"from_user_id": uid, "context_token": ctx,
                 "kind": ITEM_KIND.get(kind_id, f"unknown_{kind_id}"),
                 "message_id": mid}
        if kind_id == 1:
            entry["text"] = (item.get("text_item") or {}).get("text", "")
        elif kind_id in ITEM_FIELD:
            sub = item.get(ITEM_FIELD[kind_id]) or {}
            if kind_id == 3:
                entry["text"] = sub.get("text", "")
            if kind_id == 4:
                entry["file_name"] = sub.get("file_name", "")
            # Download runs in the background (daemon thread / detached
            # fetch-media) so a slow CDN cannot stall the poll loop and
            # the text messages behind this one. The raw item (aes key,
            # download param) stays on disk only: public_msgs whitelists
            # fields, so it never reaches wake payloads or logs. The
            # worker calls wait-media before reading the file.
            entry["media_status"] = "pending"
            entry["_media_id"] = secrets.token_hex(8)
            entry["_media_kind"] = kind_id
            entry["_media_item"] = item
        else:
            entry["text"] = f"[未知消息类型 {kind_id}]"
        return entry

    def commit(self, payload):
        self.mark_seen(payload.get("ids") or [])
        if payload.get("cursor"):
            s = self.session()
            s["cursor"] = payload["cursor"]
            self.save_session(s)

    # ---- media ---------------------------------------------------------------- #
    def download_media(self, item, kind_id):
        sub = item.get(ITEM_FIELD[kind_id]) or {}
        media = sub.get("media") or {}
        aes_b64 = media.get("aes_key")
        if not aes_b64 and sub.get("aeskey"):
            try:
                aes_b64 = base64.b64encode(
                    bytes.fromhex(sub["aeskey"])).decode("ascii")
            except Exception:
                return None, "bad_aes_key"
        if not aes_b64:
            return None, "no_aes_key"
        try:
            key = parse_aes_key(aes_b64)
        except Exception:
            return None, "bad_aes_key"
        full_url = media.get("full_url")
        eqp = media.get("encrypt_query_param")
        if full_url:
            if not valid_https_url(full_url,
                                   ("weixin.qq.com", "wx.qq.com", "qpic.cn")):
                return None, "disallowed_url"
            url = full_url
        elif eqp:
            url = f"{CDN_BASE}/download?encrypted_query_param={quote(eqp, safe='')}"
        else:
            return None, "no_download_url"
        ciphertext, err = self.fetch_bytes(url)
        if err:
            return None, err
        try:
            plaintext = aes_ecb_decrypt(ciphertext, key)
        except Exception as exc:
            return None, f"decrypt_error:{type(exc).__name__}"
        ext = {2: "jpg", 3: "silk", 4: "bin", 5: "mp4"}.get(kind_id, "bin")
        if kind_id == 4:
            name = sub.get("file_name") or ""
            raw_ext = name.rsplit(".", 1)[-1] if "." in name else ""
            ext = raw_ext if re.fullmatch(r"[A-Za-z0-9]{1,8}", raw_ext) else "bin"
        out = self.cfg.media_dir / f"{int(time.time())}_{secrets.token_hex(3)}.{ext}"
        fd = os.open(out, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as fh:
            fh.write(plaintext)
        return out, None

    def fetch_bytes(self, url):
        """Download with Range-resume, capped at MEDIA_MAX_BYTES."""
        buf, total = b"", None
        for attempt in range(4):
            try:
                headers = {"User-Agent": "Mozilla/5.0"}
                if buf:
                    headers["Range"] = f"bytes={len(buf)}-"
                req = urllib.request.Request(url, headers=headers)
                # _OPENER refuses redirects: the URL allowlist check must
                # not be bypassable via a 30x to an internal address.
                with _OPENER.open(req, timeout=45) as resp:
                    cr = resp.headers.get("Content-Range")
                    if cr and "/" in cr:
                        with contextlib.suppress(ValueError):
                            total = int(cr.rsplit("/", 1)[1])
                    if total is None and resp.headers.get("Content-Length"):
                        with contextlib.suppress(ValueError):
                            cl = int(resp.headers["Content-Length"])
                            total = cl + (len(buf) if resp.status == 206 else 0)
                    if total and total > MEDIA_MAX_BYTES:
                        return None, "too_large"
                    cap = MEDIA_MAX_BYTES if resp.status == 200 \
                        else MEDIA_MAX_BYTES - len(buf)
                    chunks, got = [], 0
                    try:
                        while True:
                            chunk = resp.read(65536)
                            if not chunk:
                                break
                            got += len(chunk)
                            if got > cap:
                                return None, "too_large"
                            chunks.append(chunk)
                    except IncompleteRead as exc:
                        if exc.partial:
                            chunks.append(exc.partial)
                    part = b"".join(chunks)
                    buf = (buf + part) if (resp.status == 206 and buf) else part
                    if total is None or len(buf) >= total:
                        break
            except Exception:
                if attempt < 3:      # no point sleeping after the last try
                    self.sleep(2 * (attempt + 1))
        if not buf or (total is not None and len(buf) < total):
            return None, "incomplete"
        return buf, None

    # ---- background media download --------------------------------------- #
    def _state_batch_files(self):
        files = []
        if self.cfg.processing_file.exists():
            files.append(self.cfg.processing_file)
        files.extend(self._queued_batches())
        return files

    def _next_pending_media(self):
        for batch_file in self._state_batch_files():
            for m in read_json(batch_file, {}).get("msgs") or []:
                if isinstance(m, dict) and m.get("media_status") == "pending" \
                        and m.get("_media_item") is not None:
                    return m
        return None

    def _apply_media_result(self, media_id, path, err):
        """Write a download outcome into whichever batch file currently
        holds the entry (it may have merged queue -> processing meanwhile).
        Returns True if found."""
        with file_lock(self.cfg.state_lock_file):
            for batch_file in self._state_batch_files():
                data = read_json(batch_file, {})
                msgs = data.get("msgs") or []
                for m in msgs:
                    if isinstance(m, dict) and m.get("_media_id") == media_id \
                            and m.get("media_status") == "pending":
                        if path:
                            m["media_status"] = "ready"
                            m["media_path"] = str(path)
                        else:
                            m["media_status"] = "failed"
                            m["media_error"] = err or "download_failed"
                        for k in ("_media_id", "_media_kind", "_media_item"):
                            m.pop(k, None)
                        data["msgs"] = msgs
                        atomic_write_json(batch_file, data)
                        return True
        return False

    def resolve_pending_media(self):
        """Download every pending media entry in processing/queue and
        record ready/failed in place. Serialized by a lock file so the
        daemon thread, a fetch-media subprocess and a worker's wait-media
        never download the same file twice; later callers just see the
        finished status. Safe to call anytime (crash recovery included):
        pending entries survive restarts in the batch files."""
        resolved = 0
        with file_lock(self.cfg.data_dir / "media_download.lock"):
            while True:
                entry = self._next_pending_media()
                if entry is None:
                    return resolved
                path, err = self.download_media(entry["_media_item"],
                                                entry["_media_kind"])
                self._apply_media_result(entry["_media_id"], path, err)
                resolved += 1
                self.log.event("media_downloaded" if path else "media_failed",
                               kind=entry.get("kind"))

    def _kick_media_download(self, msgs=None):
        """Start background downloads if any entry is pending."""
        if msgs is not None and not any(
                isinstance(m, dict) and m.get("media_status") == "pending"
                for m in msgs):
            return
        try:
            if self.media_spawner is not None:
                self.media_spawner()
            else:
                self._spawn_fetch_media_subprocess()
        except Exception:
            pass          # worker wait-media still resolves synchronously

    def _spawn_fetch_media_subprocess(self):
        env = dict(os.environ)
        env["WECHAT_MUSE_DATA_DIR"] = str(self.cfg.data_dir)
        env["WECHAT_MUSE_STATE_DIR"] = str(self.cfg.state_dir)
        subprocess.Popen(
            [sys.executable, str(Path(__file__).resolve()), "fetch-media"],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, start_new_session=True, env=env)

    def wait_media(self, timeout_secs=240):
        """Worker: block until the claimed batch has no pending media,
        resolving downloads here if the background path has not (the
        download lock makes this wait for an in-flight daemon download
        instead of duplicating it). Prints sanitized msgs JSON."""
        deadline = time.time() + timeout_secs
        while True:
            batch = read_json(self.cfg.processing_file, {"msgs": []})
            msgs = batch.get("msgs") or []
            if not any(isinstance(m, dict)
                       and m.get("media_status") == "pending" for m in msgs):
                public, _ = public_msgs(msgs, max_chars=1 << 30)
                print(json.dumps({"msgs": public,
                                  "claimed_at": batch.get("claimed_at")},
                                 ensure_ascii=False))
                return 0
            if time.time() >= deadline:
                public, _ = public_msgs(msgs, max_chars=1 << 30)
                print(json.dumps({"status": "timeout", "msgs": public},
                                 ensure_ascii=False))
                return 1
            self.resolve_pending_media()
            self.sleep(0.2)

    def upload_media(self, to_uid, data: bytes, kind_id, token):
        key = os.urandom(16)
        filekey = secrets.token_hex(16)
        ciphertext = aes_ecb_encrypt(data, key)
        body = {
            "filekey": filekey,
            "media_type": UPLOAD_TYPE[kind_id],
            "to_user_id": to_uid,
            "rawsize": len(data),
            "rawfilemd5": hashlib.md5(data).hexdigest(),
            "filesize": len(ciphertext),
            "aeskey": key.hex(),
            "no_need_thumb": True,
            "base_info": self.base_info(),
        }
        resp = self.api("POST", "ilink/bot/getuploadurl", body,
                        token=token, timeout=20, retries=2)
        if not isinstance(resp, dict):
            raise RuntimeError("getuploadurl bad response")
        upload_param, full_url = resp.get("upload_param"), resp.get("upload_full_url")
        if not upload_param and not full_url:
            raise RuntimeError("getuploadurl failed")
        if full_url and not valid_https_url(
                full_url, ("weixin.qq.com", "wx.qq.com", "qpic.cn")):
            raise RuntimeError("upload_full_url rejected")
        url = full_url or (f"{CDN_BASE}/upload?encrypted_query_param="
                           f"{quote(upload_param, safe='')}&filekey={filekey}")
        req = urllib.request.Request(
            url, data=ciphertext, method="POST",
            headers={"Content-Type": "application/octet-stream"})
        with _OPENER.open(req, timeout=120) as r:
            download_param = r.headers.get("x-encrypted-param")
        if not download_param:
            raise RuntimeError("CDN upload missing x-encrypted-param")
        return {
            "media": {"encrypt_query_param": download_param,
                      "aes_key": base64.b64encode(
                          key.hex().encode("ascii")).decode("ascii"),
                      "encrypt_type": 1},
            "md5": body["rawfilemd5"],
            "rawsize": len(data),
            "cipher_size": len(ciphertext),
        }

    @staticmethod
    def media_item(path, uploaded, kind_id):
        if kind_id == 2:
            return {"type": 2, "image_item": {
                "media": uploaded["media"], "mid_size": uploaded["cipher_size"]}}
        if kind_id == 5:
            return {"type": 5, "video_item": {
                "media": uploaded["media"], "video_size": uploaded["cipher_size"]}}
        return {"type": 4, "file_item": {
            "media": uploaded["media"],
            "file_name": os.path.basename(path),
            "md5": uploaded["md5"],
            "len": str(uploaded["rawsize"]),
        }}

    # ---- send (idempotent) ------------------------------------------------------ #
    def ledger_begin(self, key):
        """Return (client_id, already_sent). Same key reuses the same client_id."""
        if not key:
            return f"wb-{secrets.token_hex(16)}", False
        now = int(time.time())
        with file_lock(self.cfg.data_dir / "send_ledger.lock"):
            book = {k: v for k, v in read_json(self.cfg.ledger_file, {}).items()
                    if isinstance(v, dict)
                    and now - int(v.get("at", 0)) < LEDGER_TTL}
            entry = book.get(key)
            if entry and entry.get("status") == "sent":
                return entry.get("client_id"), True
            if entry and entry.get("client_id"):
                return entry["client_id"], False
            cid = f"wb-{secrets.token_hex(16)}"
            book[key] = {"client_id": cid, "at": now, "status": "intent"}
            atomic_write_json(self.cfg.ledger_file, book)
            return cid, False

    def ledger_already_sent(self, key):
        """Read-only check so a duplicate media send can skip the CDN
        upload entirely. do_send's ledger_begin remains the authority;
        a concurrent first send may still upload twice, never send twice."""
        if not key:
            return False
        with file_lock(self.cfg.data_dir / "send_ledger.lock"):
            entry = read_json(self.cfg.ledger_file, {}).get(key) or {}
            return entry.get("status") == "sent"

    def ledger_mark_sent(self, key, client_id):
        if not key:
            return
        with file_lock(self.cfg.data_dir / "send_ledger.lock"):
            book = read_json(self.cfg.ledger_file, {})
            book[key] = {"client_id": client_id, "at": int(time.time()),
                         "status": "sent"}
            atomic_write_json(self.cfg.ledger_file, book)

    def send_item(self, to_uid, ctx, item, token, client_id):
        msg = {"from_user_id": "", "to_user_id": to_uid, "client_id": client_id,
               "message_type": 2, "message_state": 2, "item_list": [item]}
        if ctx:
            msg["context_token"] = ctx
        return self.api("POST", "ilink/bot/sendmessage",
                        {"msg": msg, "base_info": self.base_info()},
                        token=token, timeout=40, retries=1)

    def do_send(self, to_uid, ctx, item, proactive=False, key=None,
                quiet=False):
        def emit(line):
            if not quiet:
                print(line)
        token = self.token()
        if not token:
            emit("NO_TOKEN")
            return 1
        if proactive:
            ctx = (self.contacts().get(to_uid) or {}).get("context_token")
            if not ctx:
                emit("NO_CONTEXT_TOKEN")
                return 1
        client_id, already = self.ledger_begin(key)
        if already:
            self.log.event("send_already_sent", kind=item.get("type"))
            emit("SEND_ALREADY_SENT")
            return 0
        try:
            resp = self.send_item(to_uid, ctx, item, token, client_id)
        except Exception as exc:
            self.log.event("send_error", error=type(exc).__name__)
            emit(f"SEND_ERROR:{type(exc).__name__}")
            return 1
        if isinstance(resp, dict) and resp.get("code") == -14:
            emit(self.token_status())
            return 2
        # Proactive sends sometimes need a retry without the context token.
        if proactive and isinstance(resp, dict) and not resp.get("message_id") \
                and (resp.get("ret") == -2
                     or "prepare failed" in str(resp.get("errmsg", ""))
                     or resp.get("code", 0) == 0):
            try:
                resp = self.send_item(to_uid, None, item, token, client_id)
            except Exception as exc:
                self.log.event("send_error", error=type(exc).__name__)
                emit(f"SEND_ERROR:{type(exc).__name__}")
                return 1
            if isinstance(resp, dict) and resp.get("code") == -14:
                emit(self.token_status())
                return 2
        if not isinstance(resp, dict) or resp.get("code", 0) != 0 \
                or not resp.get("message_id"):
            self.log.event("send_failed", code=(resp or {}).get("code")
                           if isinstance(resp, dict) else None)
            emit("SEND_FAILED")
            return 1
        self.clear_token_stale()
        self.ledger_mark_sent(key, client_id)
        self.log.event("send_ok", kind=item.get("type"), proactive=proactive)
        emit("PROACTIVE_OK" if proactive else "SEND_OK")
        return 0

    def cmd_send_text(self, to_uid, ctx, text, proactive=False, key=None,
                      quiet=False):
        if text == "-":
            text = sys.stdin.read()
        if not text or not text.strip():
            if not quiet:
                print("SEND_TEXT_INVALID")
            return 1
        return self.do_send(to_uid, ctx,
                            {"type": 1, "text_item": {"text": text}},
                            proactive=proactive, key=key, quiet=quiet)

    def cmd_send_media(self, to_uid, ctx, path, kind_id, proactive=False,
                       key=None, quiet=False):
        if self.ledger_already_sent(key):
            self.log.event("send_already_sent", kind=kind_id)
            if not quiet:
                print("SEND_ALREADY_SENT")
            return 0
        token = self.token()
        if not token:
            if not quiet:
                print("NO_TOKEN")
            return 1
        try:
            if os.path.getsize(path) > MEDIA_MAX_BYTES:
                if not quiet:
                    print("MEDIA_TOO_LARGE")
                return 1
            data = Path(path).read_bytes()
        except OSError as exc:
            if not quiet:
                print(f"MEDIA_READ_ERROR:{type(exc).__name__}")
            return 1
        try:
            uploaded = self.upload_media(to_uid, data, kind_id, token)
            item = self.media_item(path, uploaded, kind_id)
        except Exception as exc:
            self.log.event("upload_error", error=type(exc).__name__)
            if not quiet:
                print(f"UPLOAD_ERROR:{type(exc).__name__}")
            return 1
        return self.do_send(to_uid, ctx, item, proactive=proactive, key=key,
                            quiet=quiet)

    def cmd_typing(self, to_uid, action, quiet=False):
        status = {"start": 1, "stop": 2}.get(action)
        if status is None:
            return 2
        token = self.token()
        if not token:
            return 1
        entry = self.contacts().get(to_uid) or {}
        ctx = entry.get("context_token")
        if not ctx:
            return 1
        now = int(time.time())
        ticket = entry.get("typing_ticket") \
            if now - entry.get("typing_ticket_at", 0) < 540 else None
        try:
            if not ticket:
                resp = self.api("POST", "ilink/bot/getconfig",
                                {"ilink_user_id": to_uid, "context_token": ctx,
                                 "base_info": self.base_info()},
                                token=token, timeout=15)
                ticket = resp.get("typing_ticket")
                if ticket:
                    self.update_contacts({to_uid: {
                        "typing_ticket": ticket, "typing_ticket_at": now}})
            if not ticket:
                return 1
            self.api("POST", "ilink/bot/sendtyping",
                     {"ilink_user_id": to_uid, "typing_ticket": ticket,
                      "status": status, "base_info": self.base_info()},
                     token=token, timeout=15)
            if not quiet:
                print("TYPING_OK")
            return 0
        except Exception:
            return 1

    def prune_media(self, max_age_secs=MEDIA_RETENTION_SECS):
        """Delete downloaded media older than the retention window so
        the media directory cannot grow without bound."""
        cutoff = time.time() - max_age_secs
        removed = 0
        for path in self.cfg.media_dir.glob("*"):
            try:
                if path.is_file() and path.stat().st_mtime < cutoff:
                    path.unlink()
                    removed += 1
            except OSError:
                pass
        if removed:
            self.log.event("media_pruned", files=removed)
        return removed

    # ---- health ------------------------------------------------------------------ #
    def cmd_health(self, offline=False):
        token, owners = self.token(), self.owner_ids()
        health = read_json(self.cfg.health_file, {})
        print(f"auth: {'ok' if token else 'NO_TOKEN'}")
        print(f"owners: {len(owners)}")
        if health.get("last_poll_at"):
            age = int(time.time()) - int(health["last_poll_at"])
            print(f"last_poll: {age}s ago ok={health.get('last_poll_ok')} "
                  f"errors={health.get('consecutive_errors', 0)} "
                  f"last_error={health.get('last_error_type')}")
        else:
            print("last_poll: never")
        queued = len(list(self.cfg.queue_dir.glob("*.json")))
        print(f"queue: {queued} batch(es), "
              f"processing: {'yes' if self.cfg.processing_file.exists() else 'no'}")
        if token and not offline and owners:
            owner = sorted(owners)[0]
            ctx = (self.contacts().get(owner) or {}).get("context_token")
            if ctx:
                try:
                    resp = self.api("POST", "ilink/bot/getconfig",
                                    {"ilink_user_id": owner, "context_token": ctx,
                                     "base_info": self.base_info()},
                                    token=token, timeout=12)
                    probe = resp.get('typing_ticket') if isinstance(resp, dict) else None
                    code = resp.get('code', 'unknown') if isinstance(resp, dict) else 'bad response'
                    print(f"probe: {'ok' if probe else code}")
                except Exception as exc:
                    print(f"probe: error ({type(exc).__name__})")
        token_dead = health.get("last_poll_ok") is False \
            and health.get("last_error_type") == "token_-14"
        ok = bool(token and owners) and not token_dead
        print("verdict:", "OK" if ok else "BAD")
        return 0 if ok else 2

    # ---- queue / claim state machine (single-wake) -------------------------------- #
    def _queued_batches(self):
        return sorted(self.cfg.queue_dir.glob("*.json"))

    def _enqueue(self, msgs):
        name = f"{int(time.time() * 1000)}-{secrets.token_hex(4)}.json"
        atomic_write_json(self.cfg.queue_dir / name,
                          {"msgs": msgs, "queued_at": int(time.time())})

    def _processing_age(self):
        try:
            return time.time() - self.cfg.processing_file.stat().st_mtime
        except OSError:
            return None

    def _claim_locked(self):
        """Merge every queued batch into processing.json. Caller holds the lock.
        Returns merged msgs, or [] if there is nothing to claim / a fresh
        processing batch already exists."""
        age = self._processing_age()
        if age is not None:
            if age < PROCESSING_STALE_SECS:
                return []                      # worker already owns a batch
            # Stale claim: put it back at the head of the queue and re-claim.
            stale = read_json(self.cfg.processing_file, {})
            if stale.get("msgs"):
                atomic_write_json(
                    self.cfg.queue_dir / "0000000000000-requeued.json", stale)
            with contextlib.suppress(OSError):
                self.cfg.processing_file.unlink()
            self.log.event("processing_requeued")
        msgs, seen_ids = [], set()
        for batch_file in self._queued_batches():
            for m in read_json(batch_file, {}).get("msgs") or []:
                # A crash between enqueue and cursor commit redelivers
                # the same message; claim must not duplicate it.
                mid = m.get("message_id") if isinstance(m, dict) else None
                if mid is not None:
                    if mid in seen_ids:
                        continue
                    seen_ids.add(mid)
                msgs.append(m)
        if not msgs:
            for batch_file in self._queued_batches():
                with contextlib.suppress(OSError):
                    batch_file.unlink()
            return []
        atomic_write_json(self.cfg.processing_file,
                          {"msgs": msgs, "claimed_at": int(time.time())})
        for batch_file in self._queued_batches():
            with contextlib.suppress(OSError):
                batch_file.unlink()
        self.log.event("batch_claimed", msgs=len(msgs))
        return msgs

    def _merge_queue_locked(self):
        """Caller holds the state lock. Fold queued burst messages into the
        claimed batch. Returns (all_msgs, newly_added_msgs)."""
        batch = read_json(self.cfg.processing_file, {})
        msgs = list(batch.get("msgs") or [])
        extra = []
        for batch_file in self._queued_batches():
            extra.extend(read_json(batch_file, {}).get("msgs") or [])
        added = []
        if extra:
            seen_ids = {m.get("message_id") for m in msgs}
            added = [m for m in extra if m.get("message_id") not in seen_ids]
            if added:
                msgs.extend(added)
                batch["msgs"] = msgs
                atomic_write_json(self.cfg.processing_file, batch)
            for batch_file in self._queued_batches():
                with contextlib.suppress(OSError):
                    batch_file.unlink()
            if added:
                self.log.event("queue_merged", added=len(added),
                               total=len(msgs))
        return msgs, added

    def _batch_sender(self, msgs):
        """(uid, context_token) for a claimed batch: first sender, with the
        freshest context_token among their messages (contacts fallback)."""
        uid = msgs[0].get("from_user_id")
        ctx = None
        for m in msgs:
            if m.get("from_user_id") == uid and m.get("context_token"):
                ctx = m["context_token"]
        if not ctx:
            ctx = (self.contacts().get(uid) or {}).get("context_token")
        return uid, ctx

    def reply(self, text=None, media_path=None, kind_id=None, force=False):
        """Worker shortcut: one call instead of merge-queue + send +
        typing stop + finish. Prints one JSON line; returns exit code.

        - Queue has burst messages that arrived while composing (and not
          force): merge them into the batch, send nothing, print
          {"status": "new_messages", "msgs": [...sanitized...],
           "truncated": bool, "count": total}. Worker revises and calls
          reply again (bounded rounds, then --force).
        - Queue empty (or force): send to the batch's sender using the
          batch's context_token and first message_id as idempotency key,
          then typing stop + finish. Prints {"status": "sent", ...}.
          With force, anything still queued stays queued for the next wake.
        - Send failure: typing stop is attempted, but the batch is KEPT
          (touched) instead of finished, so nothing is lost: the stale-claim
          requeue wakes a worker again after PROCESSING_STALE_SECS and the
          idempotency ledger makes the retry safe. Prints
          {"status": "send_failed", "code": rc}. Worker must not retry
          immediately; it reports the failure and ends."""
        # Validate before touching the queue so a bad reply body cannot
        # consume a merge round.
        if media_path is not None:
            try:
                if os.path.getsize(media_path) > MEDIA_MAX_BYTES:
                    print(json.dumps({"status": "invalid",
                                      "error": "MEDIA_TOO_LARGE"}))
                    return 2
            except OSError as exc:
                print(json.dumps({"status": "invalid",
                                  "error": f"MEDIA_READ_ERROR:"
                                           f"{type(exc).__name__}"}))
                return 2
        elif not text or not text.strip():
            print(json.dumps({"status": "invalid",
                              "error": "SEND_TEXT_INVALID"}))
            return 2
        with file_lock(self.cfg.state_lock_file):
            batch = read_json(self.cfg.processing_file, {})
            msgs = list(batch.get("msgs") or [])
            if not msgs:
                with contextlib.suppress(OSError):
                    self.cfg.processing_file.unlink()
                print(json.dumps({"status": "no_processing"}))
                return 2
            if not force:
                msgs, added = self._merge_queue_locked()
                if added:
                    # Keep the claim fresh while the worker revises.
                    with contextlib.suppress(OSError):
                        os.utime(self.cfg.processing_file)
                    public, truncated = public_msgs(added)
                    self.log.event("reply_deferred_new_messages",
                                   added=len(added), total=len(msgs))
                    print(json.dumps(
                        {"status": "new_messages", "msgs": public,
                         "truncated": truncated, "count": len(msgs)},
                        ensure_ascii=False))
                    return 0
            # Refresh claim age so a slow send is not requeued mid-flight.
            with contextlib.suppress(OSError):
                os.utime(self.cfg.processing_file)
        first = msgs[0]
        claimed_at = batch.get("claimed_at")
        uid, ctx = self._batch_sender(msgs)
        key = str(first["message_id"]) if first.get("message_id") else None
        if media_path is not None:
            rc = self.cmd_send_media(uid, ctx, media_path, kind_id,
                                     key=key, quiet=True)
        else:
            rc = self.cmd_send_text(uid, ctx, text, key=key, quiet=True)
        self._typing_stop_async(uid)
        if rc != 0:
            # Keep the batch: stale requeue + idempotency ledger retry it
            # later; finishing here would silently drop the user's message.
            with contextlib.suppress(OSError):
                os.utime(self.cfg.processing_file)
            queued = len(self._queued_batches())
            self.log.event("reply_send_failed", code=rc,
                           queued_batches=queued)
            print(json.dumps({"status": "send_failed", "code": rc,
                              "queued_batches": queued}))
            return 1
        queued = self.finish(expected_claimed_at=claimed_at)
        self.log.event("reply_sent", msgs=len(msgs), queued_batches=queued)
        print(json.dumps({"status": "sent", "count": len(msgs),
                          "queued_batches": queued}))
        return 0

    def finish(self, expected_claimed_at=None):
        with file_lock(self.cfg.state_lock_file):
            if expected_claimed_at is not None:
                current = read_json(self.cfg.processing_file, {})
                if current.get("claimed_at") != expected_claimed_at:
                    # A newer batch was claimed meanwhile (stale requeue);
                    # deleting it would lose those messages.
                    return len(self._queued_batches())
            with contextlib.suppress(OSError):
                self.cfg.processing_file.unlink()
            remaining = len(self._queued_batches())
        self.log.event("batch_finished", queued_batches=remaining)
        return remaining

    def _wake_decision(self, claimed):
        """Wake decision carrying the sanitized batch, so the worker can
        start composing immediately without a show-processing round-trip.
        context_token never leaves the state directory."""
        public, truncated = public_msgs(claimed)
        return {"action": "wake", "reason": "new_wechat_messages",
                "count": len(claimed), "msgs": public,
                "truncated": truncated,
                "processing_file": str(self.cfg.processing_file)}

    # ---- daemon coordination --------------------------------------------------- #
    def daemon_heartbeat_age(self):
        try:
            return time.time() - self.cfg.daemon_heartbeat_file.stat().st_mtime
        except OSError:
            return None

    def daemon_fresh(self, max_age=30):
        age = self.daemon_heartbeat_age()
        return age is not None and age < max_age

    def _consume_wake_file(self):
        """Atomically take the daemon's pending wake decision, if any."""
        tmp = self.cfg.wake_file.with_name(
            f"wake.consumed-{os.getpid()}-{secrets.token_hex(3)}")
        try:
            os.replace(self.cfg.wake_file, tmp)
        except OSError:
            return None
        try:
            decision = read_json(tmp, {})
        finally:
            with contextlib.suppress(OSError):
                tmp.unlink()
        if decision.get("action") == "wake":
            return decision
        return None

    @contextlib.contextmanager
    def _poller_lock(self):
        """Non-blocking single-poller lock. Yields True if acquired.
        The daemon holds it for its whole life; the direct hook fallback
        holds it for one poll, so the two can never poll the same token
        (and steal each other's cursor) at the same time."""
        fd = os.open(self.cfg.poller_lock_file, os.O_CREAT | os.O_RDWR, 0o600)
        acquired = False
        try:
            if fcntl is not None:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    acquired = True
                except OSError:
                    acquired = False
            else:                                    # pragma: no cover
                acquired = True
            yield acquired
        finally:
            if acquired and fcntl is not None:
                with contextlib.suppress(OSError):
                    fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def hook_cycle(self):
        """One hook poll+claim cycle. Returns a decision dict for watch.sh:
        {action: wake|silent, reason, count?, msgs?, truncated?}. A wake is emitted only after a
        batch has been atomically claimed, which is what prevents double wakes.
        When the daemon is alive it owns polling: this only consumes its
        wake decisions / leftover queue and never polls."""
        wake = self._consume_wake_file()
        if wake:
            return wake
        # 1) Leftover queue from a previous cycle (e.g. arrived while a worker
        #    was busy and past its merge point): claim and wake immediately,
        #    without a network round-trip.
        with file_lock(self.cfg.state_lock_file):
            claimed = self._claim_locked()
        if claimed:
            return self._claimed_decision(claimed)
        if self.daemon_fresh():
            return {"action": "silent", "reason": "daemon active"}
        with self._poller_lock() as acquired:
            if not acquired:
                return {"action": "silent", "reason": "another poller active"}
            return self._hook_poll_cycle()

    def _hook_poll_cycle(self):
        # 2) Poll the server (transient errors retried inside poll_once).
        result = self.poll_once()
        if isinstance(result, str):
            if result in ("NO_TOKEN", "TOKEN_EXPIRED"):
                return self._expired_decision(result)
            return {"action": "silent", "reason": result.lower()}
        msgs, commit = result
        with contextlib.suppress(OSError):
            self.cfg.expired_flag_file.unlink()
        if not msgs:
            self.commit(commit)
            return {"action": "silent", "reason": "no new messages"}
        # 3) Enqueue, advance the cursor, then claim if no worker is busy.
        #    If a worker is busy the batch stays queued for its merge step
        #    (or the next cycle) and we stay silent: exactly one wake total.
        with file_lock(self.cfg.state_lock_file):
            self._enqueue(msgs)
            self.commit(commit)
            claimed = self._claim_locked()
        if claimed:
            return self._claimed_decision(claimed)
        self._kick_media_download(msgs)
        self.log.event("queued_while_busy", msgs=len(msgs))
        return {"action": "silent", "reason": "queued while worker busy"}

    def _expired_decision(self, status):
        now = int(time.time())
        try:
            last = int(self.cfg.expired_flag_file.read_text().strip() or 0)
        except Exception:
            last = 0
        if now - last >= TOKEN_REMIND_INTERVAL:
            tmp = self.cfg.expired_flag_file.with_name(
                f"token-expired-notified.tmp-{os.getpid()}")
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "wb") as fh:
                fh.write(str(now).encode())
            os.replace(tmp, self.cfg.expired_flag_file)
            self.log.event("token_expired_wake", status=status)
            return {"action": "wake", "reason": "token_expired", "count": 0}
        return {"action": "silent", "reason": "token expired (throttled)"}

    def _claimed_decision(self, claimed):
        """A batch was just claimed: fire typing-start asynchronously and
        wake the worker."""
        self._kick_media_download(claimed)
        self._typing_start_async(claimed[0])
        self.log.event("wake", msgs=len(claimed))
        return self._wake_decision(claimed)

    def _typing_start_async(self, first_msg):
        """Fire typing-start in a detached subprocess: the wake decision
        must neither wait for the two typing API calls nor risk stray
        stdout (the TYPING_OK bug). Failures are silent; typing is purely
        cosmetic. The context_token is taken from the claimed batch and
        handed over via contacts.json, never via argv/logs/payload."""
        uid = (first_msg or {}).get("from_user_id")
        if not uid:
            return
        ctx = (first_msg or {}).get("context_token")
        if ctx:
            with contextlib.suppress(Exception):
                self.update_contacts(
                    {uid: {"context_token": ctx,
                           "updated_at": int(time.time())}})
        try:
            if self.typing_spawner is not None:
                self.typing_spawner(uid)
            else:
                self._spawn_typing_subprocess(uid)
        except Exception:
            pass

    def _typing_stop_async(self, uid):
        """Typing stop is cosmetic and the reply is already sent (or
        failed); never let its API calls delay batch release."""
        if not uid:
            return
        try:
            if self.typing_stop_spawner is not None:
                self.typing_stop_spawner(uid)
            else:
                self._spawn_typing_subprocess(uid, "stop")
        except Exception:
            pass

    def _spawn_typing_subprocess(self, uid, action="start"):
        env = dict(os.environ)
        env["WECHAT_MUSE_DATA_DIR"] = str(self.cfg.data_dir)
        env["WECHAT_MUSE_STATE_DIR"] = str(self.cfg.state_dir)
        # stdin/stdout/stderr all DEVNULL: watch.sh captures hook-cycle
        # stdout via $(...), which would otherwise block until this child
        # exits and could be polluted by its output. start_new_session +
        # close_fds (default) keep it from holding the hook flock.
        subprocess.Popen(
            [sys.executable, str(Path(__file__).resolve()),
             "typing", uid, action, "--quiet"],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, start_new_session=True, env=env)


# --------------------------------------------------------------------------- #
# Resident daemon + hook supervision
# --------------------------------------------------------------------------- #

DAEMON_HEARTBEAT_STALE = 30     # seconds before the hook respawns the daemon


def spawn_daemon(config):
    """Start the daemon detached, inheriting this process's environment
    (proxy settings included; they are never written to disk)."""
    log_fd = os.open(config.daemon_log_file,
                     os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        env = dict(os.environ)
        env["WECHAT_MUSE_DATA_DIR"] = str(config.data_dir)
        env["WECHAT_MUSE_STATE_DIR"] = str(config.state_dir)
        subprocess.Popen(
            [sys.executable, str(Path(__file__).resolve()), "daemon"],
            stdin=subprocess.DEVNULL, stdout=log_fd, stderr=log_fd,
            start_new_session=True, env=env)
    finally:
        os.close(log_fd)


class Daemon:
    """Resident poller. Holds the poller flock for life (singleton),
    long-polls on one keep-alive connection, sends on a second, serves
    worker API calls over a unix socket, and leaves wake decisions in
    wake.json for the hook's hook-wait to consume. All queue/claim/
    ledger semantics are the existing state machine's; a crash loses
    nothing because cursor+seen are committed with enqueue and claimed
    batches requeue after PROCESSING_STALE_SECS."""

    def __init__(self, config=None):
        self.cfg = config or Config()
        self.log = Logger(self.cfg.log_file)
        self.poll_transport = KeepAliveTransport()
        self.send_transport = KeepAliveTransport()
        self.send_bridge = Bridge(self.cfg, transport=self.send_transport,
                                  typing_spawner=self._typing_thread,
                                  media_spawner=self._media_thread)
        self.bridge = Bridge(self.cfg, transport=self.poll_transport,
                             typing_spawner=self._typing_thread,
                             media_spawner=self._media_thread)
        self._last_prune = 0.0
        self._stop = threading.Event()
        self._started = int(time.time())

    def _media_thread(self):
        threading.Thread(target=self._resolve_media_quietly,
                         daemon=True).start()

    def _resolve_media_quietly(self):
        with contextlib.suppress(Exception):
            self.bridge.resolve_pending_media()

    def _typing_thread(self, uid):
        threading.Thread(target=self.send_bridge.cmd_typing,
                         args=(uid, "start"), kwargs={"quiet": True},
                         daemon=True).start()

    def _heartbeat(self):
        atomic_write_json(self.cfg.daemon_heartbeat_file, {
            "pid": os.getpid(), "started_at": self._started,
            "at": int(time.time()),
            "poll_connects": self.poll_transport.connects,
            "send_connects": self.send_transport.connects,
            "send_idle_secs": (None if self.send_transport.idle_seconds()
                               is None else
                               round(self.send_transport.idle_seconds(), 1))})

    def _heartbeat_loop(self):
        while not self._stop.wait(5):
            with contextlib.suppress(Exception):
                self._heartbeat()
            with contextlib.suppress(Exception):
                self._maybe_prune()

    def _maybe_prune(self, interval_secs=86400):
        """Daily housekeeping while resident: old media, oversized
        daemon.log/hook.err (bridge.log rotates itself in Logger)."""
        now = time.time()
        if now - self._last_prune < interval_secs:
            return
        self._last_prune = now
        self.bridge.prune_media()
        for path in (self.cfg.daemon_log_file,
                     self.cfg.data_dir / "hook.err"):
            with contextlib.suppress(OSError):
                if path.stat().st_size > LOG_MAX_BYTES:
                    os.replace(path, path.with_name(path.name + ".1"))

    def _send_keepalive_once(self):
        """Keep the send connection warm. The poll connection is busy
        long-polling, but the send connection sits idle between replies
        and the server/proxy silently drops it; the next send then pays
        a failed attempt + reconnect (~3s observed live).
        Probe with getconfig (already used by health/typing, no
        user-visible effect) once idle past the threshold; a failed
        probe drops the connection inside the transport, so the next
        probe reconnects. Returns True if a probe/warm ran."""
        idle = self.send_transport.idle_seconds()
        if idle is not None and idle < SEND_KEEPALIVE_IDLE_SECS:
            return False
        token = self.bridge.token()
        owners = sorted(self.bridge.owner_ids())
        ctx = None
        if owners:
            ctx = (self.bridge.contacts().get(owners[0]) or {}) \
                .get("context_token")
        if not token or not owners or not ctx:
            self.send_transport.warm(timeout=10)
            return True
        self.send_transport(
            "POST", "ilink/bot/getconfig",
            body={"ilink_user_id": owners[0], "context_token": ctx,
                  "base_info": self.bridge.base_info()},
            token=token, timeout=10)
        return True

    def _keepalive_loop(self):
        last_fail_log = 0.0
        while not self._stop.is_set():
            try:
                self._send_keepalive_once()
            except Exception as exc:
                # Silent reconnect happens on the next cycle; log at
                # most once per 10 minutes to avoid spam while offline.
                if time.time() - last_fail_log > 600:
                    last_fail_log = time.time()
                    self.log.event("send_keepalive_failed",
                                   error=type(exc).__name__)
            self._stop.wait(SEND_KEEPALIVE_CHECK_SECS)

    def _serve_socket(self):
        with contextlib.suppress(OSError):
            self.cfg.daemon_socket.unlink()
        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        srv.bind(str(self.cfg.daemon_socket))
        os.chmod(self.cfg.daemon_socket, 0o600)
        srv.listen(16)
        srv.settimeout(1.0)
        while not self._stop.is_set():
            try:
                conn, _ = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle_client, args=(conn,),
                             daemon=True).start()
        srv.close()
        with contextlib.suppress(OSError):
            self.cfg.daemon_socket.unlink()

    def _handle_client(self, conn):
        try:
            conn.settimeout(70)
            buf = b""
            while b"\n" not in buf and len(buf) < 4 * 1024 * 1024:
                chunk = conn.recv(65536)
                if not chunk:
                    return
                buf += chunk
            req = json.loads(buf.split(b"\n", 1)[0].decode())
            if req.get("op") == "ping":
                resp = {"ok": True, "result": {"pid": os.getpid()}}
            elif req.get("op") == "api" and not str(
                    req.get("path", "")).split("?")[0].endswith("getupdates"):
                token = self.bridge.token() if req.get("auth") else None
                try:
                    result = self.send_transport(
                        req.get("method", "POST"), req["path"],
                        body=req.get("body"), token=token,
                        timeout=min(max(float(req.get("timeout", 40)), 1), 60))
                    resp = {"ok": True, "result": result}
                except Exception as exc:
                    resp = {"ok": False, "error_type": type(exc).__name__}
            else:
                resp = {"ok": False, "error_type": "bad_op"}
            conn.sendall((json.dumps(resp) + "\n").encode())
        except Exception:
            pass
        finally:
            with contextlib.suppress(OSError):
                conn.close()

    def _handle_claimed(self, claimed):
        decision = self.bridge._claimed_decision(claimed)
        if decision.get("action") == "wake":
            atomic_write_json(self.cfg.wake_file, decision)
        return decision

    def _claim_and_handle(self):
        with file_lock(self.cfg.state_lock_file):
            claimed = self.bridge._claim_locked()
        if claimed:
            self._handle_claimed(claimed)
            return True
        return False

    def _daemon_iteration(self):
        if self.cfg.no_daemon_file.exists():
            self.log.event("daemon_kill_switch_stop")
            self._stop.set(); return
        result = self.bridge.poll_once()
        if isinstance(result, str):
            if result in ("NO_TOKEN", "TOKEN_EXPIRED"):
                decision = self.bridge._expired_decision(result)
                if decision.get("action") == "wake":
                    atomic_write_json(self.cfg.wake_file, decision)
                self._stop.wait(5)
            elif result == "TOKEN_STALE":
                self._stop.wait(2)
            else:                    # POLL_ERROR: brief pause
                self._stop.wait(1)
            return
        msgs, commit = result
        with contextlib.suppress(OSError):
            self.cfg.expired_flag_file.unlink()
        if not msgs:
            self.bridge.commit(commit)
            # A worker may have finished while we polled, leaving
            # a queued burst claimable now.
            self._claim_and_handle()
            return
        with file_lock(self.cfg.state_lock_file):
            self.bridge._enqueue(msgs)
            self.bridge.commit(commit)
            claimed = self.bridge._claim_locked()
        if claimed:
            self._handle_claimed(claimed)
        else:
            self.bridge._kick_media_download(msgs)
            self.log.event("queued_while_busy", msgs=len(msgs))

    def run(self):
        # Singleton: hold the poller flock for life.
        lock_fd = os.open(self.cfg.poller_lock_file,
                          os.O_CREAT | os.O_RDWR, 0o600)
        if fcntl is not None:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                self.log.event("daemon_already_running")
                os.close(lock_fd)
                return 0
        if self.cfg.no_daemon_file.exists():
            self.log.event("daemon_disabled_by_kill_switch")
            os.close(lock_fd)
            return 0
        signal.signal(signal.SIGTERM, lambda *_: self._stop.set())
        signal.signal(signal.SIGINT, lambda *_: self._stop.set())
        threading.Thread(target=self._serve_socket, daemon=True).start()
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()
        threading.Thread(target=self._keepalive_loop, daemon=True).start()
        self._heartbeat()
        self.log.event("daemon_started", pid=os.getpid())
        try:
            with contextlib.suppress(Exception):
                self.bridge.prune_media()
            self._last_prune = time.time()
            self._media_thread()       # crash recovery for pending media
            self._claim_and_handle()
            while not self._stop.is_set():
                try:
                    self._daemon_iteration()
                except Exception as exc:
                    # A bad payload / disk hiccup must not kill the
                    # resident poller; log type only and keep going.
                    self.log.event("daemon_iteration_error",
                                   error=type(exc).__name__)
                    self._stop.wait(1)
        finally:
            self._stop.set()
            self.poll_transport.close()
            self.send_transport.close()
            with contextlib.suppress(OSError):
                self.cfg.daemon_socket.unlink()
            self.log.event("daemon_stopped", pid=os.getpid())
            os.close(lock_fd)
        return 0


def hook_wait(bridge, seconds=165):
    """Hook entry point: block until the daemon leaves a wake decision
    (near-instant), respawning the daemon if its heartbeat is stale.
    Falls back to one direct hook_cycle poll if the daemon cannot run,
    so messages are never dependent on the daemon being healthy.
    Returns a decision dict for watch.sh."""
    deadline = time.time() + seconds
    last_spawn = 0.0
    last_claim_check = 0.0
    spawn_attempts = 0
    while True:
        wake = bridge._consume_wake_file()
        if wake:
            return wake
        now = time.time()
        if now - last_claim_check >= 1.0:
            last_claim_check = now
            with file_lock(bridge.cfg.state_lock_file):
                claimed = bridge._claim_locked()
            if claimed:
                return bridge._claimed_decision(claimed)
        if bridge.cfg.no_daemon_file.exists():
            return bridge.hook_cycle()
        if not bridge.daemon_fresh(DAEMON_HEARTBEAT_STALE) \
                and now - last_spawn > 10:
            with contextlib.suppress(Exception):
                spawn_daemon(bridge.cfg)
                bridge.log.event("daemon_spawned_by_hook")
            last_spawn = now
            spawn_attempts += 1
        elif not bridge.daemon_fresh(DAEMON_HEARTBEAT_STALE) \
                and spawn_attempts >= 2 and now - last_spawn > 8:
            # Daemon still not up after a spawn attempt: poll directly
            # this cycle (poller flock inside hook_cycle prevents any
            # overlap if the daemon does come up meanwhile).
            return bridge.hook_cycle()
        if now >= deadline:
            return {"action": "silent", "reason": "daemon waiting"}
        time.sleep(0.05)


def daemon_status(config):
    bridge = Bridge(config)
    age = bridge.daemon_heartbeat_age()
    info = read_json(config.daemon_heartbeat_file, {})
    print(f"daemon: {'fresh' if bridge.daemon_fresh() else 'stale/absent'}"
          f" heartbeat_age={None if age is None else int(age)}s"
          f" pid={info.get('pid')}"
          f" poll_connects={info.get('poll_connects')}"
          f" send_connects={info.get('send_connects')}")
    try:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(3)
        sock.connect(str(config.daemon_socket))
        sock.sendall(b'{"op": "ping"}\n')
        resp = json.loads(sock.recv(4096).decode())
        sock.close()
        print(f"socket: ok pid={resp.get('result', {}).get('pid')}")
        return 0
    except Exception as exc:
        print(f"socket: unavailable ({type(exc).__name__})")
        return 1


def daemon_stop(config):
    info = read_json(config.daemon_heartbeat_file, {})
    pid = info.get("pid")
    if not pid:
        print("daemon: no pid recorded")
        return 1
    try:
        cmdline = Path(f"/proc/{int(pid)}/cmdline").read_bytes()
    except OSError:
        print("daemon: not running")
        return 1
    if b"bridge.py" not in cmdline or b"daemon" not in cmdline:
        print("daemon: pid does not look like the bridge daemon; not killing")
        return 1
    os.kill(int(pid), signal.SIGTERM)
    print(f"daemon: SIGTERM sent to {pid}")
    return 0


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #

def _pop_key(args):
    args = list(args)
    if "--key" in args:
        i = args.index("--key")
        if i + 1 >= len(args):
            return None, args, True
        key = args[i + 1]
        del args[i:i + 2]
        return key, args, False
    return None, args, False


def main(argv=None, bridge=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    b = bridge or Bridge()
    if not argv:
        print(__doc__, file=sys.stderr)
        return 2
    cmd, rest = argv[0], argv[1:]
    if cmd == "qrcode":
        return b.cmd_qrcode()
    if cmd == "login" and rest:
        return b.cmd_login(rest[0], int(rest[1]) if len(rest) > 1 else 300)
    if cmd == "bind":
        return b.cmd_bind(int(rest[0]) if rest else 600)
    if cmd == "hook-cycle":
        print(json.dumps(b.hook_cycle(), ensure_ascii=False))
        return 0
    if cmd == "hook-wait":
        secs = int(rest[0]) if rest else 165
        print(json.dumps(hook_wait(b, secs), ensure_ascii=False))
        return 0
    if cmd == "daemon":
        return Daemon(b.cfg).run()
    if cmd == "daemon-status":
        return daemon_status(b.cfg)
    if cmd == "daemon-stop":
        return daemon_stop(b.cfg)
    if cmd == "reply":
        return b.reply(text=sys.stdin.read(), force="--force" in rest)
    reply_media = {"reply-image": 2, "reply-file": 4, "reply-video": 5}
    if cmd in reply_media:
        paths = [a for a in rest if a != "--force"]
        if not paths:
            print(json.dumps({"status": "invalid",
                              "error": "MEDIA_PATH_REQUIRED"}))
            return 2
        return b.reply(media_path=paths[0], kind_id=reply_media[cmd],
                       force="--force" in rest)
    if cmd == "show-processing":
        # Full batch for the worker, but context_token stays on disk:
        # stdout lands in tool logs.
        batch = read_json(b.cfg.processing_file, {"msgs": []})
        public, _ = public_msgs(batch.get("msgs") or [],
                                max_chars=1 << 30)
        print(json.dumps({"msgs": public,
                          "claimed_at": batch.get("claimed_at")},
                         ensure_ascii=False))
        return 0
    if cmd == "fetch-media":
        print(json.dumps({"resolved": b.resolve_pending_media()}))
        return 0
    if cmd == "wait-media":
        return b.wait_media(int(rest[0]) if rest else 240)
    if cmd == "touch-processing":
        with contextlib.suppress(OSError):
            os.utime(b.cfg.processing_file)
        return 0
    if cmd == "typing" and len(rest) >= 2:
        return b.cmd_typing(rest[0], rest[1], quiet="--quiet" in rest[2:])
    if cmd == "health":
        return b.cmd_health(offline="--offline" in rest)
    if cmd == "send" and len(rest) >= 3:
        key, _, bad = _pop_key(rest[3:])
        return 2 if bad else b.cmd_send_text(rest[0], rest[1], rest[2], key=key)
    if cmd == "proactive" and len(rest) >= 2:
        key, _, bad = _pop_key(rest[2:])
        return 2 if bad else b.cmd_send_text(rest[0], None, rest[1],
                                             proactive=True, key=key)
    media_cmds = {"send-image": 2, "send-file": 4, "send-video": 5}
    if cmd in media_cmds and len(rest) >= 3:
        key, _, bad = _pop_key(rest[3:])
        return 2 if bad else b.cmd_send_media(rest[0], rest[1], rest[2],
                                              media_cmds[cmd], key=key)
    proactive_media = {"proactive-image": 2, "proactive-file": 4,
                       "proactive-video": 5}
    if cmd in proactive_media and len(rest) >= 2:
        key, _, bad = _pop_key(rest[2:])
        return 2 if bad else b.cmd_send_media(rest[0], None, rest[1],
                                              proactive_media[cmd],
                                              proactive=True, key=key)
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())
