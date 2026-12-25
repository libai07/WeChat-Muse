#!/usr/bin/env python3
"""muse-wechat: 极简 Muse 微信桥接客户端（基于腾讯官方 iLink 协议）。

命令：
  muse_wechat.py qrcode                                 # 获取登录二维码
  muse_wechat.py login <qrcode> [wait_secs]             # 轮询扫码确认并保存凭证
  muse_wechat.py bind [seconds]                         # 开启 10 分钟主人绑定窗口
  muse_wechat.py poll                                   # 长轮询拉取新消息（两段式，需配合 commit）
  muse_wechat.py commit                                 # 从 stdin 读取 commit 块并推进游标
  muse_wechat.py send <to> <ctx> <text|-> [--key <id>]  # 回复文本
  muse_wechat.py proactive <to> <text|-> [--key <id>]   # 主动推送文本
  muse_wechat.py send-image <to> <ctx> <path> [--key <id>]
  muse_wechat.py send-file  <to> <ctx> <path> [--key <id>]
  muse_wechat.py send-video <to> <ctx> <path> [--key <id>]
  muse_wechat.py proactive-image <to> <path> [--key <id>]
  muse_wechat.py proactive-file  <to> <path> [--key <id>]
  muse_wechat.py proactive-video <to> <path> [--key <id>]
  muse_wechat.py typing <to> <start|stop>               # 正在输入状态
  muse_wechat.py health [--offline]                     # 状态自检
"""
import base64
import contextlib
import hashlib
import json
import os
import random
import re
import secrets
import sys
import threading
import time
import urllib.error
import urllib.request
from http.client import IncompleteRead
from urllib.parse import quote, urlparse

try:
    import fcntl
except ImportError:
    fcntl = None

BASE_URL = "https://ilinkai.weixin.qq.com"
CDN_BASE_URL = "https://novac2c.cdn.weixin.qq.com/c2c"
CHANNEL_VERSION = "2.4.10"

DATA_DIR = os.environ.get(
    "ILINK_DATA_DIR",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "data"),
)
MEDIA_DIR = os.path.join(DATA_DIR, "media")
SESSION_FILE = os.path.join(DATA_DIR, "session.json")
OWNER_FILE = os.path.join(DATA_DIR, "owner.json")
CONTACTS_FILE = os.path.join(DATA_DIR, "contacts.json")
UNKNOWN_FILE = os.path.join(DATA_DIR, "unknown_senders.json")
SEEN_FILE = os.path.join(DATA_DIR, "seen_ids.json")
LEDGER_FILE = os.path.join(DATA_DIR, "send_ledger.json")
LEDGER_LOCK = os.path.join(DATA_DIR, "send_ledger.lock")
STALE_FILE = os.path.join(DATA_DIR, "token_stale.json")

SEEN_CAP = 2000
LEDGER_TTL = 7 * 86400
TOKEN_STALE_WINDOW = 3600
MEDIA_MAX_BYTES = 100 * 1024 * 1024

ITEM_NAMES = {1: "text", 2: "image", 3: "voice", 4: "file", 5: "video"}
ITEM_KEYS = {2: "image_item", 3: "voice_item", 4: "file_item", 5: "video_item"}
UPLOAD_TYPE_MAP = {2: 1, 3: 4, 4: 3, 5: 2}  # getuploadurl 独立枚举

os.makedirs(DATA_DIR, mode=0o700, exist_ok=True)
os.makedirs(MEDIA_DIR, mode=0o700, exist_ok=True)


# --- 基础工具 ----------------------------------------------------------------

class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_API_OPENER = urllib.request.build_opener(_NoRedirect())


def _headers(token=None):
    uin = str(random.randint(0, 0xFFFFFFFF))
    h = {
        "Content-Type": "application/json",
        "AuthorizationType": "ilink_bot_token",
        "X-WECHAT-UIN": base64.b64encode(uin.encode()).decode(),
    }
    if token:
        h["Authorization"] = f"Bearer {token}"
    return h


def api(method, path, body=None, token=None, timeout=40):
    url = f"{BASE_URL}/{path}"
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=data, headers=_headers(token), method=method)
    with _API_OPENER.open(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def _atomic_write_json(path, data, mode=0o600):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = f"{path}.tmp-{os.getpid()}-{threading.get_ident()}"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except Exception:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


def _load_json(path, default):
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, type(default)) else default
    except Exception:
        return default


def load_session():
    return _load_json(SESSION_FILE, {})


def save_session(s):
    _atomic_write_json(SESSION_FILE, s)


def load_contacts():
    return _load_json(CONTACTS_FILE, {})


def update_contacts(updates):
    if not updates:
        return
    c = load_contacts()
    for uid, fields in updates.items():
        c.setdefault(str(uid), {}).update(fields)
    _atomic_write_json(CONTACTS_FILE, c)


def load_owner_ids():
    data = _load_json(OWNER_FILE, {})
    ids = list(data.get("owner_ids") or [])
    if data.get("owner_id"):
        ids.append(data["owner_id"])
    return {str(i) for i in ids if i}


def note_unknown_sender(uid):
    book = _load_json(UNKNOWN_FILE, {})
    now = int(time.time())
    ent = book.get(uid) or {"first_seen": now, "count": 0}
    ent["last_seen"] = now
    ent["count"] = ent.get("count", 0) + 1
    book[uid] = ent
    if len(book) > 100:
        book = dict(sorted(book.items(), key=lambda kv: kv[1].get("last_seen", 0))[-100:])
    _atomic_write_json(UNKNOWN_FILE, book)


# --- Token 假过期退避 (-14) --------------------------------------------------

def _report_token_status():
    now = int(time.time())
    st = _load_json(STALE_FILE, {})
    first = int(st.get("first_seen") or now)
    if now - first < TOKEN_STALE_WINDOW:
        _atomic_write_json(STALE_FILE, {"first_seen": first})
        print("TOKEN_STALE")
        return 3
    with contextlib.suppress(OSError):
        os.remove(STALE_FILE)
    print("TOKEN_EXPIRED")
    return 2


def _clear_token_stale():
    with contextlib.suppress(OSError):
        os.remove(STALE_FILE)


# --- 发送幂等账本 ------------------------------------------------------------

@contextlib.contextmanager
def _ledger_lock():
    fd = None
    if fcntl is not None:
        fd = os.open(LEDGER_LOCK, os.O_CREAT | os.O_RDWR, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX)
    try:
        yield
    finally:
        if fd is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)


def _ledger_begin(key):
    """返回 (client_id, already_sent)。"""
    if not key:
        return f"muse-wx-{secrets.token_hex(16)}", False
    now = int(time.time())
    with _ledger_lock():
        book = _load_json(LEDGER_FILE, {})
        book = {k: v for k, v in book.items()
                if isinstance(v, dict) and now - int(v.get("at", 0)) < LEDGER_TTL}
        ent = book.get(key)
        if ent and ent.get("status") == "sent":
            return ent.get("client_id"), True
        if ent and ent.get("client_id"):
            return ent["client_id"], False
        cid = f"muse-wx-{secrets.token_hex(16)}"
        book[key] = {"client_id": cid, "at": now, "status": "intent"}
        _atomic_write_json(LEDGER_FILE, book)
        return cid, False


def _ledger_mark_sent(key, client_id):
    if not key:
        return
    now = int(time.time())
    with _ledger_lock():
        book = _load_json(LEDGER_FILE, {})
        book[key] = {"client_id": client_id, "at": now, "status": "sent"}
        _atomic_write_json(LEDGER_FILE, book)


# --- AES-128-ECB 媒体加解密与收发 --------------------------------------------

def _aes_ecb_encrypt(data: bytes, key: bytes) -> bytes:
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
    from cryptography.hazmat.primitives.padding import PKCS7
    padder = PKCS7(128).padder()
    padded = padder.update(data) + padder.finalize()
    enc = Cipher(algorithms.AES(key), modes.ECB()).encryptor()
    return enc.update(padded) + enc.finalize()


def _aes_ecb_decrypt(ciphertext: bytes, key: bytes) -> bytes:
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
    from cryptography.hazmat.primitives.padding import PKCS7
    dec = Cipher(algorithms.AES(key), modes.ECB()).decryptor()
    padded = dec.update(ciphertext) + dec.finalize()
    unpadder = PKCS7(128).unpadder()
    return unpadder.update(padded) + unpadder.finalize()


def _parse_aes_key(aes_key_b64: str) -> bytes:
    raw = base64.b64decode(aes_key_b64, validate=True)
    if len(raw) == 16:
        return raw
    if len(raw) == 32:
        return bytes.fromhex(raw.decode("ascii"))
    raise ValueError(f"bad aes_key length: {len(raw)}")


def _valid_https_url(url, allowed_hosts=None):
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


def _download_media(item: dict, item_type: int):
    """下载并解密入站图片/文件/视频/语音，返回 (saved_path, error_or_None)。"""
    key_name = ITEM_KEYS.get(item_type)
    if not key_name:
        return None, "unsupported_type"
    sub = item.get(key_name) or {}
    media = sub.get("media") or {}
    aes_key_b64 = media.get("aes_key")
    if not aes_key_b64 and sub.get("aeskey"):
        aes_key_b64 = base64.b64encode(bytes.fromhex(sub["aeskey"])).decode("ascii")
    if not aes_key_b64:
        return None, "no_aes_key"
    try:
        aes_key = _parse_aes_key(aes_key_b64)
    except Exception:
        return None, "bad_aes_key"

    full_url = media.get("full_url")
    eqp = media.get("encrypt_query_param")
    if full_url:
        if not _valid_https_url(full_url, ("weixin.qq.com", "wx.qq.com", "qpic.cn")):
            return None, "disallowed_url"
        url = full_url
    elif eqp:
        url = f"{CDN_BASE_URL}/download?encrypted_query_param={quote(eqp, safe='')}"
    else:
        return None, "no_download_url"

    buf = b""
    total = None
    for attempt in range(4):
        try:
            hdrs = {"User-Agent": "Mozilla/5.0"}
            if buf:
                hdrs["Range"] = f"bytes={len(buf)}-"
            req = urllib.request.Request(url, headers=hdrs)
            with urllib.request.urlopen(req, timeout=45) as r:
                cr = r.headers.get("Content-Range")
                if cr and "/" in cr:
                    with contextlib.suppress(ValueError):
                        total = int(cr.rsplit("/", 1)[1])
                if total is None and r.headers.get("Content-Length"):
                    with contextlib.suppress(ValueError):
                        cl = int(r.headers["Content-Length"])
                        total = cl + (len(buf) if r.status == 206 else 0)
                if total and total > MEDIA_MAX_BYTES:
                    return None, "too_large"
                chunks = []
                got = 0
                cap = MEDIA_MAX_BYTES if r.status == 200 else (MEDIA_MAX_BYTES - len(buf))
                try:
                    while True:
                        c = r.read(65536)
                        if not c:
                            break
                        got += len(c)
                        if got > cap:
                            return None, "too_large"
                        chunks.append(c)
                except IncompleteRead as e:
                    if e.partial:
                        chunks.append(e.partial)
                part = b"".join(chunks)
                buf = (buf + part) if (r.status == 206 and buf) else part
                if total is None or len(buf) >= total:
                    break
        except Exception:
            time.sleep(2 * (attempt + 1))

    if not buf or (total is not None and len(buf) < total):
        return None, "incomplete"
    try:
        plaintext = _aes_ecb_decrypt(buf, aes_key)
    except Exception as e:
        return None, f"decrypt_error:{type(e).__name__}"

    ext = {2: "jpg", 3: "silk", 4: "bin", 5: "mp4"}.get(item_type, "bin")
    if item_type == 4:
        fname = sub.get("file_name") or ""
        raw_ext = fname.rsplit(".", 1)[-1] if "." in fname else ""
        ext = raw_ext if re.fullmatch(r"[A-Za-z0-9]{1,8}", raw_ext) else "bin"

    out_path = os.path.join(MEDIA_DIR, f"{int(time.time())}_{secrets.token_hex(3)}.{ext}")
    fd = os.open(out_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.write(fd, plaintext)
    finally:
        os.close(fd)
    return out_path, None


def _upload_media(to_user_id, data: bytes, media_type: int, token: str):
    key = os.urandom(16)
    aeskey_hex = key.hex()
    filekey = secrets.token_hex(16)
    ciphertext = _aes_ecb_encrypt(data, key)
    body = {
        "filekey": filekey,
        "media_type": UPLOAD_TYPE_MAP[media_type],
        "to_user_id": to_user_id,
        "rawsize": len(data),
        "rawfilemd5": hashlib.md5(data).hexdigest(),
        "filesize": len(ciphertext),
        "aeskey": aeskey_hex,
        "no_need_thumb": True,
        "base_info": {"channel_version": CHANNEL_VERSION},
    }
    r = api("POST", "ilink/bot/getuploadurl", body, token=token, timeout=20)
    upload_param = r.get("upload_param")
    full_url = r.get("upload_full_url")
    if not upload_param and not full_url:
        raise RuntimeError(f"getuploadurl failed: {str(r)[:200]}")
    if full_url and not _valid_https_url(full_url):
        raise RuntimeError("upload_full_url rejected")
    url = full_url or (
        f"{CDN_BASE_URL}/upload?encrypted_query_param={quote(upload_param, safe='')}&filekey={filekey}"
    )
    req = urllib.request.Request(
        url, data=ciphertext, method="POST",
        headers={"Content-Type": "application/octet-stream"},
    )
    with urllib.request.urlopen(req, timeout=120) as resp:
        download_param = resp.headers.get("x-encrypted-param")
    if not download_param:
        raise RuntimeError("CDN upload missing x-encrypted-param")
    return {
        "media": {
            "encrypt_query_param": download_param,
            "aes_key": base64.b64encode(aeskey_hex.encode("ascii")).decode("ascii"),
            "encrypt_type": 1,
        },
        "md5": body["rawfilemd5"],
        "rawsize": len(data),
        "cipher_size": len(ciphertext),
    }


def _build_media_item(path, up, media_type):
    if media_type == 2:
        return {"type": 2, "image_item": {"media": up["media"], "mid_size": up["cipher_size"]}}
    if media_type == 5:
        return {"type": 5, "video_item": {"media": up["media"], "video_size": up["cipher_size"]}}
    return {
        "type": 4,
        "file_item": {
            "media": up["media"],
            "file_name": os.path.basename(path),
            "md5": up["md5"],
            "len": str(up["rawsize"]),
        },
    }


# --- 核心命令 ----------------------------------------------------------------

def cmd_qrcode():
    data = api("GET", "ilink/bot/get_bot_qrcode?bot_type=3")
    qrcode = data.get("qrcode")
    if not qrcode:
        print("QR_FAILED:no qrcode")
        return 1
    img = data.get("qrcode_img_content") or ""
    if img.startswith("data:image/"):
        header, b64 = img.split(",", 1)
        m = re.search(r"data:image/(\w+)", header)
        ext = m.group(1) if m else "png"
        path = os.path.join(DATA_DIR, f"qrcode.{ext}")
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            os.write(fd, base64.b64decode(b64))
        finally:
            os.close(fd)
        print(f"QR_IMAGE:{path}")
    elif img.startswith("http"):
        print(f"QR_URL:{img}")
    print(f"QR_CODE:{qrcode}")
    return 0


def cmd_login(qrcode, wait_secs=300):
    deadline = time.time() + wait_secs
    refreshes = 0
    while time.time() < deadline:
        try:
            st = api("GET", f"ilink/bot/get_qrcode_status?qrcode={quote(qrcode, safe='')}", timeout=35)
        except Exception as e:
            print(f"STATUS_ERROR:{e}", flush=True)
            time.sleep(3)
            continue
        status = st.get("status")
        print(f"SCAN_STATUS:{status}", flush=True)
        if status == "confirmed" or (status == "binded" and st.get("bot_token")):
            s = load_session()
            s.update({"bot_token": st["bot_token"], "baseurl": st.get("baseurl", ""), "login_at": int(time.time())})
            save_session(s)
            print("LOGIN_OK")
            return 0
        if status == "expired":
            if refreshes >= 3:
                print("LOGIN_FAILED:expired")
                return 1
            refreshes += 1
            data = api("GET", "ilink/bot/get_bot_qrcode?bot_type=3")
            qrcode = data.get("qrcode") or ""
            print(f"QR_CODE:{qrcode}", flush=True)
            continue
        if status == "canceled":
            print("LOGIN_FAILED:canceled")
            return 1
        time.sleep(2)
    print("LOGIN_TIMEOUT")
    return 1


def _send_item(to_user_id, context_token, item, token, client_id):
    body = {
        "msg": {
            "from_user_id": "",
            "to_user_id": to_user_id,
            "client_id": client_id,
            "message_type": 2,
            "message_state": 2,
            "item_list": [item],
        },
        "base_info": {"channel_version": CHANNEL_VERSION},
    }
    if context_token:
        body["msg"]["context_token"] = context_token
    for attempt in (1, 2):
        try:
            return api("POST", "ilink/bot/sendmessage", body, token=token, timeout=40)
        except Exception:
            if attempt == 1:
                time.sleep(3)
                continue
            raise


def cmd_bind(wait_secs=600):
    owners = load_owner_ids()
    if owners:
        print(f"ALREADY_BOUND:{sorted(owners)[0]}")
        return 0
    s = load_session()
    token = s.get("bot_token")
    if not token:
        print("NO_TOKEN")
        return 1
    print(f"BIND_WAITING:{wait_secs}", flush=True)
    deadline = time.time() + wait_secs
    buf = s.get("cursor", "")
    while time.time() < deadline:
        try:
            data = api(
                "POST", "ilink/bot/getupdates",
                {"get_updates_buf": buf, "base_info": {"channel_version": CHANNEL_VERSION}},
                token=token, timeout=40,
            )
        except Exception as e:
            print(f"BIND_ERROR:{e}", file=sys.stderr, flush=True)
            time.sleep(2)
            continue
        if data.get("code") == -14:
            print("TOKEN_EXPIRED")
            return 2
        new_buf = data.get("get_updates_buf") or buf
        winner = winner_ctx = None
        ids = []
        for m in data.get("msgs") or []:
            if m.get("message_id") is not None:
                ids.append(str(m["message_id"]))
            if m.get("message_type") == 1 and m.get("from_user_id"):
                if winner is None:
                    winner = str(m["from_user_id"])
                    winner_ctx = m.get("context_token")
        if not winner:
            if new_buf != buf:
                s["cursor"] = new_buf
                save_session(s)
                buf = new_buf
            continue
        _atomic_write_json(OWNER_FILE, {"owner_id": winner, "owner_ids": [winner]})
        if winner_ctx:
            update_contacts({winner: {"context_token": winner_ctx, "updated_at": int(time.time())}})
        try:
            _send_item(
                winner, winner_ctx,
                {"type": 1, "text_item": {"text": "绑定成功。"}},
                token, f"muse-wx-bind-{int(time.time())}",
            )
        except Exception:
            pass
        _mark_seen(ids)
        if new_buf:
            s["cursor"] = new_buf
            save_session(s)
        print(f"BIND_OK:{winner}")
        return 0
    print("BIND_TIMEOUT")
    return 3


def _mark_seen(ids):
    if not ids:
        return
    seen = _load_json(SEEN_FILE, [])
    have = set(seen)
    merged = seen + [str(i) for i in ids if str(i) not in have]
    _atomic_write_json(SEEN_FILE, merged[-max(SEEN_CAP, len(ids)):])


def cmd_poll():
    s = load_session()
    token = s.get("bot_token")
    if not token:
        print("NO_TOKEN")
        return 1
    buf = s.get("cursor", "")
    try:
        data = api(
            "POST", "ilink/bot/getupdates",
            {"get_updates_buf": buf, "base_info": {"channel_version": CHANNEL_VERSION}},
            token=token, timeout=40,
        )
    except Exception as e:
        print(f"POLL_ERROR:{e}")
        return 1
    if data.get("code") == -14:
        return _report_token_status()
    if data.get("code", 0) == 0:
        _clear_token_stale()

    new_buf = data.get("get_updates_buf") or buf
    seen_set = set(_load_json(SEEN_FILE, []))
    owners = load_owner_ids()
    msgs, new_ids, contacts_up = [], [], {}

    for m in data.get("msgs") or []:
        mid = m.get("message_id")
        if mid is not None:
            mid = str(mid)
            if mid in seen_set:
                continue
            seen_set.add(mid)
            new_ids.append(mid)
        if m.get("message_type") != 1:
            continue
        uid = str(m.get("from_user_id") or "")
        if uid not in owners:
            if uid:
                note_unknown_sender(uid)
            continue
        ctx = m.get("context_token")
        if uid and ctx:
            contacts_up.setdefault(uid, {}).update({"context_token": ctx, "updated_at": int(time.time())})

        for item in m.get("item_list") or []:
            t = item.get("type") or 0
            entry = {
                "from_user_id": uid,
                "context_token": ctx,
                "kind": ITEM_NAMES.get(t, f"unknown_{t}"),
                "message_id": mid,
            }
            if t == 1:
                entry["text"] = (item.get("text_item") or {}).get("text", "")
            elif t in (2, 3, 4, 5):
                if t == 3:
                    entry["text"] = (item.get("voice_item") or {}).get("text", "")
                elif t == 4:
                    entry["file_name"] = (item.get("file_item") or {}).get("file_name", "")
                path, err = _download_media(item, t)
                if path:
                    entry["media_status"] = "ready"
                    entry["media_path"] = path
                else:
                    entry["media_status"] = "failed"
                    entry["media_error"] = err or "download_failed"
            else:
                entry["text"] = f"[未知消息类型 {t}]"
            msgs.append(entry)

    update_contacts(contacts_up)
    print(json.dumps({"msgs": msgs, "commit": {"cursor": new_buf, "ids": new_ids}}, ensure_ascii=False))
    return 0


def cmd_commit():
    try:
        payload = json.load(sys.stdin)
    except Exception as e:
        print(f"COMMIT_ERROR:{e}")
        return 1
    _mark_seen(payload.get("ids") or [])
    cursor = payload.get("cursor")
    if cursor:
        s = load_session()
        s["cursor"] = cursor
        save_session(s)
    print("COMMIT_OK")
    return 0


def _do_send(to_user_id, ctx, item, proactive=False, key=None):
    s = load_session()
    token = s.get("bot_token")
    if not token:
        print("NO_TOKEN")
        return 1
    if proactive:
        ctx = (load_contacts().get(to_user_id) or {}).get("context_token")
        if not ctx:
            print("NO_CONTEXT_TOKEN")
            return 1
    cid, already = _ledger_begin(key)
    if already:
        print("SEND_ALREADY_SENT")
        return 0
    try:
        resp = _send_item(to_user_id, ctx, item, token, cid)
    except Exception as e:
        print(f"SEND_ERROR:{e}")
        return 1
    if isinstance(resp, dict) and resp.get("code") == -14:
        return _report_token_status()
    need_retry = (
        proactive
        and isinstance(resp, dict)
        and not resp.get("message_id")
        and (resp.get("ret") == -2 or "prepare failed" in str(resp.get("errmsg", "")) or resp.get("code", 0) == 0)
    )
    if need_retry:
        try:
            resp = _send_item(to_user_id, None, item, token, cid)
        except Exception as e:
            print(f"SEND_ERROR:{e}")
            return 1
        if isinstance(resp, dict) and resp.get("code") == -14:
            return _report_token_status()
    if not isinstance(resp, dict) or resp.get("code", 0) != 0 or not resp.get("message_id"):
        print(f"SEND_FAILED:{str(resp)[:200]}")
        return 1
    _clear_token_stale()
    _ledger_mark_sent(key, cid)
    print("PROACTIVE_OK" if proactive else "SEND_OK")
    return 0


def cmd_send_text(to_user_id, ctx, text, proactive=False, key=None):
    if text == "-":
        text = sys.stdin.read()
    if not text or not text.strip() or text.strip().startswith("--"):
        print("SEND_TEXT_INVALID")
        return 1
    return _do_send(to_user_id, ctx, {"type": 1, "text_item": {"text": text}}, proactive=proactive, key=key)


def cmd_send_media(to_user_id, ctx, path, media_type, proactive=False, key=None):
    s = load_session()
    token = s.get("bot_token")
    if not token:
        print("NO_TOKEN")
        return 1
    try:
        if os.path.getsize(path) > MEDIA_MAX_BYTES:
            print("MEDIA_TOO_LARGE")
            return 1
        with open(path, "rb") as f:
            data = f.read()
    except OSError as e:
        print(f"MEDIA_READ_ERROR:{e}")
        return 1
    try:
        up = _upload_media(to_user_id, data, media_type, token)
        item = _build_media_item(path, up, media_type)
    except Exception as e:
        print(f"UPLOAD_ERROR:{e}")
        return 1
    return _do_send(to_user_id, ctx, item, proactive=proactive, key=key)


def cmd_typing(to_user_id, action):
    status = {"start": 1, "stop": 2}.get(action)
    if status is None:
        return 2
    token = load_session().get("bot_token")
    if not token:
        return 1
    now = int(time.time())
    ent = load_contacts().get(to_user_id) or {}
    ctx = ent.get("context_token")
    if not ctx:
        return 1
    ticket = ent.get("typing_ticket") if now - ent.get("typing_ticket_at", 0) < 540 else None
    try:
        if not ticket:
            r = api(
                "POST", "ilink/bot/getconfig",
                {"ilink_user_id": to_user_id, "context_token": ctx, "base_info": {"channel_version": CHANNEL_VERSION}},
                token=token, timeout=15,
            )
            ticket = r.get("typing_ticket")
            if ticket:
                update_contacts({to_user_id: {"typing_ticket": ticket, "typing_ticket_at": now}})
        if not ticket:
            return 1
        api(
            "POST", "ilink/bot/sendtyping",
            {"ilink_user_id": to_user_id, "typing_ticket": ticket, "status": status,
             "base_info": {"channel_version": CHANNEL_VERSION}},
            token=token, timeout=15,
        )
        print("TYPING_OK")
        return 0
    except Exception:
        return 1


def cmd_health(offline=False):
    s = load_session()
    token = s.get("bot_token")
    owners = load_owner_ids()
    print(f"auth: {'ok' if token else 'NO_TOKEN'}")
    print(f"owners: {len(owners)}")
    if token and not offline and owners:
        owner = sorted(owners)[0]
        ctx = (load_contacts().get(owner) or {}).get("context_token")
        if ctx:
            try:
                r = api(
                    "POST", "ilink/bot/getconfig",
                    {"ilink_user_id": owner, "context_token": ctx, "base_info": {"channel_version": CHANNEL_VERSION}},
                    token=token, timeout=12,
                )
                print(f"probe: {'ok' if r.get('typing_ticket') else r.get('code', 'unknown')}")
            except Exception as e:
                print(f"probe: error ({type(e).__name__})")
    print("verdict:", "OK" if token and owners else "BAD")
    return 0 if (token and owners) else 2


def _pop_key(args):
    args = list(args)
    if "--key" in args:
        i = args.index("--key")
        if i + 1 >= len(args):
            return None, args, True
        k = args[i + 1]
        del args[i:i + 2]
        return k, args, False
    return None, args, False


def main(argv):
    cmd = argv[1] if len(argv) > 1 else ""
    if cmd == "qrcode":
        return cmd_qrcode()
    if cmd == "login" and len(argv) >= 3:
        return cmd_login(argv[2], int(argv[3]) if len(argv) > 3 else 300)
    if cmd == "bind":
        return cmd_bind(int(argv[2]) if len(argv) > 2 else 600)
    if cmd == "poll":
        return cmd_poll()
    if cmd == "commit":
        return cmd_commit()
    if cmd == "typing" and len(argv) >= 4:
        return cmd_typing(argv[2], argv[3])
    if cmd == "health":
        return cmd_health(offline="--offline" in argv)
    if cmd == "send" and len(argv) >= 5:
        key, _, bad = _pop_key(argv[5:])
        return 2 if bad else cmd_send_text(argv[2], argv[3], argv[4], proactive=False, key=key)
    if cmd == "proactive" and len(argv) >= 4:
        key, _, bad = _pop_key(argv[4:])
        return 2 if bad else cmd_send_text(argv[2], None, argv[3], proactive=True, key=key)
    if cmd in ("send-image", "send-file", "send-video") and len(argv) >= 5:
        key, _, bad = _pop_key(argv[5:])
        mtype = {"send-image": 2, "send-file": 4, "send-video": 5}[cmd]
        return 2 if bad else cmd_send_media(argv[2], argv[3], argv[4], mtype, proactive=False, key=key)
    if cmd in ("proactive-image", "proactive-file", "proactive-video") and len(argv) >= 4:
        key, _, bad = _pop_key(argv[4:])
        mtype = {"proactive-image": 2, "proactive-file": 4, "proactive-video": 5}[cmd]
        return 2 if bad else cmd_send_media(argv[2], None, argv[3], mtype, proactive=True, key=key)
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
