import asyncio
import base64
import json
import os
import re
import time
from collections import deque
from datetime import datetime
from threading import Thread
from urllib.parse import urlparse

from flask import Flask, jsonify, request

try:
    from splusthon import SoroushClient
    from splusthon.sessions import StringSession
except Exception:
    SoroushClient = None
    StringSession = None

try:
    import psutil
except Exception:
    psutil = None

PORT = int(os.environ.get("PORT", 8080))


def _resolve_state_dir():
    preferred = (os.environ.get("FONEX_STATE_DIR") or "").strip()
    candidates = [d for d in (preferred, "/tmp/fonex_state", ".") if d]
    for d in candidates:
        try:
            os.makedirs(d, exist_ok=True)
            test_path = os.path.join(d, ".write_test")
            with open(test_path, "w", encoding="utf-8") as tf:
                tf.write("ok")
            os.remove(test_path)
            return d
        except Exception:
            continue
    return "."


STATE_DIR = _resolve_state_dir()


def _state_path(filename):
    return os.path.join(STATE_DIR, filename)


SESSIONS_FILE = _state_path("soroush_sessions.json")
JOBS_FILE = _state_path("fonex_jobs.json")
GROUPS_CACHE_FILE = _state_path("fonex_groups_cache.json")

MAX_TOTAL_ACTIVE = 100
MAX_TARGETS_PER_JOB = 10
SERVER_LOG_LIMIT = 200

KICK_KEYWORDS = (
    "session_revoked",
    "auth_key_unregistered",
    "session expired",
    "session_expired",
    "user_deactivated",
    "logged out",
    "log out",
)

app = Flask(__name__)

accounts = []
active_acc_key = ""

groups_by_acc = {}
jobs = []
clients_by_acc = {}
pending_auth_by_acc = {}
acc_conn_locks = {}
acc_send_locks = {}

server_logs = deque(maxlen=SERVER_LOG_LIMIT)

job_seq = 100
event_seq = 1
_refreshing_keys = set()

state = {
    "ping": "12 ms",
    "cpu": "0",
    "ram": "0",
    "auth_msg": "آماده ورود شماره",
    "phone": "",
    "healer_status": "مستقل روی سرور",
    "soroush_connected": False,
    "kicked_out": False,
    "event_notice": "",
}

bot_loop = None


def now_str():
    return datetime.now().strftime("%H:%M:%S")


def push_server_log(level, msg):
    line = f"[{now_str()}] [{level}] {msg}"
    server_logs.append(line)


def get_conn_lock(acc_key):
    if acc_key not in acc_conn_locks:
        acc_conn_locks[acc_key] = asyncio.Lock()
    return acc_conn_locks[acc_key]


def get_send_lock(acc_key):
    if acc_key not in acc_send_locks:
        acc_send_locks[acc_key] = asyncio.Lock()
    return acc_send_locks[acc_key]


def emit_soroush_event(notice_text=""):
    global event_seq
    event_seq += 1
    if notice_text:
        state["event_notice"] = notice_text
    return event_seq


def norm_acc_key(val):
    s = str(val or "").strip().replace("\u200f", "").replace("\u200e", "")
    s = re.sub(r"[^\d+A-Za-z_-]", "", s)
    return s


def get_active_account():
    global active_acc_key
    if active_acc_key:
        for a in accounts:
            if a.get("key") == active_acc_key:
                return a
    if accounts:
        active_acc_key = accounts[0]["key"]
        return accounts[0]
    return None


def resolve_acc_key(raw_key=""):
    k = norm_acc_key(raw_key)
    if k:
        for a in accounts:
            if a.get("key") == k or norm_acc_key(a.get("phone")) == k:
                return a["key"]
        return k
    act = get_active_account()
    return act["key"] if act else "default"


def get_acc_label(acc_key):
    for a in accounts:
        if a.get("key") == acc_key:
            return a.get("name") or a.get("phone") or acc_key
    return acc_key or "اکانت"


def add_log(job, text):
    logs = job.get("logs")
    if not isinstance(logs, list):
        logs = []
    line = f"[{now_str()}] {text}"
    logs.append(line)
    job["logs"] = logs[-25:]
    push_server_log("JOB#" + str(job.get("id", "")), text)


def parse_multi_texts(raw_val):
    if isinstance(raw_val, list):
        return [str(x).strip() for x in raw_val if str(x).strip()]
    s = str(raw_val or "").strip()
    if not s:
        return []
    if s.startswith("["):
        try:
            arr = json.loads(s)
            if isinstance(arr, list):
                return [str(x).strip() for x in arr if str(x).strip()]
        except Exception:
            pass
    parts = [p.strip() for p in re.split(r"\n?\|\|\|\n?", s) if p.strip()]
    return parts if parts else [s]


def parse_delay_seconds(raw_sec, raw_ms=None):
    if raw_sec is not None and str(raw_sec).strip() != "":
        try:
            val = float(str(raw_sec).strip())
            if val > 0:
                return max(0.05, min(3600.0, val))
        except Exception:
            pass
    if raw_ms is not None and str(raw_ms).strip() != "":
        try:
            ms_val = float(str(raw_ms).strip())
            if ms_val > 0:
                return max(0.05, min(3600.0, ms_val / 1000.0))
        except Exception:
            pass
    return 2.0


def _atomic_write_json(filepath, data):
    tmp = filepath + ".tmp"
    bak = filepath + ".bak"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        if os.path.exists(filepath):
            try:
                with open(filepath, "r", encoding="utf-8") as src, open(bak, "w", encoding="utf-8") as dst:
                    dst.write(src.read())
            except Exception:
                pass
        os.replace(tmp, filepath)
    except Exception:
        try:
            with open(filepath, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
        except Exception:
            pass


def _read_json_with_fallback(filepath, default_val):
    for cand in (filepath, filepath + ".bak"):
        if os.path.exists(cand):
            try:
                with open(cand, "r", encoding="utf-8") as f:
                    parsed = json.load(f)
                    if parsed is not None:
                        return parsed
            except Exception:
                continue
    return default_val


def save_sessions():
    payload = {
        "active_acc_key": active_acc_key,
        "accounts": [
            {
                "key": a.get("key", ""),
                "phone": a.get("phone", ""),
                "name": a.get("name", ""),
                "avatar": a.get("avatar", ""),
                "session": a.get("session", ""),
            }
            for a in accounts
            if a.get("session")
        ],
    }
    _atomic_write_json(SESSIONS_FILE, payload)


def load_sessions():
    global active_acc_key
    loaded = []
    data = _read_json_with_fallback(SESSIONS_FILE, {})
    if isinstance(data, dict):
        active_acc_key = norm_acc_key(data.get("active_acc_key") or "")
        for item in data.get("accounts") or []:
            if not isinstance(item, dict):
                continue
            sess = str(item.get("session") or "").strip()
            phone = str(item.get("phone") or "").strip()
            key = norm_acc_key(item.get("key") or phone)
            if key and sess:
                loaded.append({
                    "key": key,
                    "phone": phone or key,
                    "name": str(item.get("name") or phone or key),
                    "avatar": str(item.get("avatar") or ""),
                    "session": sess,
                    "connected": False,
                    "kicked": False,
                })
    env_sess = (os.environ.get("SOROUSH_SESSION") or "").strip()
    env_phone = (os.environ.get("SOROUSH_PHONE") or "env_account").strip()
    if env_sess and not loaded:
        ekey = norm_acc_key(env_phone) or "env_acc"
        loaded.append({
            "key": ekey,
            "phone": env_phone,
            "name": env_phone,
            "avatar": "",
            "session": env_sess,
            "connected": False,
            "kicked": False,
        })
    if not active_acc_key and loaded:
        active_acc_key = loaded[0]["key"]
    return loaded


def save_jobs():
    _atomic_write_json(JOBS_FILE, jobs)


def load_jobs():
    global job_seq
    cleaned = []
    max_num = 100
    default_key = resolve_acc_key("")
    arr = _read_json_with_fallback(JOBS_FILE, [])
    if isinstance(arr, list):
        for j in arr:
            if not isinstance(j, dict):
                continue
            jid_str = str(j.get("id") or "").strip()
            if jid_str.isdigit() and int(jid_str) > max_num:
                max_num = int(jid_str)
            mode = j.get("mode") if j.get("mode") in ("spam", "forward", "reply") else "spam"
            j["mode"] = mode
            j["acc_key"] = norm_acc_key(j.get("acc_key") or "") or default_key
            j["targets"] = (j.get("targets") or [])[:MAX_TARGETS_PER_JOB]
            texts = parse_multi_texts(j.get("texts") or j.get("payload") or "")
            j["texts"] = texts
            j["payload"] = texts[0] if texts else str(j.get("payload") or "")
            j.setdefault("text_idx", 0)
            j.setdefault("t_idx", 0)
            j.setdefault("sent_burst", 0)

            delay_sec = parse_delay_seconds(j.get("delay_sec"), j.get("speed_ms"))
            j["delay_sec"] = delay_sec
            j["speed_ms"] = int(round(delay_sec * 1000))
            j.setdefault("last_step_ms", 0)
            j.setdefault("effective_delay_ms", int(round(delay_sec * 1000)))

            max_c = max(0, int(j.get("max_count") or 0))
            j["max_count"] = max_c
            ok_c = max(0, int(j.get("ok") or 0))
            j["ok"] = ok_c
            fail_c = max(0, int(j.get("fail") or 0))
            j["fail"] = fail_c
            j["remaining_count"] = max(0, max_c - ok_c) if max_c > 0 else 0

            j.setdefault("heal_state", "running-server" if j.get("running") else "paused")
            j.setdefault("last_error", "")
            j.setdefault("logs", [])
            if j.get("running"):
                add_log(j, f"RESUME -> ادامه مستقیم روی سرور (هر {delay_sec:g} ثانیه)")
            cleaned.append(j)
    job_seq = max(max_num, 100 + len(cleaned))
    return cleaned


def save_groups_cache():
    _atomic_write_json(GROUPS_CACHE_FILE, groups_by_acc)


def load_groups_cache():
    data = _read_json_with_fallback(GROUPS_CACHE_FILE, {})
    return data if isinstance(data, dict) else {}


def normalize_numeric_id(raw_num):
    s = str(raw_num or "").strip().replace("\u200f", "").replace("\u200e", "")
    if s.endswith("-") and s[:-1].isdigit():
        s = "-" + s[:-1]
    digits = s.lstrip("-")
    if not digits.isdigit():
        return s
    if digits.startswith("100") and len(digits) > 5:
        base_id = digits[3:]
        return f"-100{base_id}"
    return f"-100{digits}" if s.startswith("-") else digits


def clean_target(raw):
    if isinstance(raw, (list, tuple, dict)):
        raw = raw[0] if isinstance(raw, (list, tuple)) and raw else ""
    s = str(raw or "").strip().replace("\u200f", "").replace("\u200e", "")
    if not s:
        return ""
    if s.endswith("-") and s[:-1].isdigit():
        s = "-" + s[:-1]
    if "splus.ir" in s or s.startswith("http://") or s.startswith("https://"):
        url = s if s.startswith("http") else "https://" + s
        try:
            parts = [p for p in urlparse(url).path.split("/") if p]
            if parts:
                if parts[0] == "c" and len(parts) >= 2:
                    return normalize_numeric_id(parts[1].strip())
                if len(parts) >= 2 and parts[-1].isdigit():
                    return parts[-2].strip()
                return parts[0].strip()
        except Exception:
            pass
    m = re.search(r"(?:https?://)?(?:www\.)?splus\.ir/([^/\s?#]+)", s)
    if m:
        return m.group(1).strip()
    if s.startswith("@"):
        return s[1:].strip()
    if s.lstrip("-").isdigit():
        return normalize_numeric_id(s)
    return s


def parse_splus_link(link_raw):
    s = str(link_raw or "").strip().replace("\u200f", "").replace("\u200e", "")
    raw_chat = ""
    msg_id = 0

    m_c = re.search(r"(?:https?://)?(?:www\.)?splus\.ir/c/([^/\s?#]+)/(\d+)", s)
    if m_c:
        raw_chat = normalize_numeric_id(m_c.group(1).strip())
        msg_id = int(m_c.group(2))
        return raw_chat, msg_id, s

    m_any = re.search(r"(?:https?://)?(?:www\.)?splus\.ir/([^/\s?#]+)/(\d+)", s)
    if m_any:
        raw_chat = m_any.group(1).lstrip("@").strip()
        msg_id = int(m_any.group(2))
        return raw_chat, msg_id, s

    if s:
        url = s if s.startswith("http") else "https://" + s
        parts = [p for p in urlparse(url).path.split("/") if p]
        if len(parts) >= 2 and parts[-1].isdigit():
            msg_id = int(parts[-1])
            raw_chat = parts[-2].lstrip("@").strip()
        elif s.isdigit():
            msg_id = int(s)

    return raw_chat or "unknown_chat", msg_id or 1, s


def peer_candidates(raw):
    base = clean_target(raw)
    if not base:
        return []
    out = []
    if base.lstrip("-").isdigit():
        digits = base.lstrip("-")
        core = digits[3:] if (digits.startswith("100") and len(digits) > 5) else digits
        for cand_s in (
            base,
            f"-100{core}",
            f"-{core}",
            core,
            f"-100{digits}",
            f"-{digits}",
            digits,
        ):
            if cand_s.lstrip("-").isdigit():
                val = int(cand_s)
                if val not in out:
                    out.append(val)
    else:
        out.append(base)
    return out


def extract_msg_text(obj):
    if obj is None:
        return ""
    if isinstance(obj, str):
        return obj.strip()
    if isinstance(obj, (list, tuple)):
        for item in obj:
            t = extract_msg_text(item)
            if t:
                return t
        return ""
    for attr in ("text", "message", "caption", "body", "content", "raw_text"):
        val = getattr(obj, attr, None)
        if isinstance(val, str) and val.strip():
            return val.strip()
    for inner_attr in ("message_obj", "msg", "media"):
        inner = getattr(obj, inner_attr, None)
        if inner is not None and inner is not obj and not isinstance(inner, list):
            t = extract_msg_text(inner)
            if t:
                return t
    return ""


def get_msg_id_val(obj):
    if obj is None:
        return 0
    for attr in ("id", "message_id", "msg_id"):
        v = getattr(obj, attr, None)
        if v is not None and str(v).isdigit():
            return int(v)
    return 0


async def maybe_await(res, timeout=12):
    if asyncio.iscoroutine(res):
        return await asyncio.wait_for(res, timeout=timeout)
    return res


def is_kicked_error(err):
    txt = str(err or "").lower()
    return any(k in txt for k in KICK_KEYWORDS)


def mark_account_kicked(acc_key, reason="اکانت از سشن خارج شد."):
    for a in accounts:
        if a.get("key") == acc_key:
            a["connected"] = False
            a["kicked"] = True
            a["session"] = ""
    clients_by_acc.pop(acc_key, None)
    save_sessions()
    push_server_log("AUTH", f"اکانت {acc_key} از سشن خارج شد: {reason}")

    if acc_key == active_acc_key:
        state["soroush_connected"] = False
        state["kicked_out"] = True
        state["healer_status"] = "خارج شده از اکانت"
        state["auth_msg"] = f"خروج از اکانت تشخیص داده شد: {reason}"
    emit_soroush_event("وضعیت اکانت تغییر کرد")


def is_acc_ready(acc_key):
    c_info = clients_by_acc.get(acc_key)
    if not c_info or not c_info.get("ready") or c_info.get("client") is None:
        return False
    for a in accounts:
        if a.get("key") == acc_key and a.get("kicked"):
            return False
    return True


def get_acc_client(acc_key):
    c_info = clients_by_acc.get(acc_key)
    return c_info.get("client") if c_info else None


def run_async(coro):
    if bot_loop and not bot_loop.is_closed():
        return asyncio.run_coroutine_threadsafe(coro, bot_loop)


def schedule_bg(coro):
    try:
        return run_async(coro)
    except Exception:
        return None


def pick_next_job_text(job):
    texts = parse_multi_texts(job.get("texts") or job.get("payload") or "")
    if not texts:
        return str(job.get("payload") or "")
    idx = int(job.get("text_idx") or 0) % len(texts)
    chosen = texts[idx]
    job["text_idx"] = (idx + 1) % len(texts)
    job["payload"] = chosen
    return chosen


async def try_fetch_avatar_data_url(client, entity_or_me, fallback=""):
    if not client or not entity_or_me:
        return fallback
    try:
        raw_bytes = None
        if hasattr(client, "download_profile_photo"):
            res = await maybe_await(client.download_profile_photo(entity_or_me, file=bytes), timeout=6)
            if isinstance(res, (bytes, bytearray)) and len(res) > 32:
                raw_bytes = bytes(res)
        elif hasattr(client, "download_media"):
            photo = getattr(entity_or_me, "photo", None)
            if photo is not None:
                res = await maybe_await(client.download_media(photo, file=bytes), timeout=6)
                if isinstance(res, (bytes, bytearray)) and len(res) > 32:
                    raw_bytes = bytes(res)
        if raw_bytes:
            mime = "image/png" if raw_bytes[:8] == b"\x89PNG\r\n\x1a\n" else "image/jpeg"
            b64 = base64.b64encode(raw_bytes).decode("ascii")
            return f"data:{mime};base64,{b64}"
    except Exception:
        pass
    return fallback


def _classify_dialog_kind(d, entity):
    if getattr(d, "is_group", False) or getattr(d, "is_channel", False):
        return "group"
    if getattr(entity, "megagroup", False) or getattr(entity, "broadcast", False):
        return "group"
    cls_name = type(entity).__name__.lower()
    if "channel" in cls_name or "chat" in cls_name:
        return "group"
    if getattr(d, "is_user", False) or "user" in cls_name:
        return "private"
    did_s = str(getattr(d, "id", None) or getattr(entity, "id", None) or "").strip()
    if did_s.startswith("-"):
        return "group"
    return "private"


async def refresh_groups(acc_key="", force_alive=True, kind="all"):
    target_key = resolve_acc_key(acc_key)
    if target_key in _refreshing_keys:
        existing = groups_by_acc.get(target_key, [])
        if kind == "group":
            return [x for x in existing if x.get("kind") == "group"]
        if kind == "private":
            return [x for x in existing if x.get("kind") == "private"]
        return existing

    _refreshing_keys.add(target_key)
    try:
        if force_alive and not is_acc_ready(target_key):
            acc_obj = next((a for a in accounts if a.get("key") == target_key), None)
            if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                await connect_single_account(acc_obj)

        c = get_acc_client(target_key)
        if not c:
            existing = groups_by_acc.get(target_key, [])
            if kind == "group":
                return [x for x in existing if x.get("kind") == "group"]
            if kind == "private":
                return [x for x in existing if x.get("kind") == "private"]
            return existing

        dialogs = None
        for attempt in range(2):
            try:
                if hasattr(c, "get_dialogs"):
                    dialogs = await maybe_await(c.get_dialogs(limit=150), timeout=9)
                elif hasattr(c, "iter_dialogs"):
                    tmp = []
                    async for d in c.iter_dialogs(limit=150):
                        tmp.append(d)
                    dialogs = tmp
                if dialogs is not None:
                    break
            except Exception as e:
                if is_kicked_error(e):
                    mark_account_kicked(target_key, str(e)[:80])
                    return []
                if attempt == 0:
                    acc_obj = next((a for a in accounts if a.get("key") == target_key), None)
                    if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                        await connect_single_account(acc_obj, force_new=True)
                        c = get_acc_client(target_key)

        items = []
        seen = set()
        for d in list(dialogs or []):
            entity = getattr(d, "entity", None) or d
            did = str(getattr(d, "id", None) or getattr(entity, "id", None) or "").strip()
            if not did or did in seen:
                continue
            seen.add(did)
            name = (
                getattr(d, "name", None)
                or getattr(d, "title", None)
                or getattr(entity, "title", None)
                or getattr(entity, "first_name", None)
                or did
            )
            dkind = _classify_dialog_kind(d, entity)
            items.append({"id": did, "name": str(name), "kind": dkind})

        if items:
            groups_by_acc[target_key] = items
            save_groups_cache()
            push_server_log("CHATS", f"دریافت {len(items)} چت برای {get_acc_label(target_key)}")
            emit_soroush_event(f"لیست چت‌ها ({len(items)}) دریافت شد")
    finally:
        _refreshing_keys.discard(target_key)

    all_items = groups_by_acc.get(target_key, [])
    if kind == "group":
        return [x for x in all_items if x.get("kind") == "group"]
    if kind == "private":
        return [x for x in all_items if x.get("kind") == "private"]
    return all_items


async def connect_single_account(acc_obj, force_new=False):
    acc_key = acc_obj["key"]
    if not SoroushClient or not StringSession:
        return False
    sess = (acc_obj.get("session") or "").strip()
    if not sess and not force_new:
        return False

    lock = get_conn_lock(acc_key)
    async with lock:
        if not force_new and is_acc_ready(acc_key):
            return True

        prev = clients_by_acc.get(acc_key, {}).get("client")
        if prev is not None and hasattr(prev, "disconnect"):
            try:
                await maybe_await(prev.disconnect(), timeout=4)
            except Exception:
                pass

        for attempt in range(2):
            try:
                c = SoroushClient(StringSession(sess)) if sess else SoroushClient(StringSession())
                t0 = time.perf_counter()
                await maybe_await(c.connect(), timeout=15)
                if sess and hasattr(c, "get_me"):
                    me = await maybe_await(c.get_me(), timeout=7)
                    if me is None and attempt == 0:
                        await asyncio.sleep(0.4)
                        continue
                    fname = getattr(me, "first_name", None) or ""
                    lname = getattr(me, "last_name", None) or ""
                    full_name = f"{fname} {lname}".strip() or acc_obj.get("name") or acc_obj.get("phone") or acc_key
                    acc_obj["name"] = str(full_name)
                    av = await try_fetch_avatar_data_url(c, me, fallback=acc_obj.get("avatar", ""))
                    if av:
                        acc_obj["avatar"] = av

                acc_obj["connected"] = True
                acc_obj["kicked"] = False
                clients_by_acc[acc_key] = {"client": c, "ready": True if sess else False}
                if acc_key == active_acc_key:
                    state["ping"] = f"{int((time.perf_counter() - t0) * 1000)} ms"
                    state["kicked_out"] = False
                    state["soroush_connected"] = bool(sess)
                    state["healer_status"] = "متصل مستقل روی سرور" if sess else "در انتظار ورود"
                if sess:
                    save_sessions()
                    push_server_log("CONN", f"اکانت {acc_obj.get('name') or acc_key} به سروش وصل شد")
                    emit_soroush_event(f"سروش مستقیم به سرور وصل شد ({acc_obj.get('name') or acc_key})")
                    if not groups_by_acc.get(acc_key):
                        asyncio.create_task(refresh_groups(acc_key, force_alive=False))
                return True
            except Exception as e:
                if is_kicked_error(e):
                    mark_account_kicked(acc_key, str(e)[:80])
                    return False
                if attempt == 0:
                    await asyncio.sleep(0.5)
                    continue
                return False
        return False


async def ensure_accounts_connected():
    connected_any = False
    for a in list(accounts):
        if a.get("session") and not a.get("kicked") and not is_acc_ready(a["key"]):
            ok = await connect_single_account(a)
            if ok:
                connected_any = True
    if connected_any:
        emit_soroush_event("اتصال مستقیم سرور به سروش برقرار شد")


async def check_acc_alive(acc_key):
    c = get_acc_client(acc_key)
    if not is_acc_ready(acc_key) or c is None:
        acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
        if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
            return await connect_single_account(acc_obj)
        return False
    if not hasattr(c, "get_me"):
        return True
    try:
        t0 = time.perf_counter()
        me = await maybe_await(c.get_me(), timeout=6)
        if acc_key == active_acc_key:
            state["ping"] = f"{int((time.perf_counter() - t0) * 1000)} ms"
        if me is not None:
            for a in accounts:
                if a.get("key") == acc_key:
                    a["connected"] = True
                    a["kicked"] = False
            if acc_key == active_acc_key:
                state["kicked_out"] = False
                state["soroush_connected"] = True
                state["healer_status"] = "متصل مستقل روی سرور"
        return True
    except Exception as e:
        if is_kicked_error(e):
            mark_account_kicked(acc_key, str(e)[:80])
            return False
        return True


async def do_send_code(phone):
    global active_acc_key
    phone = str(phone or "").strip()
    acc_key = norm_acc_key(phone) or f"acc_{len(accounts)+1}"
    active_acc_key = acc_key
    state["phone"] = phone
    state["kicked_out"] = False
    state["auth_msg"] = "در حال ارسال کد از طریق سرور..."
    push_server_log("AUTH", f"درخواست ارسال کد برای {phone}")

    if not any(a.get("key") == acc_key for a in accounts):
        accounts.append({
            "key": acc_key,
            "phone": phone,
            "name": phone,
            "avatar": "",
            "session": "",
            "connected": False,
            "kicked": False,
        })
    else:
        for a in accounts:
            if a.get("key") == acc_key:
                a["phone"] = phone or a.get("phone") or acc_key
                a["kicked"] = False

    emit_soroush_event(f"شماره {phone} ثبت شد")

    if not SoroushClient or not StringSession:
        state["auth_msg"] = "کتابخانه splusthon روی سرور نصب نیست."
        return

    last_err = None
    for attempt in range(3):
        try:
            prev = clients_by_acc.get(acc_key, {}).get("client")
            if prev is not None and hasattr(prev, "disconnect"):
                try:
                    await maybe_await(prev.disconnect(), timeout=4)
                except Exception:
                    pass

            c = SoroushClient(StringSession())
            clients_by_acc[acc_key] = {"client": c, "ready": False}
            await maybe_await(c.connect(), timeout=16)

            res = None
            sent_ok = False
            for fn_call in (
                lambda: c.send_code_request(phone) if hasattr(c, "send_code_request") else None,
                lambda: c.send_code(phone) if hasattr(c, "send_code") else None,
                lambda: c.sign_in(phone=phone) if hasattr(c, "sign_in") else None,
            ):
                coro = fn_call()
                if coro is not None:
                    try:
                        res = await maybe_await(coro, timeout=16)
                        sent_ok = True
                        break
                    except TypeError:
                        continue

            if not sent_ok:
                raise RuntimeError("متد ارسال کد در splusthon یافت نشد.")

            code_hash = getattr(res, "phone_code_hash", None)
            if not code_hash and isinstance(res, dict):
                code_hash = res.get("phone_code_hash")

            pending_auth_by_acc[acc_key] = {
                "phone": phone,
                "phone_code_hash": code_hash,
            }
            state["auth_msg"] = f"کد برای {phone} از طریق سرور ارسال شد؛ کد را وارد کنید."
            push_server_log("AUTH", f"کد تایید برای {phone} ارسال شد")
            return
        except Exception as e:
            last_err = e
            if attempt < 2:
                await asyncio.sleep(0.8)
                continue

    state["auth_msg"] = f"خطا در ارسال کد: {last_err or 'عدم پاسخ سرور'}"
    push_server_log("ERR", f"خطا در ارسال کد {phone}: {last_err}")


async def do_verify_code(code):
    global active_acc_key
    code = str(code or "").strip()
    acc_key = active_acc_key or norm_acc_key(state.get("phone"))
    pend = pending_auth_by_acc.get(acc_key) or {}
    phone = pend.get("phone") or state.get("phone", "").strip()
    phone_code_hash = pend.get("phone_code_hash")
    state["auth_msg"] = "در حال تأیید کد روی سرور..."

    try:
        c = get_acc_client(acc_key)
        if not c:
            if SoroushClient and StringSession:
                c = SoroushClient(StringSession())
                clients_by_acc[acc_key] = {"client": c, "ready": False}
                await maybe_await(c.connect(), timeout=15)
            else:
                raise RuntimeError("کلاینت آماده نیست.")

        signed = False
        attempts = []
        if phone_code_hash:
            attempts.extend([
                lambda: c.sign_in(phone=phone, code=code, phone_code_hash=phone_code_hash),
                lambda: c.sign_in(phone, code, phone_code_hash),
            ])
        attempts.extend([
            lambda: c.sign_in(phone=phone, code=code),
            lambda: c.sign_in(phone, code),
        ])

        last_type_err = None
        for fn in attempts:
            try:
                await maybe_await(fn(), timeout=15)
                signed = True
                break
            except TypeError as te:
                last_type_err = te
                continue

        if not signed and last_type_err:
            raise last_type_err

        sess = c.session.save() if getattr(c, "session", None) else ""
        clients_by_acc[acc_key] = {"client": c, "ready": True}
        pending_auth_by_acc.pop(acc_key, None)

        name = phone
        avatar_url = ""
        try:
            me = await maybe_await(c.get_me(), timeout=6)
            if me:
                fname = getattr(me, "first_name", None) or ""
                lname = getattr(me, "last_name", None) or ""
                full_n = f"{fname} {lname}".strip()
                if full_n:
                    name = str(full_n)
                avatar_url = await try_fetch_avatar_data_url(c, me, fallback="")
        except Exception:
            pass

        found = False
        for a in accounts:
            if a.get("key") == acc_key:
                a["phone"] = phone
                a["name"] = name
                if avatar_url:
                    a["avatar"] = avatar_url
                a["session"] = sess
                a["connected"] = True
                a["kicked"] = False
                found = True
                break
        if not found:
            accounts.append({
                "key": acc_key,
                "phone": phone,
                "name": name,
                "avatar": avatar_url,
                "session": sess,
                "connected": True,
                "kicked": False,
            })

        active_acc_key = acc_key
        save_sessions()
        state["kicked_out"] = False
        state["soroush_connected"] = True
        state["healer_status"] = "متصل مستقل روی سرور"
        state["auth_msg"] = f"اکانت {name} مستقیم به سرور متصل شد."
        push_server_log("AUTH", f"اکانت {name} ({phone}) با موفقیت وارد شد")
        emit_soroush_event(f"اکانت {name} به سرور وصل شد")
        try:
            await refresh_groups(acc_key, force_alive=False)
        except Exception:
            pass
    except Exception as e:
        state["auth_msg"] = f"خطا در تأیید کد: {e}"
        push_server_log("ERR", f"خطا در تایید کد {phone}: {e}")


async def find_channel_in_dialogs(acc_key, raw_chat):
    s = str(raw_chat or "").strip()
    abs_id = s.lstrip("-")
    core_id = abs_id[3:] if (abs_id.startswith("100") and len(abs_id) > 5) else abs_id
    candidates = peer_candidates(s)
    matched_name = ""
    c = get_acc_client(acc_key)

    if is_acc_ready(acc_key) and c is not None and hasattr(c, "get_dialogs"):
        try:
            dlgs = await maybe_await(c.get_dialogs(limit=150), timeout=8)
            for d in list(dlgs or []):
                entity = getattr(d, "entity", None) or d
                did_str = str(getattr(d, "id", None) or getattr(entity, "id", None) or "").strip()
                did_abs = did_str.lstrip("-")
                did_core = did_abs[3:] if (did_abs.startswith("100") and len(did_abs) > 5) else did_abs
                uname = str(getattr(entity, "username", None) or "").lstrip("@").strip()
                title = str(
                    getattr(d, "name", None)
                    or getattr(d, "title", None)
                    or getattr(entity, "title", None)
                    or getattr(entity, "first_name", None)
                    or ""
                ).strip()

                if (abs_id and (abs_id == did_abs or (core_id and core_id == did_core))) or (
                    uname and s.lstrip("@").lower() == uname.lower()
                ):
                    matched_name = title
                    if did_str and did_abs.isdigit():
                        for v in peer_candidates(did_str):
                            if v not in candidates:
                                candidates.insert(0, v)
                    break
        except Exception as e:
            if is_kicked_error(e):
                mark_account_kicked(acc_key, str(e)[:80])

    return candidates, matched_name


async def fetch_single_message(acc_key, raw_chat, msg_id):
    peer_cands, channel_name = await find_channel_in_dialogs(acc_key, raw_chat)
    resolved_chat = str(peer_cands[0]) if peer_cands else clean_target(raw_chat)
    c = get_acc_client(acc_key)
    if not is_acc_ready(acc_key) or c is None or not hasattr(c, "get_messages"):
        return None, resolved_chat, channel_name

    for peer in peer_cands:
        try:
            res = await maybe_await(c.get_messages(peer, ids=int(msg_id)), timeout=7)
            if res is not None:
                if isinstance(res, (list, tuple)):
                    for item in res:
                        if item is not None:
                            return item, str(peer), channel_name
                else:
                    return res, str(peer), channel_name
        except Exception as e:
            if is_kicked_error(e):
                mark_account_kicked(acc_key, str(e)[:80])
                return None, resolved_chat, channel_name
            continue

    for peer in peer_cands:
        try:
            hist = await maybe_await(c.get_messages(peer, limit=60), timeout=7)
            if isinstance(hist, (list, tuple)):
                for item in hist:
                    if get_msg_id_val(item) == int(msg_id):
                        return item, str(peer), channel_name
        except Exception as e:
            if is_kicked_error(e):
                mark_account_kicked(acc_key, str(e)[:80])
                return None, resolved_chat, channel_name
            continue

    return None, resolved_chat, channel_name


async def read_channel_message_from_link(acc_key, link_raw):
    raw_chat, msg_id, clean_link = parse_splus_link(link_raw)
    msg_obj, resolved_chat_id, channel_name = await fetch_single_message(acc_key, raw_chat, msg_id)
    found_text = extract_msg_text(msg_obj)
    chat_display = channel_name or resolved_chat_id
    source_label = (
        f"پیام #{msg_id} از چت «{chat_display}» پیدا شد"
        if found_text
        else f"پیام #{msg_id} در چت «{chat_display}» (متن را تایید یا تکمیل کنید)"
    )
    note = ""
    if not found_text:
        if is_acc_ready(acc_key):
            note = f"متن مستقیم پیام #{msg_id} خوانده نشد؛ متن را وارد کن و «تایید محتوای پیام» بزن."
        else:
            note = "اکانت متصل نیست؛ متن را وارد کن و «تایید محتوای پیام» بزن."

    return {
        "ok": True,
        "chat_id": resolved_chat_id,
        "channel_name": chat_display,
        "msg_id": int(msg_id),
        "link": clean_link,
        "source_label": source_label,
        "text": found_text,
        "note": note,
    }


async def send_reply_message(c, peer_or_list, text_payload, reply_to_id):
    peers = peer_or_list if isinstance(peer_or_list, (list, tuple)) else peer_candidates(peer_or_list)
    last_err = None
    for peer in peers:
        for kw_name in ("reply_to", "reply_to_msg_id"):
            try:
                await maybe_await(c.send_message(peer, text_payload, **{kw_name: int(reply_to_id)}), timeout=6)
                return None
            except TypeError as te:
                last_err = te
                continue
            except Exception as e:
                last_err = e
                if is_kicked_error(e):
                    raise
                break
        try:
            await maybe_await(c.send_message(peer, text_payload), timeout=6)
            return None
        except Exception as e2:
            last_err = e2
            if is_kicked_error(e2):
                raise
            continue
    raise last_err if last_err else RuntimeError("ریپلای ارسال نشد.")


async def execute_job_step(job, raw_target, pre_text=None):
    acc_key = job.get("acc_key") or resolve_acc_key("")
    send_lock = get_send_lock(acc_key)

    async with send_lock:
        c = get_acc_client(acc_key)
        if not is_acc_ready(acc_key) or c is None:
            acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
            if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                await connect_single_account(acc_obj)
                c = get_acc_client(acc_key)
        if not is_acc_ready(acc_key) or c is None:
            raise RuntimeError("در حال اتصال مجدد مستقیم روی سرور...")

        mode = job.get("mode") or "spam"
        payload = str(pre_text if pre_text is not None else (job.get("payload") or ""))
        dst_cands = peer_candidates(raw_target)
        if not dst_cands:
            raise ValueError("مقصد نامعتبر است.")

        if mode == "reply":
            reply_msg_id = int(job.get("msg_id") or 0)
            if reply_msg_id <= 0:
                raise ValueError("شناسه پیام برای ریپلای معتبر نیست.")
            await send_reply_message(c, dst_cands, payload, reply_msg_id)
            add_log(job, f"REPLY OK -> {clean_target(raw_target)} (#{reply_msg_id})")
            return

        if mode == "forward":
            src_cands = peer_candidates(job.get("source_chat")) if job.get("source_chat") else []
            msg_id = int(job.get("msg_id") or 0)
            sent_ok = False
            last_err = None

            if src_cands and msg_id > 0:
                for fn_name in ("forward_messages", "forward_message"):
                    fn = getattr(c, fn_name, None)
                    if not callable(fn):
                        continue
                    for dst_p in dst_cands:
                        for src_p in src_cands:
                            for call_fn in (
                                lambda: fn(dst_p, msg_id, from_peer=src_p),
                                lambda: fn(dst_p, [msg_id], from_peer=src_p),
                            ):
                                try:
                                    await maybe_await(call_fn(), timeout=6)
                                    sent_ok = True
                                    add_log(job, f"FWD OK -> {clean_target(raw_target)} (#{msg_id})")
                                    break
                                except TypeError:
                                    continue
                                except Exception as e:
                                    last_err = e
                                    if is_kicked_error(e):
                                        raise
                            if sent_ok:
                                break
                        if sent_ok:
                            break
                    if sent_ok:
                        break

            if not sent_ok and payload.strip():
                for dst_p in dst_cands:
                    try:
                        await maybe_await(c.send_message(dst_p, payload), timeout=6)
                        sent_ok = True
                        add_log(job, f"FWD/MSG OK -> {clean_target(raw_target)} (#{msg_id})")
                        break
                    except Exception as e:
                        last_err = e
                        if is_kicked_error(e):
                            raise

            if not sent_ok:
                raise last_err if last_err else RuntimeError("فوروارد انجام نشد.")
            return

        last_err = None
        for peer in dst_cands:
            try:
                await maybe_await(c.send_message(peer, payload), timeout=6)
                add_log(job, f"SEND OK -> {clean_target(raw_target)}")
                return
            except Exception as e:
                last_err = e
                if is_kicked_error(e):
                    raise
        raise last_err if last_err else RuntimeError("ارسال پیام ناموفق بود.")


async def run_job_worker(job):
    last_sent_at = None

    while job in jobs:
        if not job.get("running"):
            last_sent_at = None
            await asyncio.sleep(0.05)
            continue

        delay_sec = parse_delay_seconds(job.get("delay_sec"), job.get("speed_ms"))
        job["delay_sec"] = delay_sec
        job["speed_ms"] = int(round(delay_sec * 1000))

        max_c = max(0, int(job.get("max_count") or 0))
        ok_c = max(0, int(job.get("ok") or 0))
        if max_c > 0 and ok_c >= max_c:
            job["running"] = False
            job["remaining_count"] = 0
            job["heal_state"] = "completed"
            add_log(job, f"DONE -> تعداد تعیین‌شده ({max_c}) تکمیل شد")
            save_jobs()
            continue

        now_m = time.monotonic()
        if last_sent_at is not None:
            elapsed = now_m - last_sent_at
            if elapsed < delay_sec:
                wait_s = min(0.05, delay_sec - elapsed)
                await asyncio.sleep(max(0.005, wait_s))
                continue

        # تنظیم دقیق زمان ارسال فعلی به عنوان مرجع فاصله زمانی بعدی
        last_sent_at = time.monotonic()

        acc_key = job.get("acc_key") or resolve_acc_key("")
        if not is_acc_ready(acc_key):
            acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
            if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                await connect_single_account(acc_obj)
            if not is_acc_ready(acc_key):
                job["heal_state"] = "reconnecting-server"
                job["last_error"] = "تلاش خودکار سرور برای حفظ اتصال..."
                continue

        targets = [clean_target(x) for x in (job.get("targets") or [])[:MAX_TARGETS_PER_JOB] if clean_target(x)]
        if not targets:
            job["running"] = False
            add_log(job, "STOP -> مقصد معتبر نیست")
            save_jobs()
            continue

        idx = int(job.get("t_idx") or 0) % len(targets)
        current_target = targets[idx]
        chosen_text = pick_next_job_text(job)

        t_start = time.perf_counter()
        try:
            await execute_job_step(job, current_target, pre_text=chosen_text)
            step_ms = int((time.perf_counter() - t_start) * 1000)
            ok_c = int(job.get("ok") or 0) + 1
            job["ok"] = ok_c
            job["remaining_count"] = max(0, max_c - ok_c) if max_c > 0 else 0
            job["t_idx"] = (idx + 1) % len(targets)
            job["sent_burst"] = int(job.get("sent_burst") or 0) + 1
            job["last_step_ms"] = step_ms
            job["effective_delay_ms"] = max(step_ms, int(round(delay_sec * 1000)))
            job["heal_state"] = f"هر {delay_sec:g} ثانیه" + (f" | باقی‌مانده: {job['remaining_count']}" if max_c > 0 else "")
            job["last_error"] = ""

            if max_c > 0 and ok_c >= max_c:
                job["running"] = False
                job["heal_state"] = "completed"
                add_log(job, f"DONE -> تعداد تعیین‌شده ({max_c}) تکمیل شد")
            save_jobs()
        except Exception as e:
            step_ms = int((time.perf_counter() - t_start) * 1000)
            err_txt = str(e)
            if is_kicked_error(err_txt):
                mark_account_kicked(acc_key, err_txt[:80])
                continue
            job["fail"] = int(job.get("fail") or 0) + 1
            job["last_step_ms"] = step_ms
            job["effective_delay_ms"] = max(step_ms, int(round(delay_sec * 1000)))
            job["last_error"] = err_txt[:90]
            job["t_idx"] = (idx + 1) % len(targets)
            add_log(job, f"RETRY ({step_ms}ms) -> {err_txt[:70]}")
            save_jobs()


async def watcher_loop():
    tick = 0
    await ensure_accounts_connected()

    while True:
        try:
            await asyncio.sleep(1.0)
            tick += 1
            if tick % 20 == 0:
                await ensure_accounts_connected()
            if tick % 30 == 0:
                save_sessions()
                save_jobs()
                if groups_by_acc:
                    save_groups_cache()
        except Exception:
            await asyncio.sleep(1.0)


async def supervisor():
    active = {}
    asyncio.create_task(watcher_loop())
    while True:
        try:
            ids = {j["id"] for j in jobs}
            for k in list(active.keys()):
                if k not in ids or active[k].done():
                    active.pop(k, None)
            for j in list(jobs):
                if j["id"] not in active:
                    active[j["id"]] = asyncio.create_task(run_job_worker(j))
        except Exception:
            pass
        await asyncio.sleep(0.25)


async def async_main():
    global bot_loop
    bot_loop = asyncio.get_running_loop()
    push_server_log("SYS", "موتور صف و اتصال سروش روی سرور راه‌اندازی شد")
    asyncio.create_task(supervisor())
    while True:
        await asyncio.sleep(5)


def start_bot_thread():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    while True:
        try:
            loop.run_until_complete(async_main())
        except Exception as ex:
            push_server_log("ERR", f"ریست حلقه بات: {ex}")
            time.sleep(0.4)


@app.route("/")
@app.route("/health")
def health():
    return "OK", 200


@app.route("/api/hello")
def api_hello():
    cur_key = resolve_acc_key(request.args.get("acc_key") or "")
    if cur_key and not is_acc_ready(cur_key):
        schedule_bg(ensure_accounts_connected())
    if cur_key and not groups_by_acc.get(cur_key):
        schedule_bg(refresh_groups(cur_key, force_alive=True))
    return jsonify({
        "ok": True,
        "returning": True,
        "active_acc_key": cur_key,
        "event_seq": event_seq,
        "event_notice": state["event_notice"],
    })


@app.route("/api/soroush_ping")
def api_soroush_ping():
    cur_key = resolve_acc_key(request.args.get("acc_key") or "")
    if cur_key and not is_acc_ready(cur_key):
        fut = run_async(ensure_accounts_connected())
        if fut:
            try:
                fut.result(timeout=7)
            except Exception:
                pass
    return jsonify({
        "ok": True,
        "soroush_connected": is_acc_ready(cur_key) if cur_key else False,
        "event_seq": event_seq,
        "event_notice": state["event_notice"] or "سروش وصل است",
    })


@app.route("/api/send_phone")
def api_send_phone():
    phone = (request.args.get("phone") or "").strip()
    fut = run_async(do_send_code(phone))
    if fut:
        try:
            fut.result(timeout=25)
        except Exception:
            pass
    return jsonify({"ok": True, "auth_msg": state["auth_msg"], "active_acc_key": active_acc_key, "event_seq": event_seq})


@app.route("/api/verify_code")
def api_verify_code():
    code = (request.args.get("code") or "").strip()
    fut = run_async(do_verify_code(code))
    if fut:
        try:
            fut.result(timeout=20)
        except Exception:
            pass
    return jsonify({
        "ok": True,
        "auth_msg": state["auth_msg"],
        "active_acc_key": active_acc_key,
        "event_seq": event_seq,
        "event_notice": state["event_notice"],
    })


@app.route("/api/switch_account")
def api_switch_account():
    global active_acc_key
    key = norm_acc_key(request.args.get("key") or "")
    for a in accounts:
        if a.get("key") == key:
            active_acc_key = key
            state["phone"] = a.get("phone", "")
            state["kicked_out"] = bool(a.get("kicked"))
            state["soroush_connected"] = is_acc_ready(key)
            state["auth_msg"] = f"اکانت فعال: {a.get('name') or a.get('phone')}"
            push_server_log("ACC", f"تغییر اکانت فعال به {a.get('name') or a.get('phone')}")
            emit_soroush_event(f"نمایش اکانت تغییر کرد به {a.get('name') or a.get('phone')}")
            save_sessions()
            if not groups_by_acc.get(key):
                fut = run_async(refresh_groups(key))
                if fut:
                    try:
                        fut.result(timeout=6)
                    except Exception:
                        pass
            return jsonify({
                "ok": True,
                "active_acc_key": active_acc_key,
                "groups": groups_by_acc.get(key, []),
                "event_seq": event_seq,
            })
    return jsonify({"ok": False, "msg": "اکانت پیدا نشد."})


@app.route("/api/del_account")
def api_del_account():
    global active_acc_key
    idx = int(request.args.get("index", -1))
    removed = None
    if 0 <= idx < len(accounts):
        removed = accounts.pop(idx)
    if removed:
        rkey = removed["key"]
        clients_by_acc.pop(rkey, None)
        groups_by_acc.pop(rkey, None)
        save_groups_cache()
        jobs[:] = [j for j in jobs if j.get("acc_key") != rkey]
        save_jobs()
        push_server_log("ACC", f"اکانت {removed.get('name') or rkey} حذف شد")
    active_acc_key = accounts[0]["key"] if accounts else ""
    save_sessions()
    state["soroush_connected"] = is_acc_ready(active_acc_key) if active_acc_key else False
    state["kicked_out"] = False
    state["healer_status"] = "حذف‌شده"
    emit_soroush_event("لیست اکانت‌ها بروز شد")
    return jsonify({"ok": True, "active_acc_key": active_acc_key, "event_seq": event_seq})


@app.route("/api/groups")
def api_groups():
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    kind = (request.args.get("kind") or "all").strip().lower()
    if kind not in ("all", "group", "private"):
        kind = "all"
    fut = run_async(refresh_groups(acc_key, kind=kind))
    if fut:
        try:
            res = fut.result(timeout=8)
            if isinstance(res, list) and res:
                return jsonify(res)
        except Exception:
            pass
    cached = groups_by_acc.get(acc_key, [])
    if kind == "group":
        return jsonify([x for x in cached if x.get("kind") == "group"])
    if kind == "private":
        return jsonify([x for x in cached if x.get("kind") == "private"])
    return jsonify(cached)


@app.route("/api/fetch_msg")
def api_fetch_msg():
    link = (request.args.get("link") or "").strip()
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    if not link:
        return jsonify({"ok": False, "msg": "لینک پیام را وارد کنید."})
    fut = run_async(read_channel_message_from_link(acc_key, link))
    if fut:
        try:
            return jsonify(fut.result(timeout=12))
        except Exception as e:
            return jsonify({"ok": False, "msg": str(e)})
    raw_chat, msg_id, clean_link = parse_splus_link(link)
    return jsonify({
        "ok": True,
        "chat_id": raw_chat,
        "channel_name": raw_chat,
        "msg_id": msg_id,
        "link": clean_link,
        "source_label": f"پیام #{msg_id} از چت {raw_chat}",
        "text": "",
        "note": "متن از سرور برنگشت؛ متن را وارد کن و «تایید محتوای پیام» بزن.",
    })


@app.route("/api/add_job")
def api_add_job():
    global job_seq
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    if not is_acc_ready(acc_key):
        acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
        if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
            fut = run_async(connect_single_account(acc_obj))
            if fut:
                try:
                    fut.result(timeout=8)
                except Exception:
                    pass
    if not is_acc_ready(acc_key):
        return jsonify({"ok": False, "msg": "اکانت انتخاب‌شده به سرور متصل نیست؛ کمی صبر کن و دوباره بزن."})

    mode = (request.args.get("mode") or "spam").strip().lower()
    if mode not in ("spam", "forward", "reply"):
        mode = "spam"

    texts = parse_multi_texts(request.args.get("texts") or request.args.get("payload") or "")
    payload = texts[0] if texts else (request.args.get("payload") or "")
    raw_link = (request.args.get("link") or "").strip()
    raw_targets = (request.args.get("targets") or "").strip()

    parsed_chat = ""
    parsed_msg_id = 0
    if raw_link:
        parsed_chat, parsed_msg_id, _ = parse_splus_link(raw_link)

    msg_id = int(request.args.get("msg_id") or parsed_msg_id or 0)
    src_chat = clean_target(request.args.get("source_chat") or parsed_chat or "")

    if mode == "reply":
        reply_target_raw = raw_targets or src_chat
        targets = [clean_target(x) for x in re.split(r"[,\n]+", reply_target_raw) if clean_target(x)][:MAX_TARGETS_PER_JOB]
        if not targets:
            return jsonify({"ok": False, "msg": "چت مقصد ریپلای یافت نشد؛ لینک پیام را بررسی کنید."})
        if msg_id <= 0:
            return jsonify({"ok": False, "msg": "شناسه پیام برای ریپلای معتبر نیست."})
        if not payload.strip():
            return jsonify({"ok": False, "msg": "متن ریپلای را وارد یا تایید کنید."})
    elif mode == "forward":
        targets = [clean_target(x) for x in re.split(r"[,\n]+", raw_targets) if clean_target(x)][:MAX_TARGETS_PER_JOB]
        if not targets:
            return jsonify({"ok": False, "msg": "مقصد معتبر وارد کنید."})
        if not payload.strip() and msg_id <= 0:
            return jsonify({"ok": False, "msg": "ابتدا لینک پیام را خوانده و تأیید کنید."})
    else:
        targets = [clean_target(x) for x in re.split(r"[,\n]+", raw_targets) if clean_target(x)][:MAX_TARGETS_PER_JOB]
        if not targets:
            return jsonify({"ok": False, "msg": "مقصد معتبر وارد کنید."})
        if not payload.strip():
            return jsonify({"ok": False, "msg": "متن پیام خالی است."})

    job_seq += 1
    acc_label = get_acc_label(acc_key)
    delay_sec = parse_delay_seconds(request.args.get("delay_sec"), request.args.get("speed_ms"))
    speed_ms = int(round(delay_sec * 1000))
    max_count = max(0, int(request.args.get("max_count") or 0))

    job = {
        "id": str(job_seq),
        "acc_key": acc_key,
        "acc_label": acc_label,
        "mode": mode,
        "source_chat": src_chat,
        "msg_id": msg_id,
        "link": raw_link,
        "texts": texts if texts else ([payload] if payload else []),
        "payload": payload,
        "text_idx": 0,
        "targets": targets,
        "t_idx": 0,
        "sent_burst": 0,
        "delay_sec": delay_sec,
        "speed_ms": speed_ms,
        "last_step_ms": 0,
        "effective_delay_ms": speed_ms,
        "max_count": max_count,
        "remaining_count": max_count,
        "running": True,
        "heal_state": f"هر {delay_sec:g} ثانیه" + (f" | باقی‌مانده: {max_count}" if max_count > 0 else ""),
        "last_error": "",
        "ok": 0,
        "fail": 0,
        "logs": [f"[{now_str()}] registered ({mode}) | interval={delay_sec:g}s | count={max_count or '∞'}"],
    }
    jobs.append(job)
    save_jobs()
    push_server_log("JOB", f"تسک #{job['id']} ({mode}) با فاصله {delay_sec:g}s و تعداد {max_count or '∞'} روی سرور ثبت شد")
    emit_soroush_event(f"تسک #{job['id']} روی سرور ثبت و شروع شد")
    return jsonify({"ok": True, "msg": f"تسک #{job['id']} روی سرور ثبت شد و هر {delay_sec:g} ثانیه اجرا می‌شود."})


@app.route("/api/job_ctrl")
def api_job_ctrl():
    jid = (request.args.get("id") or "").strip()
    act = (request.args.get("act") or "").strip()
    for j in jobs:
        if j["id"] == jid:
            if act == "toggle":
                if not j.get("running"):
                    max_c = max(0, int(j.get("max_count") or 0))
                    ok_c = max(0, int(j.get("ok") or 0))
                    if max_c > 0 and ok_c >= max_c:
                        j["max_count"] = ok_c + max_c
                        j["remaining_count"] = max_c
                    j_acc = j.get("acc_key") or resolve_acc_key("")
                    if not is_acc_ready(j_acc):
                        acc_obj = next((a for a in accounts if a.get("key") == j_acc), None)
                        if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                            fut = run_async(connect_single_account(acc_obj))
                            if fut:
                                try:
                                    fut.result(timeout=6)
                                except Exception:
                                    pass
                j["running"] = not j.get("running", False)
                d_sec = parse_delay_seconds(j.get("delay_sec"), j.get("speed_ms"))
                rem = max(0, int(j.get("max_count") or 0) - int(j.get("ok") or 0)) if int(j.get("max_count") or 0) > 0 else 0
                j["heal_state"] = (f"هر {d_sec:g} ثانیه" + (f" | باقی‌مانده: {rem}" if int(j.get("max_count") or 0) > 0 else "")) if j["running"] else "paused"
                push_server_log("JOB", f"وضعیت تسک #{jid}: {'فعال' if j['running'] else 'متوقف'}")
            elif act == "delete":
                jobs.remove(j)
                push_server_log("JOB", f"تسک #{jid} حذف شد")
            break
    save_jobs()
    emit_soroush_event("لیست تسک‌های سرور بروز شد")
    return jsonify({"ok": True})


@app.route("/api/clear_logs")
def api_clear_logs():
    server_logs.clear()
    push_server_log("SYS", "ترمینال سرور پاک‌سازی شد")
    return jsonify({"ok": True})


@app.route("/api/state")
def api_state():
    if psutil:
        try:
            state["cpu"] = str(int(psutil.cpu_percent(interval=None)))
            state["ram"] = str(int(psutil.virtual_memory().percent))
        except Exception:
            pass

    cur_acc = get_active_account()
    cur_key = cur_acc["key"] if cur_acc else ""
    cur_ready = is_acc_ready(cur_key) if cur_key else False
    cur_kicked = bool(cur_acc.get("kicked")) if cur_acc else False
    cur_groups = groups_by_acc.get(cur_key, [])

    if cur_key and not cur_ready and not cur_kicked:
        schedule_bg(ensure_accounts_connected())
    if cur_key and not cur_groups and cur_ready:
        schedule_bg(refresh_groups(cur_key, force_alive=False))

    acc_list_out = [
        {
            "key": a["key"],
            "name": a["name"],
            "phone": a["phone"],
            "avatar": a.get("avatar", ""),
            "connected": is_acc_ready(a["key"]),
            "kicked": bool(a.get("kicked")),
            "active": a["key"] == cur_key,
        }
        for a in accounts
    ]

    jobs_clean = []
    for j in jobs:
        item = {k: v for k, v in j.items() if not str(k).startswith("_")}
        max_c = max(0, int(item.get("max_count") or 0))
        ok_c = max(0, int(item.get("ok") or 0))
        d_sec = parse_delay_seconds(item.get("delay_sec"), item.get("speed_ms"))
        item["delay_sec"] = d_sec
        item["remaining_count"] = max(0, max_c - ok_c) if max_c > 0 else 0
        jobs_clean.append(item)

    return jsonify({
        "ping": state["ping"],
        "cpu": state["cpu"],
        "ram": state["ram"],
        "healer_status": state["healer_status"],
        "soroush_connected": cur_ready,
        "kicked_out": cur_kicked,
        "auth_msg": state["auth_msg"],
        "event_seq": event_seq,
        "event_notice": state["event_notice"],
        "active_acc_key": cur_key,
        "accounts": acc_list_out,
        "groups": cur_groups,
        "jobs": jobs_clean,
        "server_logs": list(server_logs),
    })


accounts[:] = load_sessions()
groups_by_acc.update(load_groups_cache())
loaded_jobs = load_jobs()
jobs[:] = loaded_jobs if isinstance(loaded_jobs, list) else []
push_server_log("SYS", f"سرور آماده است | اکانت‌ها: {len(accounts)} | تسک‌ها: {len(jobs)}")

Thread(target=start_bot_thread, daemon=True).start()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, threaded=True)
