import asyncio
import json
import os
import re
import time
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

KICK_KEYWORDS = (
    "session_revoked",
    "auth_key_unregistered",
    "session expired",
    "session_expired",
    "user_deactivated",
    "logged out",
    "log out",
)

SESSION_ID_KEYWORDS = (
    "wrong session id",
    "security error while unpacking",
    "session id",
    "bad msg notification",
)

app = Flask(__name__)

accounts = []
active_acc_key = ""

groups_by_acc = {}
jobs = []
clients_by_acc = {}
pending_auth_by_acc = {}
_acc_locks = {}
_resolved_peer_cache = {}

job_seq = 100
event_seq = 1
_refreshing_keys = set()

state = {
    "ping": "10 ms",
    "cpu": "0",
    "ram": "0",
    "auth_msg": "آماده ورود شماره",
    "phone": "",
    "healer_status": "متصل مستقل روی سرور",
    "soroush_connected": False,
    "kicked_out": False,
    "event_notice": "",
}

bot_loop = None


@app.after_request
def add_cors(resp):
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Headers"] = "*"
    resp.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    return resp


def now_str():
    return datetime.now().strftime("%H:%M:%S")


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


def get_acc_lock(acc_key):
    k = norm_acc_key(acc_key) or "default"
    lk = _acc_locks.get(k)
    if lk is None:
        lk = asyncio.Lock()
        _acc_locks[k] = lk
    return lk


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
    logs.append(f"[{now_str()}] {text}")
    job["logs"] = logs[-25:]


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
            j.setdefault("speed_ms", 1000)
            j.setdefault("last_step_ms", 0)
            j.setdefault("effective_delay_ms", int(j.get("speed_ms") or 1000))
            j.setdefault("heal_state", "running-server" if j.get("running") else "paused")
            j.setdefault("last_error", "")
            j.setdefault("ok", 0)
            j.setdefault("fail", 0)
            j.setdefault("logs", [])
            if j.get("running"):
                add_log(j, "SERVER-RESUME -> ادامه مستقیم روی سرور")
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


def peer_candidates(raw, acc_key=""):
    base = clean_target(raw)
    if not base:
        return []
    out = []
    cached = _resolved_peer_cache.get((acc_key, base))
    if cached is not None:
        out.append(cached)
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
        if base not in out:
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


async def maybe_await(res, timeout=6):
    if asyncio.iscoroutine(res):
        return await asyncio.wait_for(res, timeout=timeout)
    return res


def is_kicked_error(err):
    txt = str(err or "").lower()
    return any(k in txt for k in KICK_KEYWORDS)


def is_session_id_error(err):
    txt = str(err or "").lower()
    return any(k in txt for k in SESSION_ID_KEYWORDS)


async def _close_client_clean(client_obj):
    if client_obj is None:
        return
    for attr in ("disconnect", "close"):
        fn = getattr(client_obj, attr, None)
        if callable(fn):
            try:
                await maybe_await(fn(), timeout=4)
            except Exception:
                pass
    for sess_attr in ("_client_session", "client_session", "_session"):
        sub = getattr(client_obj, sess_attr, None)
        close_fn = getattr(sub, "close", None)
        if callable(close_fn):
            try:
                await maybe_await(close_fn(), timeout=3)
            except Exception:
                pass


def mark_account_kicked(acc_key, reason="اکانت از سشن خارج شد."):
    for a in accounts:
        if a.get("key") == acc_key:
            a["connected"] = False
            a["kicked"] = True
            a["session"] = ""
    clients_by_acc.pop(acc_key, None)
    save_sessions()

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
        if force_alive:
            alive = await check_acc_alive(target_key)
            if not alive:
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
                if is_session_id_error(e):
                    acc_obj = next((a for a in accounts if a.get("key") == target_key), None)
                    if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                        await connect_single_account(acc_obj, force_reconnect=True)
                        c = get_acc_client(target_key)
                elif attempt == 0:
                    acc_obj = next((a for a in accounts if a.get("key") == target_key), None)
                    if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                        await connect_single_account(acc_obj)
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
            emit_soroush_event(f"لیست چت‌ها ({len(items)}) دریافت شد")
    finally:
        _refreshing_keys.discard(target_key)

    all_items = groups_by_acc.get(target_key, [])
    if kind == "group":
        return [x for x in all_items if x.get("kind") == "group"]
    if kind == "private":
        return [x for x in all_items if x.get("kind") == "private"]
    return all_items


async def connect_single_account(acc_obj, force_new=False, force_reconnect=False):
    acc_key = acc_obj["key"]
    if not SoroushClient or not StringSession:
        return False
    sess = (acc_obj.get("session") or "").strip()
    if not sess and not force_new:
        return False

    async with get_acc_lock(acc_key):
        if sess and not force_new and not force_reconnect and is_acc_ready(acc_key):
            return True

        prev = clients_by_acc.get(acc_key, {}).get("client")
        clients_by_acc[acc_key] = {"client": prev, "ready": False}
        await _close_client_clean(prev)

        for attempt in range(2):
            try:
                c = SoroushClient(StringSession(sess)) if sess else SoroushClient(StringSession())
                t0 = time.perf_counter()
                await maybe_await(c.connect(), timeout=14)
                if sess and hasattr(c, "get_me"):
                    me = await maybe_await(c.get_me(), timeout=6)
                    if me is None and attempt == 0:
                        await _close_client_clean(c)
                        await asyncio.sleep(0.3)
                        continue
                    name = getattr(me, "first_name", None) or acc_obj.get("name") or acc_obj.get("phone") or acc_key
                    acc_obj["name"] = str(name)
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
                    emit_soroush_event(f"سروش مستقیم به سرور وصل شد ({acc_obj.get('name') or acc_key})")
                    if not groups_by_acc.get(acc_key):
                        asyncio.create_task(refresh_groups(acc_key, force_alive=False))
                return True
            except Exception as e:
                if is_kicked_error(e):
                    mark_account_kicked(acc_key, str(e)[:80])
                    return False
                if attempt == 0:
                    await asyncio.sleep(0.4)
                    continue
                clients_by_acc.pop(acc_key, None)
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
        me = await maybe_await(c.get_me(), timeout=5)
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
        if is_session_id_error(e):
            acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
            if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                await connect_single_account(acc_obj, force_reconnect=True)
                return is_acc_ready(acc_key)
        acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
        if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
            asyncio.create_task(connect_single_account(acc_obj))
        return True


async def do_send_code(phone):
    global active_acc_key
    phone = str(phone or "").strip()
    acc_key = norm_acc_key(phone) or f"acc_{len(accounts)+1}"
    active_acc_key = acc_key
    state["phone"] = phone
    state["kicked_out"] = False
    state["auth_msg"] = "در حال ارسال کد از طریق سرور..."

    if not any(a.get("key") == acc_key for a in accounts):
        accounts.append({
            "key": acc_key,
            "phone": phone,
            "name": phone,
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

    async with get_acc_lock(acc_key):
        last_err = None
        for attempt in range(3):
            try:
                prev = clients_by_acc.get(acc_key, {}).get("client")
                await _close_client_clean(prev)

                c = SoroushClient(StringSession())
                clients_by_acc[acc_key] = {"client": c, "ready": False}
                await maybe_await(c.connect(), timeout=15)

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
                            res = await maybe_await(coro, timeout=15)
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
                return
            except Exception as e:
                last_err = e
                if attempt < 2:
                    await asyncio.sleep(0.7)
                    continue

        state["auth_msg"] = f"خطا در ارسال کد: {last_err or 'عدم پاسخ سرور'}"


async def do_verify_code(code):
    global active_acc_key
    code = str(code or "").strip()
    acc_key = active_acc_key or norm_acc_key(state.get("phone"))
    pend = pending_auth_by_acc.get(acc_key) or {}
    phone = pend.get("phone") or state.get("phone", "").strip()
    phone_code_hash = pend.get("phone_code_hash")
    state["auth_msg"] = "در حال تأیید کد روی سرور..."

    async with get_acc_lock(acc_key):
        try:
            c = get_acc_client(acc_key)
            if not c:
                if SoroushClient and StringSession:
                    c = SoroushClient(StringSession())
                    clients_by_acc[acc_key] = {"client": c, "ready": False}
                    await maybe_await(c.connect(), timeout=14)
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
                    await maybe_await(fn(), timeout=14)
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
            try:
                me = await maybe_await(c.get_me(), timeout=5)
                if me and getattr(me, "first_name", None):
                    name = str(me.first_name)
            except Exception:
                pass

            found = False
            for a in accounts:
                if a.get("key") == acc_key:
                    a["phone"] = phone
                    a["name"] = name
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
            emit_soroush_event(f"اکانت {name} به سرور وصل شد")
            try:
                await refresh_groups(acc_key, force_alive=False)
            except Exception:
                pass
        except Exception as e:
            state["auth_msg"] = f"خطا در تأیید کد: {e}"


async def find_channel_in_dialogs(acc_key, raw_chat):
    s = str(raw_chat or "").strip()
    abs_id = s.lstrip("-")
    core_id = abs_id[3:] if (abs_id.startswith("100") and len(abs_id) > 5) else abs_id
    candidates = peer_candidates(s, acc_key)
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
                        for v in peer_candidates(did_str, acc_key):
                            if v not in candidates:
                                candidates.insert(0, v)
                    break
        except Exception as e:
            if is_kicked_error(e):
                mark_account_kicked(acc_key, str(e)[:80])
            elif is_session_id_error(e):
                acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
                if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                    await connect_single_account(acc_obj, force_reconnect=True)

    return candidates, matched_name


async def fetch_single_message(acc_key, raw_chat, msg_id):
    peer_cands, channel_name = await find_channel_in_dialogs(acc_key, raw_chat)
    resolved_chat = str(peer_cands[0]) if peer_cands else clean_target(raw_chat)
    c = get_acc_client(acc_key)
    if not is_acc_ready(acc_key) or c is None or not hasattr(c, "get_messages"):
        return None, resolved_chat, channel_name

    for peer in peer_cands:
        try:
            res = await maybe_await(c.get_messages(peer, ids=int(msg_id)), timeout=6)
            if res is not None:
                _resolved_peer_cache[(acc_key, clean_target(raw_chat))] = peer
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
            if is_session_id_error(e):
                acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
                if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                    await connect_single_account(acc_obj, force_reconnect=True)
                break
            continue

    for peer in peer_cands:
        try:
            hist = await maybe_await(c.get_messages(peer, limit=60), timeout=6)
            if isinstance(hist, (list, tuple)):
                for item in hist:
                    if get_msg_id_val(item) == int(msg_id):
                        _resolved_peer_cache[(acc_key, clean_target(raw_chat))] = peer
                        return item, str(peer), channel_name
        except Exception as e:
            if is_kicked_error(e):
                mark_account_kicked(acc_key, str(e)[:80])
                return None, resolved_chat, channel_name
            if is_session_id_error(e):
                break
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
            note = f"متن مستقیم پیام #{msg_id} خوانده نشد؛ متن را وارد کن و «تأیید پیام» بزن."
        else:
            note = "اکانت متصل نیست؛ متن را وارد کن و «تأیید پیام» بزن."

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


async def send_reply_message(c, acc_key, raw_target, text_payload, reply_to_id):
    peers = peer_candidates(raw_target, acc_key)
    base_clean = clean_target(raw_target)
    last_err = None
    for peer in peers:
        for kw_name in ("reply_to", "reply_to_msg_id"):
            try:
                await maybe_await(c.send_message(peer, text_payload, **{kw_name: int(reply_to_id)}), timeout=5)
                _resolved_peer_cache[(acc_key, base_clean)] = peer
                return None
            except TypeError as te:
                last_err = te
                continue
            except Exception as e:
                last_err = e
                if is_kicked_error(e) or is_session_id_error(e):
                    raise
                break
    raise last_err if last_err else RuntimeError("ریپلای ارسال نشد.")


async def execute_job_step(job, raw_target, pre_text=None):
    acc_key = job.get("acc_key") or resolve_acc_key("")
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
    dst_clean = clean_target(raw_target)
    dst_cands = peer_candidates(raw_target, acc_key)
    if not dst_cands:
        raise ValueError("مقصد نامعتبر است.")

    if mode == "reply":
        reply_msg_id = int(job.get("msg_id") or 0)
        if reply_msg_id <= 0:
            raise ValueError("شناسه پیام برای ریپلای معتبر نیست.")
        await send_reply_message(c, acc_key, raw_target, payload, reply_msg_id)
        add_log(job, f"SERVER REPLY OK -> {dst_clean} (#{reply_msg_id})")
        return

    if mode == "forward":
        raw_src = job.get("source_chat") or ""
        if not raw_src and job.get("link"):
            parsed_chat, parsed_mid, _ = parse_splus_link(job.get("link"))
            raw_src = parsed_chat
            if not job.get("msg_id"):
                job["msg_id"] = parsed_mid
        src_clean = clean_target(raw_src)
        src_cands = peer_candidates(raw_src, acc_key) if raw_src else []
        msg_id = int(job.get("msg_id") or 0)
        if not src_cands or msg_id <= 0:
            raise ValueError("چت مبدا یا شناسه پیام برای فوروارد معتبر نیست.")

        fwd_fn = getattr(c, "forward_messages", None) or getattr(c, "forward_message", None)
        if not callable(fwd_fn):
            raise RuntimeError("متد forward_messages در کلاینت سروش در دسترس نیست.")

        last_err = None
        for dst_p in dst_cands:
            for src_p in src_cands:
                for call_fn in (
                    lambda: fwd_fn(dst_p, msg_id, from_peer=src_p),
                    lambda: fwd_fn(dst_p, [msg_id], from_peer=src_p),
                    lambda: fwd_fn(dst_p, src_p, msg_id),
                ):
                    try:
                        await maybe_await(call_fn(), timeout=4.5)
                        _resolved_peer_cache[(acc_key, dst_clean)] = dst_p
                        _resolved_peer_cache[(acc_key, src_clean)] = src_p
                        add_log(job, f"SERVER TRUE-FWD OK -> {dst_clean} (#{msg_id})")
                        return
                    except TypeError:
                        continue
                    except Exception as e:
                        last_err = e
                        if is_kicked_error(e) or is_session_id_error(e):
                            raise
                        if isinstance(e, asyncio.TimeoutError):
                            break

        raise last_err if last_err else RuntimeError("فوروارد واقعی انجام نشد؛ در حال تلاش مجدد...")

    last_err = None
    for peer in dst_cands:
        try:
            await maybe_await(c.send_message(peer, payload), timeout=5)
            _resolved_peer_cache[(acc_key, dst_clean)] = peer
            add_log(job, f"SERVER SPAM OK -> {dst_clean}")
            return
        except Exception as e:
            last_err = e
            if is_kicked_error(e) or is_session_id_error(e):
                raise
    raise last_err if last_err else RuntimeError("ارسال اسپم ناموفق بود.")


async def run_job_worker(job):
    while job in jobs:
        if not job.get("running"):
            await asyncio.sleep(0.15)
            continue

        cycle_start = time.monotonic()
        configured_delay_ms = max(40, int(job.get("speed_ms") or 1000))
        job["speed_ms"] = configured_delay_ms

        acc_key = job.get("acc_key") or resolve_acc_key("")
        if not is_acc_ready(acc_key):
            acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
            if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                await connect_single_account(acc_obj)
            if not is_acc_ready(acc_key):
                job["heal_state"] = "reconnecting-server"
                job["last_error"] = "تلاش خودکار سرور برای حفظ اتصال..."
                await asyncio.sleep(0.3)
                continue

        max_c = int(job.get("max_count") or 0)
        if max_c > 0 and (int(job.get("ok") or 0) + int(job.get("fail") or 0)) >= max_c:
            job["running"] = False
            job["heal_state"] = "completed"
            save_jobs()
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
            job["ok"] = int(job.get("ok") or 0) + 1
            job["t_idx"] = (idx + 1) % len(targets)
            job["sent_burst"] = int(job.get("sent_burst") or 0) + 1
            job["last_step_ms"] = step_ms
            job["effective_delay_ms"] = max(step_ms, configured_delay_ms)
            job["heal_state"] = f"server-steady ({configured_delay_ms}ms)"
            job["last_error"] = ""
            if int(job.get("ok") or 0) % 10 == 0:
                save_jobs()
        except Exception as e:
            step_ms = int((time.perf_counter() - t_start) * 1000)
            err_txt = str(e)
            if is_kicked_error(err_txt):
                mark_account_kicked(acc_key, err_txt[:80])
                await asyncio.sleep(0.35)
                continue
            if is_session_id_error(err_txt):
                acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
                if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                    await connect_single_account(acc_obj, force_reconnect=True)
                job["fail"] = int(job.get("fail") or 0) + 1
                job["last_step_ms"] = step_ms
                job["last_error"] = "بازسازی فوری نشست (wrong session ID)"
                add_log(job, "SESSION-ID RESET -> بازسازی تمیز نشست")
            else:
                job["fail"] = int(job.get("fail") or 0) + 1
                job["last_step_ms"] = step_ms
                job["effective_delay_ms"] = max(step_ms, configured_delay_ms)
                job["last_error"] = err_txt[:90]
                job["t_idx"] = (idx + 1) % len(targets)
                add_log(job, f"RETRY ({step_ms}ms) -> {err_txt[:70]}")

        elapsed_s = time.monotonic() - cycle_start
        remaining_s = max(0.01, (configured_delay_ms / 1000.0) - elapsed_s)
        await asyncio.sleep(remaining_s)


async def watcher_loop():
    tick = 0
    await ensure_accounts_connected()

    while True:
        try:
            await asyncio.sleep(0.5)
            tick += 1
            if tick % 8 == 0:
                await ensure_accounts_connected()
            if tick % 24 == 0:
                for a in list(accounts):
                    await check_acc_alive(a["key"])
            if tick % 30 == 0:
                save_sessions()
                save_jobs()
                if groups_by_acc:
                    save_groups_cache()
        except Exception:
            await asyncio.sleep(0.5)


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
    asyncio.create_task(supervisor())
    while True:
        await asyncio.sleep(5)


def start_bot_thread():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    while True:
        try:
            loop.run_until_complete(async_main())
        except Exception:
            time.sleep(0.4)


@app.route("/")
@app.route("/health")
@app.route("/ping")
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
        "note": "متن از سرور برنگشت؛ متن را وارد کن و «تأیید پیام» بزن.",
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
        if not src_chat or msg_id <= 0:
            return jsonify({"ok": False, "msg": "ابتدا لینک پیام را پیدا و تأیید کنید تا شناسه چت و پیام مشخص شود."})
    else:
        targets = [clean_target(x) for x in re.split(r"[,\n]+", raw_targets) if clean_target(x)][:MAX_TARGETS_PER_JOB]
        if not targets:
            return jsonify({"ok": False, "msg": "مقصد معتبر وارد کنید."})
        if not payload.strip():
            return jsonify({"ok": False, "msg": "متن پیام خالی است."})

    job_seq += 1
    acc_label = get_acc_label(acc_key)
    speed_ms = max(40, int(request.args.get("speed_ms") or 1000))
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
        "speed_ms": speed_ms,
        "last_step_ms": 0,
        "effective_delay_ms": speed_ms,
        "max_count": max(0, int(request.args.get("max_count") or 0)),
        "running": True,
        "heal_state": f"server-steady ({speed_ms}ms)",
        "last_error": "",
        "ok": 0,
        "fail": 0,
        "logs": [f"[{now_str()}] registered on server ({mode}) for {acc_label} | speed={speed_ms}ms"],
    }
    jobs.append(job)
    save_jobs()
    emit_soroush_event(f"تسک #{job['id']} روی سرور ثبت و شروع شد")
    return jsonify({"ok": True, "msg": f"تسک {mode} #{job['id']} روی سرور ثبت شد و مستقیم از سرور ارسال می‌شود."})


@app.route("/api/job_ctrl")
def api_job_ctrl():
    jid = (request.args.get("id") or "").strip()
    act = (request.args.get("act") or "").strip()
    for j in jobs:
        if j["id"] == jid:
            if act == "toggle":
                if not j.get("running"):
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
                spd = int(j.get("speed_ms") or 1000)
                j["heal_state"] = f"server-steady ({spd}ms)" if j["running"] else "paused"
            elif act == "delete":
                jobs.remove(j)
            break
    save_jobs()
    emit_soroush_event("لیست تسک‌های سرور بروز شد")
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
            "connected": is_acc_ready(a["key"]),
            "kicked": bool(a.get("kicked")),
            "active": a["key"] == cur_key,
        }
        for a in accounts
    ]

    jobs_clean = [
        {k: v for k, v in j.items() if not str(k).startswith("_")}
        for j in jobs
    ]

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
    })


accounts[:] = load_sessions()
groups_by_acc.update(load_groups_cache())
loaded_jobs = load_jobs()
jobs[:] = loaded_jobs if isinstance(loaded_jobs, list) else []

Thread(target=start_bot_thread, daemon=True).start()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, threaded=True)
