import os
import re
import json
import time
import uuid
import base64
import threading
import urllib.request
from flask import Flask, request, jsonify, send_from_directory

try:
    import psutil
except Exception:
    psutil = None

SplusClientClass = None
for mod_name, cls_name in [
    ("splusthon", "Client"),
    ("splusthon", "SplusClient"),
    ("splusthon.client", "Client"),
    ("splusthon.client", "SplusClient"),
]:
    try:
        mod = __import__(mod_name, fromlist=[cls_name])
        SplusClientClass = getattr(mod, cls_name, None)
        if SplusClientClass:
            break
    except Exception:
        continue

app = Flask(__name__)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SESSION_DIR = os.path.join(BASE_DIR, "splus_sessions")
STATE_FILE = os.path.join(BASE_DIR, "runtime_state.json")
os.makedirs(SESSION_DIR, exist_ok=True)

state_lock = threading.RLock()

ACCOUNTS = {}
ACTIVE_PHONE = None

CONN_STATUS = {
    "keeping_alive": False,
    "last_error": None,
    "last_ok_ts": time.time(),
}

CONSOLE_LOGS = []
MAX_LOGS = 400

TASKS = {}
TASK_THREADS = {}
TASK_STOPS = {}


def _save_state_unlocked():
    try:
        serial_accounts = {}
        for p, rec in ACCOUNTS.items():
            serial_accounts[p] = {
                "phone": rec["phone"],
                "title": rec.get("title") or f"اکانت {p}",
                "avatar": rec.get("avatar") or "",
                "connected": bool(rec.get("connected")),
            }
        serial_tasks = {}
        for tid, t in TASKS.items():
            st = "paused" if t.get("status") == "running" else t.get("status", "paused")
            item = dict(t)
            item["status"] = st
            serial_tasks[tid] = item

        payload = {
            "active_phone": ACTIVE_PHONE,
            "accounts": serial_accounts,
            "tasks": serial_tasks,
            "logs": CONSOLE_LOGS[-200:],
        }
        tmp_path = STATE_FILE + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
        os.replace(tmp_path, STATE_FILE)
    except Exception:
        pass


def add_log(level: str, message: str):
    ts = time.strftime("%H:%M:%S")
    entry = {
        "id": str(uuid.uuid4())[:8],
        "time": ts,
        "level": level,
        "message": message,
    }
    with state_lock:
        CONSOLE_LOGS.append(entry)
        if len(CONSOLE_LOGS) > MAX_LOGS:
            del CONSOLE_LOGS[: len(CONSOLE_LOGS) - MAX_LOGS]
        _save_state_unlocked()


def set_keeping_connection(active: bool, reason: str = ""):
    with state_lock:
        if active and not CONN_STATUS["keeping_alive"]:
            CONN_STATUS["keeping_alive"] = True
            CONN_STATUS["last_error"] = reason or "خطای ارتباط یا سرور"
            add_log("WARN", f"در حال حفظ اتصال... ({CONN_STATUS['last_error']})")
        elif not active and CONN_STATUS["keeping_alive"]:
            CONN_STATUS["keeping_alive"] = False
            CONN_STATUS["last_error"] = None
            CONN_STATUS["last_ok_ts"] = time.time()
            add_log("INFO", "اتصال پایدار شد و وضعیت حفظ اتصال برداشته شد.")
        elif active and reason:
            CONN_STATUS["last_error"] = reason


def _call_first(obj, method_names, *args, **kwargs):
    if obj is None:
        raise RuntimeError("کلاینت سروش متصل نیست.")
    for name in method_names:
        fn = getattr(obj, name, None)
        if callable(fn):
            return fn(*args, **kwargs)
    raise AttributeError(f"هیچ‌یک از متدهای {method_names} روی کلاینت پیدا نشد.")


def _extract_profile_info(client, phone: str):
    title = f"اکانت {phone}"
    avatar_url = ""
    try:
        me = _call_first(client, ["get_me", "me", "get_self", "get_profile"])
        if isinstance(me, dict):
            first = me.get("first_name") or me.get("name") or me.get("title") or ""
            last = me.get("last_name") or ""
            full = f"{first} {last}".strip()
            if full:
                title = full
            pic = me.get("avatar") or me.get("photo") or me.get("profile_photo")
        else:
            first = getattr(me, "first_name", None) or getattr(me, "name", None) or getattr(me, "title", None) or ""
            last = getattr(me, "last_name", None) or ""
            full = f"{first} {last}".strip()
            if full:
                title = full
            pic = getattr(me, "photo", None) or getattr(me, "avatar", None)

        if isinstance(pic, str) and pic.startswith("data:image"):
            avatar_url = pic
        elif isinstance(pic, (bytes, bytearray)) and len(pic) > 0:
            avatar_url = "data:image/jpeg;base64," + base64.b64encode(bytes(pic)).decode("ascii")
        elif isinstance(pic, str) and os.path.isfile(pic):
            with open(pic, "rb") as f:
                avatar_url = "data:image/jpeg;base64," + base64.b64encode(f.read()).decode("ascii")
    except Exception:
        pass
    return title, avatar_url


def ensure_account_client(phone: str):
    global ACTIVE_PHONE
    if SplusClientClass is None:
        raise RuntimeError("کتابخانه splusthon در محیط سرور در دسترس نیست.")
    phone = (phone or "").strip()
    if not phone:
        raise ValueError("شماره تلفن نامعتبر است.")

    with state_lock:
        rec = ACCOUNTS.get(phone)
        if rec and rec.get("client") is not None:
            return rec["client"]

        safe_tag = re.sub(r"[^a-zA-Z0-9_-]", "_", phone)
        sess_path = os.path.join(SESSION_DIR, safe_tag)
        try:
            client = SplusClientClass(sess_path)
        except TypeError:
            client = SplusClientClass(session_name=sess_path)

        ACCOUNTS[phone] = {
            "phone": phone,
            "title": rec["title"] if rec and rec.get("title") else f"اکانت {phone}",
            "avatar": rec["avatar"] if rec and rec.get("avatar") else "",
            "connected": rec["connected"] if rec else False,
            "code_hash": rec["code_hash"] if rec else None,
            "client": client,
        }
        if ACTIVE_PHONE is None:
            ACTIVE_PHONE = phone
        _save_state_unlocked()
        return client


def get_active_client():
    with state_lock:
        phone = ACTIVE_PHONE
        if not phone:
            raise RuntimeError("هیچ اکانت فعالی انتخاب نشده است.")
        rec = ACCOUNTS.get(phone)
        if not rec:
            raise RuntimeError("اکانت فعال در دسترس نیست.")
    client = ensure_account_client(phone)
    return phone, client


def start_client_if_needed(client):
    is_conn = getattr(client, "is_connected", None)
    if callable(is_conn):
        if not is_conn():
            _call_first(client, ["connect", "start"])
    elif not is_conn:
        _call_first(client, ["connect", "start"])


def parse_splus_link(link: str):
    link = (link or "").strip()
    if not link:
        return None, None
    m_two = re.search(
        r"(?:chat|channel|group|user|pv)[=/_-]?([A-Za-z0-9_.-]+)[/&_ -](?:msg|message|m)[=/_-]?([0-9]+)",
        link,
        re.I,
    )
    if m_two:
        return m_two.group(1), m_two.group(2)

    parts = [p for p in re.split(r"[/?#&]+", link) if p and not p.startswith("http")]
    nums = [p for p in parts if p.isdigit()]
    non_nums = [p for p in parts if not p.isdigit() and "." not in p]
    chat_id = non_nums[-1] if non_nums else (nums[-2] if len(nums) >= 2 else None)
    msg_id = nums[-1] if nums else None
    return chat_id, msg_id


def find_message_content(client, link: str, same_chat_only: bool = False):
    start_client_if_needed(client)
    chat_id, msg_id = parse_splus_link(link)

    def _extract_text(msg):
        if isinstance(msg, dict):
            return msg.get("text") or msg.get("content") or msg.get("body") or ""
        return (
            getattr(msg, "text", None)
            or getattr(msg, "content", None)
            or getattr(msg, "caption", None)
            or str(msg or "")
        )

    def _extract_id(msg):
        if isinstance(msg, dict):
            return str(msg.get("id") or msg.get("message_id") or "")
        return str(getattr(msg, "id", None) or getattr(msg, "message_id", None) or "")

    if same_chat_only:
        if not chat_id:
            raise ValueError("شناسه چت از لینک قابل تشخیص نیست.")
        msgs = _call_first(client, ["get_messages", "get_history", "fetch_messages"], chat_id, limit=50)
        if isinstance(msgs, dict):
            msgs = msgs.get("messages") or msgs.get("data") or []
        for m in (msgs or []):
            mid = _extract_id(m)
            txt = _extract_text(m).strip()
            if msg_id and mid == str(msg_id):
                return {"chat_id": str(chat_id), "message_id": mid, "text": txt or link}
        if msgs:
            first_m = msgs[0]
            return {
                "chat_id": str(chat_id),
                "message_id": msg_id or _extract_id(first_m),
                "text": _extract_text(first_m).strip() or link,
            }
        raise LookupError("پیام موردنظر در این چت پیدا نشد.")
    else:
        dialogs = _call_first(client, ["get_dialogs", "get_chats", "list_chats"], limit=60)
        if isinstance(dialogs, dict):
            dialogs = dialogs.get("chats") or dialogs.get("dialogs") or dialogs.get("data") or []
        for d in (dialogs or []):
            did = d.get("id") if isinstance(d, dict) else getattr(d, "id", None)
            if not did:
                continue
            try:
                msgs = _call_first(client, ["get_messages", "get_history", "fetch_messages"], did, limit=30)
                if isinstance(msgs, dict):
                    msgs = msgs.get("messages") or msgs.get("data") or []
                for m in (msgs or []):
                    mid = _extract_id(m)
                    txt = _extract_text(m).strip()
                    if msg_id and mid == str(msg_id):
                        return {"chat_id": str(did), "message_id": mid, "text": txt}
                    if link and link in txt:
                        return {"chat_id": str(did), "message_id": mid, "text": txt}
            except Exception:
                continue
        raise LookupError("محتوای پیام مرتبط با این لینک در حساب پیدا نشد.")


def send_single_action(client, task: dict):
    start_client_if_needed(client)
    ttype = task["type"]
    target_id = task["target_id"]
    content = task["content"]

    if ttype in ("spam", "forward"):
        _call_first(client, ["send_message", "send_text"], target_id, content)
    elif ttype == "reply":
        reply_text = task.get("reply_text") or content
        orig_msg_id = task.get("source_message_id")
        try:
            _call_first(client, ["reply_message", "send_reply"], target_id, orig_msg_id, reply_text)
        except Exception:
            _call_first(client, ["send_message", "send_text"], target_id, reply_text)


def task_worker(task_id: str):
    stop_event = TASK_STOPS[task_id]
    with state_lock:
        task = TASKS.get(task_id)
        if not task:
            return
        task["status"] = "running"
        delay_sec = max(0.1, float(task["delay_sec"]))
        total_count = int(task["total_count"])
        _save_state_unlocked()
        add_log(
            "INFO",
            f"شروع [{task['type_fa']}] | اکانت: {task['account_title']} ({task['account_phone']}) | مقصد: {task['target_name']} | هر {delay_sec:g}s | {task['sent_count']} از {total_count}",
        )

    while not stop_event.is_set():
        with state_lock:
            task = TASKS.get(task_id)
            if not task or task["status"] != "running":
                break
            if task["sent_count"] >= task["total_count"]:
                task["status"] = "completed"
                _save_state_unlocked()
                add_log(
                    "INFO",
                    f"پایان [{task['type_fa']}] | اکانت: {task['account_title']} | مقصد: {task['target_name']} | {task['sent_count']} از {task['total_count']}",
                )
                break
            current_task = dict(task)
            acc_phone = current_task["account_phone"]

        try:
            client = ensure_account_client(acc_phone)
            send_single_action(client, current_task)
            set_keeping_connection(False)

            with state_lock:
                task = TASKS.get(task_id)
                if not task:
                    break
                task["sent_count"] += 1
                if task["sent_count"] >= task["total_count"]:
                    task["status"] = "completed"
                    _save_state_unlocked()
                    add_log(
                        "INFO",
                        f"تکمیل [{task['type_fa']}] | اکانت: {task['account_title']} | مقصد: {task['target_name']} | {task['sent_count']} از {task['total_count']}",
                    )
                else:
                    _save_state_unlocked()
                    add_log(
                        "OK",
                        f"[{task['type_fa']}] | اکانت: {task['account_title']} | مقصد: {task['target_name']} | {task['sent_count']} از {task['total_count']} ({task['delay_sec']:g}s)",
                    )

        except Exception as exc:
            set_keeping_connection(True, str(exc))
            with state_lock:
                task = TASKS.get(task_id)
                if task and task["status"] == "running":
                    add_log(
                        "WARN",
                        f"خطای موقت [{task['type_fa']}] | اکانت: {task['account_title']} | مقصد: {task['target_name']} | در حال حفظ اتصال در {task['sent_count']} از {task['total_count']}",
                    )

        sleep_step = 0.25
        elapsed = 0.0
        while elapsed < delay_sec and not stop_event.is_set():
            with state_lock:
                t = TASKS.get(task_id)
                if not t or t["status"] != "running":
                    return
            time.sleep(min(sleep_step, delay_sec - elapsed))
            elapsed += sleep_step

    with state_lock:
        task = TASKS.get(task_id)
        if task and task["status"] == "running" and stop_event.is_set():
            task["status"] = "paused"
            _save_state_unlocked()
            add_log(
                "INFO",
                f"توقف [{task['type_fa']}] | اکانت: {task['account_title']} | مقصد: {task['target_name']} | {task['sent_count']} از {task['total_count']}",
            )


def launch_task_thread(task_id: str):
    ev = threading.Event()
    TASK_STOPS[task_id] = ev
    th = threading.Thread(target=task_worker, args=(task_id,), daemon=True)
    TASK_THREADS[task_id] = th
    th.start()


def restore_saved_state():
    global ACTIVE_PHONE
    if not os.path.isfile(STATE_FILE):
        return
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
    except Exception:
        return

    with state_lock:
        ACTIVE_PHONE = data.get("active_phone")
        for p, rec in (data.get("accounts") or {}).items():
            ACCOUNTS[p] = {
                "phone": rec.get("phone") or p,
                "title": rec.get("title") or f"اکانت {p}",
                "avatar": rec.get("avatar") or "",
                "connected": bool(rec.get("connected")),
                "code_hash": None,
                "client": None,
            }
        for tid, t in (data.get("tasks") or {}).items():
            TASKS[tid] = t
        for lg in (data.get("logs") or [])[-MAX_LOGS:]:
            CONSOLE_LOGS.append(lg)


def keepalive_loop():
    ext_url = (os.environ.get("RENDER_EXTERNAL_URL") or "").strip().rstrip("/")
    while True:
        time.sleep(240)
        if ext_url:
            try:
                with urllib.request.urlopen(f"{ext_url}/api/ping", timeout=8) as resp:
                    if resp.status == 200:
                        set_keeping_connection(False)
            except Exception:
                set_keeping_connection(True, "بررسی بیداری سرور Render")


restore_saved_state()
threading.Thread(target=keepalive_loop, daemon=True).start()


def _serialize_accounts():
    items = []
    for p, rec in ACCOUNTS.items():
        items.append({
            "phone": rec["phone"],
            "title": rec.get("title") or f"اکانت {p}",
            "avatar": rec.get("avatar") or "",
            "connected": bool(rec.get("connected")),
            "active": (p == ACTIVE_PHONE),
        })
    return items


@app.route("/")
def index():
    return send_from_directory(BASE_DIR, "panel.html")


@app.route("/api/ping")
def api_ping():
    ram_pct = round(psutil.virtual_memory().percent, 1) if psutil else 0
    with state_lock:
        active_count = sum(1 for t in TASKS.values() if t["status"] == "running")
        total_sent = sum(t["sent_count"] for t in TASKS.values())
        return jsonify({
            "ok": True,
            "status": "online",
            "ram_percent": ram_pct,
            "active_tasks": active_count,
            "total_sent": total_sent,
            "keeping_connection": CONN_STATUS["keeping_alive"],
            "last_error": CONN_STATUS["last_error"],
            "active_phone": ACTIVE_PHONE,
            "accounts": _serialize_accounts(),
        })


@app.route("/api/state")
def api_state():
    ram_pct = round(psutil.virtual_memory().percent, 1) if psutil else 0
    with state_lock:
        tasks_list = list(TASKS.values())
        active_count = sum(1 for t in tasks_list if t["status"] == "running")
        total_sent = sum(t["sent_count"] for t in tasks_list)
        return jsonify({
            "ok": True,
            "ram_percent": ram_pct,
            "active_tasks": active_count,
            "total_sent": total_sent,
            "keeping_connection": CONN_STATUS["keeping_alive"],
            "last_error": CONN_STATUS["last_error"],
            "active_phone": ACTIVE_PHONE,
            "accounts": _serialize_accounts(),
            "tasks": tasks_list,
            "logs": CONSOLE_LOGS[-150:],
        })


@app.route("/api/logs/clear", methods=["POST"])
def api_clear_logs():
    with state_lock:
        CONSOLE_LOGS.clear()
        _save_state_unlocked()
    add_log("INFO", "گزارش کنسول پاک شد.")
    return jsonify({"ok": True})


@app.route("/api/accounts/send_code", methods=["POST"])
def api_acc_send_code():
    data = request.get_json(force=True) or {}
    phone = (data.get("phone") or "").strip()
    if not phone:
        return jsonify({"ok": False, "error": "شماره تلفن را وارد کنید."}), 400
    try:
        client = ensure_account_client(phone)
        start_client_if_needed(client)
        res = _call_first(client, ["send_code", "request_code", "sign_in_code"], phone)
        code_hash = res.get("phone_code_hash") if isinstance(res, dict) else getattr(res, "phone_code_hash", None)
        with state_lock:
            ACCOUNTS[phone]["code_hash"] = code_hash
            _save_state_unlocked()
        set_keeping_connection(False)
        add_log("INFO", f"کد تایید برای اکانت {phone} ارسال شد.")
        return jsonify({"ok": True, "message": "کد تایید ارسال شد."})
    except Exception as exc:
        set_keeping_connection(True, str(exc))
        add_log("ERR", f"خطا در ارسال کد ({phone}): {exc}")
        return jsonify({"ok": False, "error": str(exc)}), 500


@app.route("/api/accounts/verify_code", methods=["POST"])
def api_acc_verify_code():
    global ACTIVE_PHONE
    data = request.get_json(force=True) or {}
    phone = (data.get("phone") or "").strip()
    code = (data.get("code") or "").strip()
    if not phone or not code:
        return jsonify({"ok": False, "error": "شماره و کد تایید الزامی است."}), 400
    try:
        client = ensure_account_client(phone)
        start_client_if_needed(client)
        with state_lock:
            code_hash = ACCOUNTS[phone].get("code_hash")
        try:
            _call_first(client, ["sign_in", "login", "verify_code"], phone, code, code_hash)
        except TypeError:
            _call_first(client, ["sign_in", "login", "verify_code"], phone, code)

        title, avatar = _extract_profile_info(client, phone)
        with state_lock:
            ACCOUNTS[phone]["connected"] = True
            ACCOUNTS[phone]["title"] = title
            ACCOUNTS[phone]["avatar"] = avatar
            ACTIVE_PHONE = phone
            _save_state_unlocked()

        set_keeping_connection(False)
        add_log("INFO", f"اکانت «{title}» ({phone}) متصل و فعال شد.")
        return jsonify({"ok": True, "active_phone": ACTIVE_PHONE, "accounts": _serialize_accounts()})
    except Exception as exc:
        set_keeping_connection(True, str(exc))
        add_log("ERR", f"خطا در تایید کد ({phone}): {exc}")
        return jsonify({"ok": False, "error": str(exc)}), 500


@app.route("/api/accounts/switch", methods=["POST"])
def api_acc_switch():
    global ACTIVE_PHONE
    data = request.get_json(force=True) or {}
    phone = (data.get("phone") or "").strip()
    with state_lock:
        if phone not in ACCOUNTS:
            return jsonify({"ok": False, "error": "اکانت در لیست پیدا نشد."}), 404
        ACTIVE_PHONE = phone
        title = ACCOUNTS[phone].get("title") or f"اکانت {phone}"
        _save_state_unlocked()
    add_log("INFO", f"سوئیچ روی اکانت «{title}» ({phone}).")
    return jsonify({"ok": True, "active_phone": ACTIVE_PHONE, "accounts": _serialize_accounts()})


@app.route("/api/dialogs")
def api_dialogs():
    kind = (request.args.get("kind") or "group").strip()
    try:
        phone, client = get_active_client()
        start_client_if_needed(client)
        raw = _call_first(client, ["get_dialogs", "get_chats", "list_chats"], limit=100)
        if isinstance(raw, dict):
            raw = raw.get("chats") or raw.get("dialogs") or raw.get("data") or []

        items = []
        for d in (raw or []):
            if isinstance(d, dict):
                did = d.get("id")
                title = d.get("title") or d.get("name") or d.get("first_name") or str(did)
                dtype = str(d.get("type") or "").lower()
            else:
                did = getattr(d, "id", None)
                title = getattr(d, "title", None) or getattr(d, "name", None) or getattr(d, "first_name", None) or str(did)
                dtype = str(getattr(d, "type", "") or "").lower()

            if did is None:
                continue
            is_private = ("user" in dtype) or ("private" in dtype) or ("pv" in dtype)
            if kind == "private" and not is_private:
                continue
            if kind == "group" and is_private:
                continue
            items.append({"id": str(did), "name": str(title)})

        set_keeping_connection(False)
        return jsonify({"ok": True, "phone": phone, "items": items})
    except Exception as exc:
        set_keeping_connection(True, str(exc))
        add_log("ERR", f"خطا در دریافت لیست ({kind}): {exc}")
        return jsonify({"ok": False, "error": str(exc)}), 500


@app.route("/api/resolve_link", methods=["POST"])
def api_resolve_link():
    data = request.get_json(force=True) or {}
    link = (data.get("link") or "").strip()
    mode = (data.get("mode") or "forward").strip()
    if not link:
        return jsonify({"ok": False, "error": "لینک پیام را وارد کنید."}), 400
    try:
        _, client = get_active_client()
        res = find_message_content(client, link, same_chat_only=(mode == "reply"))
        set_keeping_connection(False)
        add_log("INFO", f"محتوای لینک برای [{mode}] استخراج شد.")
        return jsonify({"ok": True, "data": res})
    except Exception as exc:
        set_keeping_connection(True, str(exc))
        add_log("ERR", f"خطا در پیدا کردن پیام از لینک: {exc}")
        return jsonify({"ok": False, "error": str(exc)}), 400


@app.route("/api/tasks/create", methods=["POST"])
def api_create_task():
    data = request.get_json(force=True) or {}
    ttype = (data.get("type") or "").strip()
    type_fa_map = {"spam": "اسپم", "forward": "فوروارد", "reply": "ریپلای"}
    if ttype not in type_fa_map:
        return jsonify({"ok": False, "error": "نوع تسک نامعتبر است."}), 400

    try:
        delay_sec = float(data.get("delay_sec"))
        total_count = int(data.get("total_count"))
    except Exception:
        return jsonify({"ok": False, "error": "ثانیه و تعداد باید عدد معتبر باشند."}), 400

    if delay_sec <= 0 or total_count <= 0:
        return jsonify({"ok": False, "error": "ثانیه و تعداد باید بزرگ‌تر از صفر باشند."}), 400

    with state_lock:
        acc_phone = (data.get("account_phone") or ACTIVE_PHONE or "").strip()
        if not acc_phone or acc_phone not in ACCOUNTS:
            return jsonify({"ok": False, "error": "ابتدا اکانت را انتخاب یا متصل کنید."}), 400
        acc_title = ACCOUNTS[acc_phone].get("title") or f"اکانت {acc_phone}"

    target_id = str(data.get("target_id") or "").strip()
    target_name = str(data.get("target_name") or "").strip()
    content = str(data.get("content") or "").strip()
    reply_text = str(data.get("reply_text") or "").strip()
    source_chat_id = str(data.get("source_chat_id") or "").strip()
    source_message_id = str(data.get("source_message_id") or "").strip()

    if ttype == "reply":
        target_id = source_chat_id or target_id
        target_name = target_name or "چت هدف"
        if not target_id or not reply_text:
            return jsonify({"ok": False, "error": "پیام لینک تاییدشده و متن پاسخ برای ریپلای الزامی است."}), 400
    else:
        target_name = target_name or "مقصد انتخابی"
        if not target_id or not content:
            return jsonify({"ok": False, "error": "مقصد و محتوا الزامی است."}), 400

    task_id = str(uuid.uuid4())[:8]
    task_obj = {
        "id": task_id,
        "type": ttype,
        "type_fa": type_fa_map[ttype],
        "status": "running",
        "account_phone": acc_phone,
        "account_title": acc_title,
        "target_id": target_id,
        "target_name": target_name,
        "content": content,
        "reply_text": reply_text,
        "source_chat_id": source_chat_id,
        "source_message_id": source_message_id,
        "delay_sec": delay_sec,
        "total_count": total_count,
        "sent_count": 0,
        "created_at": time.strftime("%H:%M:%S"),
    }

    with state_lock:
        TASKS[task_id] = task_obj
        _save_state_unlocked()

    launch_task_thread(task_id)
    return jsonify({"ok": True, "task": task_obj})


@app.route("/api/tasks/<task_id>/stop", methods=["POST"])
def api_stop_task(task_id):
    with state_lock:
        task = TASKS.get(task_id)
        if not task:
            return jsonify({"ok": False, "error": "تسک پیدا نشد."}), 404
        task["status"] = "paused"
        _save_state_unlocked()
        ev = TASK_STOPS.get(task_id)
        if ev:
            ev.set()
    return jsonify({"ok": True, "task": task})


@app.route("/api/tasks/<task_id>/resume", methods=["POST"])
def api_resume_task(task_id):
    with state_lock:
        task = TASKS.get(task_id)
        if not task:
            return jsonify({"ok": False, "error": "تسک پیدا نشد."}), 404
        if task["sent_count"] >= task["total_count"]:
            return jsonify({"ok": False, "error": "تعداد این تسک کامل شده است."}), 400
        task["status"] = "running"
        _save_state_unlocked()
    launch_task_thread(task_id)
    return jsonify({"ok": True, "task": task})


@app.route("/api/tasks/<task_id>/delete", methods=["POST"])
def api_delete_task(task_id):
    with state_lock:
        ev = TASK_STOPS.get(task_id)
        if ev:
            ev.set()
        TASKS.pop(task_id, None)
        _save_state_unlocked()
    add_log("INFO", f"تسک {task_id} حذف شد.")
    return jsonify({"ok": True})


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8080))
    add_log("INFO", f"سرور Render روی پورت {port} استارت شد.")
    app.run(host="0.0.0.0", port=port, debug=False, threaded=True)
