import os
import signal
import faulthandler
import copy
import gc
import json
import math
import re
import time
import random
import threading
import queue
import atexit
import urllib.parse
import urllib.request
import urllib.error
import base64
import html as html_lib
import hmac
import hashlib
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from collections import deque
from contextlib import contextmanager
from http.cookies import SimpleCookie
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
# --- Crash diagnostics (v0.3.7.1) ------------------------------------------
# A segmentation fault (exit code 139) kills Python instantly, so no traceback can print. faulthandler
# writes the Python stack of every thread to crash_traces.txt when that happens, and each start adds a
# header line, so the entry under the last header belongs to that run. This runs before the third-party
# imports below on purpose, so a crash while loading a library is caught too.
BOT_VERSION = "0.3.7.1"

CRASH_FILE = "crash_traces.txt"
CRASH_FILE_OLD = "crash_traces.old.txt"
CRASH_FILE_MAX_BYTES = 1024 * 1024
RUNNING_MARKER_FILE = "bot_running.flag"      # exists while the bot runs; removed on a clean exit
_CRASH_HEADER_PREFIX = "=== Bot started "
PREVIOUS_RUN_UNCLEAN = os.path.exists(RUNNING_MARKER_FILE)
PREVIOUS_RUN_CRASHED = False
_crash_file_handle = None                     # must stay open for faulthandler to use it


def _start_crash_diagnostics():
    global PREVIOUS_RUN_CRASHED, _crash_file_handle
    try:
        if os.path.exists(CRASH_FILE):
            size = os.path.getsize(CRASH_FILE)
            with open(CRASH_FILE, "rb") as f:
                f.seek(max(0, size - 65536))
                tail = f.read().decode("utf-8", errors="replace")
            last_header = tail.rfind(_CRASH_HEADER_PREFIX)
            PREVIOUS_RUN_CRASHED = last_header >= 0 and "Fatal Python error" in tail[last_header:]
            if size > CRASH_FILE_MAX_BYTES:
                os.replace(CRASH_FILE, CRASH_FILE_OLD)
        _crash_file_handle = open(CRASH_FILE, "a", encoding="utf-8")
        stamp = datetime.now(ZoneInfo("UTC")).strftime("%Y-%m-%d %H:%M:%S")
        _crash_file_handle.write(f"{_CRASH_HEADER_PREFIX}{stamp} UTC (v{BOT_VERSION}) ===\n")
        _crash_file_handle.flush()
        faulthandler.enable(file=_crash_file_handle, all_threads=True)
    except Exception as e:
        print(f"Could not start crash diagnostics: {e}", flush=True)


_start_crash_diagnostics()

from dotenv import load_dotenv
load_dotenv()
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from auth import Authorize

# InnerTube is the primary livestream-discovery source (v0.3.2.0). If the
# package is missing from a deploy, the monitor still works: every channel
# starts on the search.list fallback instead of the bot failing to boot.
try:
    import innertube
except Exception:
    innertube = None

# --- Apply ThemeMasterChat manual-channel patch BEFORE importing/using ThemeMasterChat ---
import thememasterchat_manual_channel_patch
thememasterchat_manual_channel_patch.apply_patch()
import thememasterchat
# ------------------------------------------------------------------


# --- Connection queue (v0.2.7.1) ----------------------------------------
# Limits how many streams may attempt to connect / reconnect to live chat at
# the same time (getLiveChatId + ThemeMasterChat.create). Waiting streams are served
# strictly first-come-first-served. A slot is held ONLY while the connect call
# itself runs, never during sleeps, retry delays or normal chat listening.
def _env_number(name, default, cast, minimum):
    try:
        return max(minimum, cast(os.getenv(name, default)))
    except (TypeError, ValueError):
        return default

MAX_CONCURRENT_CONNECTS = _env_number("MAX_CONCURRENT_CONNECTS", 2, int, 1)
CONNECT_MIN_SPACING = _env_number("CONNECT_MIN_SPACING", 2.0, float, 0.0)  # seconds between attempt starts

# ChatMBR (!chatmbr / !ai) endpoint and tone. CHATMBR_PERSONALITY is one of
# friendly | energetic | professional | funny; anything else falls back to
# friendly, which is also the server's own default.
# v0.3.7.0: CHATMBR_API_URL has NO default any more. Set it in .env to your own ChatMBR
# address (see https://github.com/ThemeMasterOS/chatmbr-bot). While it is empty, or does not
# start with http:// or https://, !chatmbr and !ai are disabled and viewers are told so.
_chatmbr_raw_url = os.getenv("CHATMBR_API_URL", "").strip()
CHATMBR_API_URL = _chatmbr_raw_url if _chatmbr_raw_url.lower().startswith(("http://", "https://")) else ""
CHATMBR_ENABLED = bool(CHATMBR_API_URL)
CHATMBR_REPO_URL = "https://github.com/ThemeMasterOS/chatmbr-bot"
CHATMBR_PERSONALITIES = ("friendly", "energetic", "professional", "funny")

# v0.3.7.0: the name shown on the dashboard and in the moderator request. BOT_NAME in .env
# overrides it (use your bot's channel handle, e.g. BOT_NAME=ThemeMasterBot, because it is also
# used as "@name" in the moderator request).
_bot_name_env = os.getenv("BOT_NAME", "").strip()
BOT_NAME = _bot_name_env or "YouTube Livestream Bot"

# v0.3.7.0: chat bots this bot ignores (a case-insensitive part of the sender's name or handle).
# Add your own with BLOCKED_BOTS_EXTRA in .env, comma-separated, e.g. BLOCKED_BOTS_EXTRA=mybotname,otherbot
BLOCKED_BOTS_DEFAULT = ("nightbot", "streamelements", "streamlabs", "botrix")
BLOCKED_BOTS_EXTRA = tuple(
    n for n in (part.strip().lstrip("@").lower() for part in os.getenv("BLOCKED_BOTS_EXTRA", "").split(",")) if n
)
CONNECT_QUEUE_LOG_THRESHOLD = 5  # seconds; log "got a slot" only if the wait was longer than this


class ConnectionQueueCancelled(Exception):
    """Raised when a stream is removed (stop flag set) while waiting in the connection queue."""


class ConnectionGate:
    def __init__(self, max_concurrent, min_spacing):
        self._max = max_concurrent
        self._spacing = min_spacing
        self._cond = threading.Condition()
        self._queue = deque()      # tickets, oldest first
        self._active = 0
        self._next_start = 0.0     # earliest time the next attempt may start

    @staticmethod
    def _cancelled(stream_id):
        flag = stop_flags.get(stream_id)   # popped by stop_stream_listener() on Remove
        return flag is None or flag.is_set()

    def _leave_queue(self, ticket):
        with self._cond:
            try:
                self._queue.remove(ticket)
            except ValueError:
                pass
            self._cond.notify_all()

    def acquire(self, stream_id):
        ticket = object()
        queued_at = time.time()
        with self._cond:
            must_wait = self._active >= self._max or bool(self._queue)
            self._queue.append(ticket)
            position = len(self._queue)
        if must_wait:
            add_log(f"⏳ '{stream_id}' queued for live chat connection (position {position}).")

        with self._cond:
            while True:
                if self._cancelled(stream_id):
                    try:
                        self._queue.remove(ticket)
                    except ValueError:
                        pass
                    self._cond.notify_all()
                    raise ConnectionQueueCancelled(f"'{stream_id}' stopped while waiting in the connection queue")
                if self._queue[0] is ticket and self._active < self._max:
                    break
                self._cond.wait(1.0)
            self._queue.popleft()
            self._active += 1
            now = time.time()
            start_at = max(now, self._next_start)
            self._next_start = start_at + self._spacing + random.uniform(0, 0.5)
            self._cond.notify_all()

        # Spacing delay (outside the lock, still holding the slot), stop-aware
        try:
            while True:
                remaining = start_at - time.time()
                if remaining <= 0:
                    break
                if self._cancelled(stream_id):
                    raise ConnectionQueueCancelled(f"'{stream_id}' stopped while waiting in the connection queue")
                time.sleep(min(remaining, 0.5))
        except BaseException:
            self.release()
            raise

        waited = time.time() - queued_at
        if must_wait and waited >= CONNECT_QUEUE_LOG_THRESHOLD:
            add_log(f"🔌 '{stream_id}' got a live chat connection slot after {waited:.0f} s.")

    def release(self):
        with self._cond:
            self._active = max(0, self._active - 1)
            self._cond.notify_all()

    @contextmanager
    def slot(self, stream_id):
        self.acquire(stream_id)
        try:
            yield
        finally:
            self.release()


CONNECTION_GATE = ConnectionGate(MAX_CONCURRENT_CONNECTS, CONNECT_MIN_SPACING)


def safe_thememasterchat_create(video_id):
    """Queued entry point: waits for a connection slot, then creates the ThemeMasterChat chat."""
    with CONNECTION_GATE.slot(video_id):
        return _safe_thememasterchat_create_unqueued(video_id)


def _safe_thememasterchat_create_unqueued(video_id):
    """
    Create the ThemeMasterChat chat object.

    ThemeMasterChat's create() registers a SIGINT handler unless told not to,
    and signal.signal() raises ValueError off the main thread - which is where
    every stream listener runs. interruptable=False is the library's own switch
    for multi-threaded programs: it skips that registration (v0.3.3.3 replaces
    the old temporary signal.signal monkeypatch with it).
    """
    return thememasterchat.create(video_id=video_id, interruptable=False)


# --- ThemeMasterChat stop-reason helper ---------------------------------------
# is_alive() only says "stopped", not why. raise_for_status() re-raises the
# stored exception, so we use it to explain every is_alive() == False.
# Names are matched via the exception's MRO (by name, not import), so a
# ThemeMasterChat version that lacks one of them can't break the bot. The labels
# are hints for the log only; they never change what the bot does.
# NoContents ("Chat data stream is empty") is what ThemeMasterChat raises once a stream's
# chat has gone empty/offline, so it is treated like ChatDataFinished.
_THEMEMASTERCHAT_ENDED_NAMES = {"ChatDataFinished", "FailedExtractContinuation", "NoContents"}
_THEMEMASTERCHAT_NETWORK_NAMES = {
    "RetryExceedMaxCount", "UnknownConnectionError",
    # httpx / stdlib network errors (e.g. ReadError "[Errno 11] Resource
    # temporarily unavailable", RemoteProtocolError "ConnectionTerminated")
    "ReadError", "WriteError", "ConnectError", "RemoteProtocolError",
    "ReadTimeout", "WriteTimeout", "ConnectTimeout", "PoolTimeout",
    "NetworkError", "TransportError", "TimeoutException",
    "ConnectionError", "TimeoutError",
}

# Restore-loop guard: if a freshly restored ThemeMasterChat dies again within this many
# seconds, it counts as a "rapid death". Once ThemeMasterChat raises NoContents or hits
# THEMEMASTERCHAT_MAX_RAPID_DEATHS, the bot makes ONE liveChatMessages.list probe
# (5 quota units, no polling) to ask YouTube whether the live chat is still readable (v0.3.4.1).
THEMEMASTERCHAT_RAPID_DEATH_WINDOW = 30
THEMEMASTERCHAT_MAX_RAPID_DEATHS = 3

# v0.3.4.1: probe -> restore cycles. A cycle fails when the probe cannot confirm the
# chat, ThemeMasterChat cannot be restored, or the restored chat dies again within the
# rapid-death window. After this many failed cycles the listener escalates to the classic
# API polling fallback. The delays (seconds) space the probes out: 10, 30, then 60 each,
# so a flapping chat can never hammer the quota (5 units per probe).
THEMEMASTERCHAT_MAX_PROBE_CYCLES = 3
THEMEMASTERCHAT_PROBE_RETRY_DELAYS = [10, 30, 60]
_THEMEMASTERCHAT_UNAVAILABLE_NAMES = {"InvalidVideoIdException", "VideoInfoParseError", "PatternUnmatchError"}


def _classify_thememasterchat_exception(exc):
    names = {cls.__name__ for cls in type(exc).__mro__}
    if names & _THEMEMASTERCHAT_ENDED_NAMES:
        return "stream likely ended"
    if names & _THEMEMASTERCHAT_NETWORK_NAMES:
        return "network problem"
    if names & _THEMEMASTERCHAT_UNAVAILABLE_NAMES:
        return "video unavailable, not live, or lookup failed"
    return "other"


def describe_thememasterchat_stop(chat):
    """Return a readable reason for why a ThemeMasterChat chat object is not alive."""
    if chat is None:
        return "no ThemeMasterChat object exists"
    try:
        chat.raise_for_status()
    except Exception as e:
        # ThemeMasterChat messages usually end with a period; callers add their own.
        return f"{_classify_thememasterchat_exception(e)} - {type(e).__name__}: {str(e).rstrip(' .')}"
    return "no error reported"


def thememasterchat_stop_means_ended(chat):
    """True if ThemeMasterChat's stored exception says the chat data finished.
    Only a hint: the YouTube API gets the final say before a listener stops."""
    if chat is None:
        return False
    try:
        chat.raise_for_status()
    except Exception as e:
        return bool({cls.__name__ for cls in type(e).__mro__} & _THEMEMASTERCHAT_ENDED_NAMES)
    return False


# --- YouTube API "chat is gone" reasons -------------------------------
# (HTTP status, API error reason) -> text for the log. Any of these means the
# live chat cannot be read, so the listener stops immediately (no 3-strike wait).
# Only used for READING chat (the probe and API polling), never for sending.
_CHAT_GONE_REASONS = {
    (403, "forbidden"): "YouTube says this chat can't be read anymore (forbidden): the stream may have ended or gone private",
    (403, "liveChatEnded"): "YouTube reports the live chat has ended (liveChatEnded)",
    (403, "liveChatDisabled"): "the live chat is disabled (liveChatDisabled)",
    (404, "liveChatNotFound"): "the live chat no longer exists (liveChatNotFound)",
}


def _http_error_has_reason(e, reason):
    """Check Google's structured error details first, then fall back to the text."""
    details = getattr(e, "error_details", None)
    if isinstance(details, list):
        for d in details:
            if isinstance(d, dict) and d.get("reason") == reason:
                return True
    return reason in str(e)


def chat_gone_description(e):
    """Return a log description if this HttpError means the chat is gone, else None."""
    status = getattr(getattr(e, "resp", None), "status", None)
    for (code, reason), description in _CHAT_GONE_REASONS.items():
        if status == code and _http_error_has_reason(e, reason):
            return description
    return None

# --- Global Log Storage (Holds last 100 entries) ---
# --- Persistent logs (v0.3.5.0) ---
# Every log line is also appended to LOG_FILE (JSON lines) so the dashboard history
# survives a restart. RAM keeps only the newest LOG_MEMORY_ENTRIES for the live view;
# older entries are read from the file on demand ("Load older logs").
LOG_FILE = "bot_logs.jsonl"
try:
    LOG_RETENTION_DAYS = max(1, min(365, int(os.environ.get("LOG_RETENTION_DAYS", "7"))))
except ValueError:
    LOG_RETENTION_DAYS = 7
LOG_MEMORY_ENTRIES = 1000
LOG_FILE_MAX_BYTES = 5 * 1024 * 1024    # oldest lines are trimmed when the file grows past this
LOG_PAGE_DEFAULT = 200                  # entries per "Load older logs" tap
LOG_PAGE_MAX = 500
_log_queue = queue.Queue(maxsize=20000)  # (id, ts, message) waiting for the writer thread
_log_disk_ok = True                      # flips only on a failed/recovered write (reported once each)
_last_log_day = ""                       # UTC date (YYYY-MM-DD) of the newest entry; drives the console date line
_log_state = {"oldest": 0}               # oldest entry ID in the log file (0 = none yet); tells the dashboard if older logs exist

# --- Global Log Storage (newest LOG_MEMORY_ENTRIES in RAM) ---
chat_logs = deque(maxlen=LOG_MEMORY_ENTRIES)   # holds (id, text, epoch_seconds) tuples
_log_lock = threading.Lock()
_log_counter = 0                # monotonically increasing log ID
_load_log_state = {}            # key -> last load-status message (suppresses identical repeats)


def _log_load_once(key, message):
    """Log a load-status line only when it differs from the last one for this key.
    Config files are re-read periodically (the channel monitor does it every
    few seconds), so an unchanged 'Loaded N ...' line should not be repeated."""
    with _log_lock:
        if _load_log_state.get(key) == message:
            return
        _load_log_state[key] = message
    add_log(message)

# --- Live Streams Storage ---
STREAMS_FILE = "streams_config.json"

# --- Saved Channels Storage (v0.2.7) ---
CHANNELS_FILE = "channels_config.json"

# --- NeilCoins Storage ---
COINS_FILE = "coins_config.json"
DEFAULT_STARTING_COINS = 100
RESETCOINS_GRANT = 25
RESETCOINS_MAX_USES = 5
ANGRYREVERTICAL_PENALTY = 1000

# --- Moderation Storage ---
MODERATION_FILE = "moderation_config.json"
DEFAULT_SPAM_THRESHOLD = 3
DEFAULT_TIMEOUT_SECONDS = 300
DEFAULT_TIMEOUT_MESSAGE = "{userName} -> You have been timed out for {duration}. Reason: Spamming."
DEFAULT_WARNING_MESSAGE = "{userName} -> PLEASE don't spam. It's annoying. (Warning)"
DEFAULT_BLOCKLIST_TIMEOUT_MESSAGE = "{userName} -> You have been timed out for {duration}. Reason: Using blocked words."
DEFAULT_BLOCKLIST_WARNING_MESSAGE = "{userName} -> PLEASE don't use blocked words. It's annoying. (Warning)"
# v0.3.7.1: saved text that EXACTLY equals one of the four old defaults is updated to the new default
# when the moderation file is loaded. Anything you customised is never touched.
_OLD_DEFAULT_MESSAGES = {
    "{userName}, you have been timed out for {duration} for spamming.": DEFAULT_TIMEOUT_MESSAGE,
    "{userName}, reminder: please don't spam.": DEFAULT_WARNING_MESSAGE,
    "{userName}, you have been timed out for {duration} for saying bad words.": DEFAULT_BLOCKLIST_TIMEOUT_MESSAGE,
    "{userName}, reminder: don't say bad words.": DEFAULT_BLOCKLIST_WARNING_MESSAGE,
}
# v0.3.7.1: repeats of the same message only count as spam when they all fall inside this window.
SPAM_WINDOW_SECONDS = _env_number("SPAM_WINDOW_SECONDS", 60, int, 1)
_mod_request_who = f"@{BOT_NAME.lstrip('@')}" if _bot_name_env else "this bot"
MOD_REQUEST_MESSAGE = f"Hey, can you add {_mod_request_who} as a moderator? I can time out viewers who spam or use blocked words."

# --- GitHub-backed persistence (optional off-server backup) ---
# On SillyDev the local disk survives restarts, so the local JSON files are the
# primary copy. When GITHUB_TOKEN and GITHUB_REPO are set, every save is also
# pushed to the repo through GitHub's Contents API as an off-server backup (and the
# repo copy is used if the local file is missing or damaged). Local disk is still used
# as a fast cache during a running session;
# GitHub is the durable off-server copy. Generic enough to
# back both streams_config.json and coins_config.json.
GITHUB_TOKEN = os.getenv("GITHUB_TOKEN")            # Personal access token, "repo" scope
GITHUB_REPO = os.getenv("GITHUB_REPO")              # e.g. "yourname/your-bot-repo"
GITHUB_BRANCH = os.getenv("GITHUB_BRANCH", "main")
GITHUB_API_BASE = "https://api.github.com"

# Cache each file's current GitHub blob SHA (keyed by filename) — required
# by GitHub's API to update an existing file (proves you're not overwriting
# someone else's more recent change).
_github_file_shas = {}


def _github_configured():
    return bool(GITHUB_TOKEN and GITHUB_REPO)


_github_off_logged = False


def _log_github_off_once():
    """v0.3.6.0: one log line per run instead of one on every save."""
    global _github_off_logged
    if not _github_off_logged:
        _github_off_logged = True
        add_log("GitHub backup is off (GITHUB_TOKEN/GITHUB_REPO not set): data is saved to local disk only.")


def _github_request(method, url, body=None):
    """Minimal GitHub API request helper using only the standard library."""
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={
        "Authorization": f"Bearer {GITHUB_TOKEN}",
        "Accept": "application/vnd.github+json",
        "User-Agent": "youtube-livestream-chatbot",
        "Content-Type": "application/json",
    })
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))


def github_load_json(file_path):
    """Fetch a JSON file straight from GitHub (source of truth)."""
    _github_wait_for(file_path)   # v0.3.5.1: never read GitHub while a newer snapshot of this file is still queued
    url = f"{GITHUB_API_BASE}/repos/{GITHUB_REPO}/contents/{file_path}?ref={GITHUB_BRANCH}"
    try:
        result = _github_request("GET", url)
        _github_file_shas[file_path] = result["sha"]
        content = base64.b64decode(result["content"]).decode("utf-8")
        return json.loads(content)
    except urllib.error.HTTPError as e:
        if e.code == 404:
            _log_load_once(f"{file_path}:github", f"No {file_path} in GitHub repo yet — starting fresh.")
            _github_file_shas[file_path] = None
            return {}
        _log_load_once(f"{file_path}:github", f"GitHub load error ({file_path}): {e}")
        return None  # Signals "couldn't reach GitHub", distinct from "empty"
    except Exception as e:
        _log_load_once(f"{file_path}:github", f"GitHub load error ({file_path}): {e}")
        return None


# --- GitHub upload queue (v0.3.5.1) ---
# GitHub's contents API needs the file's current SHA on every update, so two uploads
# running at once make the second one fail with "409 Conflict". Saves now go into a
# queue: ONE background thread uploads one file at a time and keeps only the newest
# pending snapshot per file, so a burst of saves becomes a single commit. Local disk is
# always written first and immediately, so a failed upload never loses data.
GITHUB_COALESCE_SECONDS = 1.0        # wait this long so quick back-to-back saves merge into one commit
GITHUB_MAX_ATTEMPTS = 3              # for network errors / 5xx / 429; conflicts get their own single retry
GITHUB_RETRY_DELAYS = [5, 15]        # seconds before attempts 2 and 3
_github_pending = {}                 # file_path -> (content_str, description); newest save wins
_github_inflight = set()             # files being uploaded right now
_github_pending_lock = threading.Lock()
_github_put_lock = threading.Lock()  # only one upload sequence at a time (worker thread or exit flush)
_github_wake = threading.Event()
_github_worker_thread = None


def _github_refresh_sha(file_path):
    """Re-read a file's current SHA from GitHub after a conflict. 404 means it doesn't exist yet."""
    url = f"{GITHUB_API_BASE}/repos/{GITHUB_REPO}/contents/{file_path}?ref={GITHUB_BRANCH}"
    try:
        result = _github_request("GET", url)
        _github_file_shas[file_path] = result["sha"]
        return True
    except urllib.error.HTTPError as e:
        if e.code == 404:
            _github_file_shas[file_path] = None
            return True
        return False
    except Exception:
        return False


def _github_put(file_path, content_str, description, max_attempts=None):
    """Upload one snapshot. Returns True on success. Runs only on the worker thread or the exit flush."""
    max_attempts = GITHUB_MAX_ATTEMPTS if max_attempts is None else max_attempts
    url = f"{GITHUB_API_BASE}/repos/{GITHUB_REPO}/contents/{file_path}"
    encoded = base64.b64encode(content_str.encode("utf-8")).decode("utf-8")
    refreshed_after_conflict = False
    attempt = 0
    with _github_put_lock:
        while True:
            attempt += 1
            body = {
                "message": f"Update {file_path} ({description})",
                "content": encoded,
                "branch": GITHUB_BRANCH,
            }
            existing_sha = _github_file_shas.get(file_path)
            if existing_sha:
                body["sha"] = existing_sha  # Required when updating an existing file
            try:
                result = _github_request("PUT", url, body)
                _github_file_shas[file_path] = result["content"]["sha"]
                suffix = " (retried after a conflict)." if refreshed_after_conflict else "."
                add_log(f"{file_path} backed up to GitHub{suffix}")
                return True
            except urllib.error.HTTPError as e:
                if e.code in (409, 422) and not refreshed_after_conflict:
                    # Stale or missing SHA (for example the file was edited on GitHub): refresh it and retry once.
                    refreshed_after_conflict = True
                    if _github_refresh_sha(file_path):
                        attempt -= 1
                        continue
                transient = e.code >= 500 or e.code == 429
                error = e
            except Exception as e:
                transient = True
                error = e
            if transient and attempt < max_attempts:
                time.sleep(GITHUB_RETRY_DELAYS[min(attempt - 1, len(GITHUB_RETRY_DELAYS) - 1)])
                continue
            add_log(f"GitHub save error for {file_path} (local save still succeeded): {error}")
            return False


def _github_take_pending():
    """Move everything pending to in-flight in one step, so a waiting loader can't miss it."""
    with _github_pending_lock:
        items = list(_github_pending.items())
        _github_pending.clear()
        _github_inflight.update(path for path, _ in items)
    return items


def _github_worker_loop():
    while True:
        _github_wake.wait()
        time.sleep(GITHUB_COALESCE_SECONDS)   # lets back-to-back saves merge into one commit
        _github_wake.clear()
        for file_path, (content_str, description) in _github_take_pending():
            try:
                _github_put(file_path, content_str, description)
            except Exception as e:             # the worker must never die
                add_log(f"GitHub save error for {file_path} (local save still succeeded): {e}")
            finally:
                with _github_pending_lock:
                    _github_inflight.discard(file_path)


def _github_ensure_worker():
    global _github_worker_thread
    with _github_pending_lock:
        if _github_worker_thread is not None and _github_worker_thread.is_alive():
            return
        _github_worker_thread = threading.Thread(target=_github_worker_loop, name="github-uploader", daemon=True)
        _github_worker_thread.start()


def github_save_json(file_path, data, description):
    """Queue a JSON file for upload to GitHub (newest snapshot per file wins). Returns immediately."""
    content_str = json.dumps(data, indent=2)   # snapshot now: later changes by the caller must not leak in
    with _github_pending_lock:
        _github_pending[file_path] = (content_str, description)
    _github_ensure_worker()
    _github_wake.set()
    return True


def _github_wait_for(file_path, timeout=20):
    """Block (bounded) until nothing for this file is queued or uploading, so a reload never reads stale GitHub data."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        with _github_pending_lock:
            busy = file_path in _github_pending or file_path in _github_inflight
        if not busy:
            return True
        time.sleep(0.1)
    return False


def _github_flush():
    """On exit: upload whatever is still queued (one attempt each) instead of losing it."""
    for file_path, (content_str, description) in _github_take_pending():
        try:
            _github_put(file_path, content_str, description, max_attempts=1)
        except Exception:
            pass
        finally:
            with _github_pending_lock:
                _github_inflight.discard(file_path)


def load_json_with_fallback(file_path, label):
    """
    Load a JSON file. GitHub is the source of truth (survives cold-starts
    and redeploys); local disk is a fallback if GitHub is unreachable or
    not configured (no GITHUB_TOKEN/GITHUB_REPO set).
    """
    if _github_configured():
        data = github_load_json(file_path)
        if data is not None:
            _log_load_once(f"{file_path}:load", f"Loaded {len(data)} {label} from GitHub")
            # Keep a local cache too, in case GitHub is briefly unreachable later
            try:
                with open(file_path, 'w') as f:
                    json.dump(data, f, indent=2)
            except Exception:
                pass
            return data
        _log_load_once(f"{file_path}:load", f"GitHub unreachable — falling back to local disk cache for {file_path}.")

    # Local disk fallback (also the only path if GitHub isn't configured at all)
    if os.path.exists(file_path):
        try:
            with open(file_path, 'r') as f:
                data = json.load(f)
                _log_load_once(f"{file_path}:load", f"Loaded {len(data)} {label} from local {file_path}")
                return data
        except Exception as e:
            add_log(f"Error loading local {file_path}: {e}")
            return {}
    else:
        _log_load_once(f"{file_path}:load", f"{file_path} not found locally. Starting with empty {label}.")
        return {}


_file_save_locks = {}
_file_save_locks_guard = threading.Lock()


def _file_save_lock(file_path):
    with _file_save_locks_guard:
        return _file_save_locks.setdefault(file_path, threading.Lock())


def save_json_with_backup(file_path, data, description):
    """Save JSON locally (fast, always works) and queue a GitHub backup (durable)."""
    # v0.3.5.1: one lock per file, so the local write and the queued upload always happen in the same order
    with _file_save_lock(file_path):
        try:
            with open(file_path, 'w') as f:
                json.dump(data, f, indent=2)
            add_log(f"{file_path} saved to local disk.")
        except Exception as e:
            add_log(f"Error saving local {file_path}: {e}")

        if _github_configured():
            github_save_json(file_path, data, description)
        else:
            _log_github_off_once()


# The channel monitor re-reads the stream list on every tick, and every /live
# request used to do a fresh GitHub read too. A GitHub round trip (plus a
# "Loaded N stream(s)" line) every few seconds was both slow and noisy, so the
# list is cached in memory and written through on every save. Edits made
# through the dashboard appear on the next read; edits made directly on GitHub
# are picked up after STREAMS_CACHE_TTL_SECONDS, the same way coins and
# moderation settings already work.
STREAMS_CACHE_TTL_SECONDS = 60
_streams_cache = None
_streams_cache_time = 0.0
_streams_version = 0
_streams_cache_lock = threading.Lock()
# v0.3.5.1: held across load -> change -> save of the stream list, so two threads (for
# example two listeners whose streams end together) can't each save a stale copy that
# undoes the other's change. Re-entrant. Lock order: this lock first, then active_streams_lock,
# _channels_lock, _mon_lock or _streams_cache_lock; nothing that holds those takes this one.
_streams_edit_lock = threading.RLock()


def load_streams():
    """Return a private copy of the saved streams, using a short-lived cache."""
    global _streams_cache, _streams_cache_time

    with _streams_cache_lock:
        if _streams_cache is not None and (time.time() - _streams_cache_time) < STREAMS_CACHE_TTL_SECONDS:
            return copy.deepcopy(_streams_cache)
        version_before_fetch = _streams_version

    fetched = load_json_with_fallback(STREAMS_FILE, "stream(s)")
    if not isinstance(fetched, dict):
        fetched = {}

    with _streams_cache_lock:
        if _streams_version != version_before_fetch and _streams_cache is not None:
            # A save landed while GitHub was being read: keep the newer cache.
            return copy.deepcopy(_streams_cache)
        _streams_cache = copy.deepcopy(fetched)
        _streams_cache_time = time.time()
        return fetched


def save_streams(streams):
    """Save the stream list locally/GitHub and update the in-memory cache immediately."""
    global _streams_cache, _streams_cache_time, _streams_version

    snapshot = copy.deepcopy(streams)  # later changes by the caller must not leak in
    with _streams_edit_lock:           # cache update, local file and queued upload stay in one order
        with _streams_cache_lock:
            _streams_cache = snapshot
            _streams_cache_time = time.time()
            _streams_version += 1

        save_json_with_backup(STREAMS_FILE, snapshot, f"{len(snapshot)} stream(s)")


# --- Saved Channels (v0.2.7) ---
# A reusable list behind the "Select Channel" dropdown on /live, kept in
# channels_config.json (GitHub-backed like the other config files):
#   {"imported_stream_channels": true,
#    "channels": {"UCxxxxxxxxxxxxxxxxxxxxxx": {"name": "...", "handle": "@..."}}}
# Each stream keeps its OWN copy of channel_id in streams_config.json, so
# editing or deleting a saved channel can never break a running stream.
# The list is cached in memory (loaded once) and written through on every change.
_channels_lock = threading.RLock()
_channels_state = None


def _short_channel_id(channel_id):
    return f"{channel_id[:6]}…{channel_id[-6:]}" if len(channel_id) > 14 else channel_id


def channel_display_name(channel_id, entry=None):
    """Name if set, else the handle, else a shortened channel ID."""
    entry = entry or {}
    return entry.get("name") or entry.get("handle") or _short_channel_id(channel_id)


def _channels_state_locked():
    """The cached saved-channel state. Caller must hold _channels_lock."""
    global _channels_state
    if _channels_state is None:
        raw = load_json_with_fallback(CHANNELS_FILE, "channel config section(s)")
        if not isinstance(raw, dict):
            raw = {}
        clean = {}
        stored = raw.get("channels")
        for cid, entry in (stored.items() if isinstance(stored, dict) else []):
            if thememasterchat_manual_channel_patch.is_valid_channel_id(cid) and isinstance(entry, dict):
                clean[cid] = {
                    "name": str(entry.get("name") or ""),
                    "handle": str(entry.get("handle") or ""),
                    "monitor": entry.get("monitor") is True,   # v0.3.2.0: optional; missing = OFF
                }
                if entry.get("monitor_note"):                  # v0.3.5.1: why the bot turned Monitor off by itself
                    clean[cid]["monitor_note"] = str(entry["monitor_note"])[:200]
        _channels_state = {
            "imported_stream_channels": bool(raw.get("imported_stream_channels")),
            "channels": clean,
        }
        add_log(f"Saved channel list ready: {len(clean)} channel(s).")
    return _channels_state


def _persist_channels_locked():
    state = _channels_state
    save_json_with_backup(CHANNELS_FILE, state, f"{len(state['channels'])} saved channel(s)")


def list_saved_channels():
    """Saved channels as a list of {id, name, handle}, sorted by display name."""
    with _channels_lock:
        channels = _channels_state_locked()["channels"]
        items = [{"id": cid, "name": e["name"], "handle": e["handle"], "monitor": bool(e.get("monitor")), "monitor_note": e.get("monitor_note", "")} for cid, e in channels.items()]
    items.sort(key=lambda c: channel_display_name(c["id"], c).lower())
    return items


def get_saved_channel(channel_id):
    with _channels_lock:
        entry = _channels_state_locked()["channels"].get(channel_id)
        return {"id": channel_id, "name": entry["name"], "handle": entry["handle"], "monitor": bool(entry.get("monitor"))} if entry else None


def upsert_saved_channel(channel_id, name, handle, replace_id=None):
    """Add or update a channel. If replace_id differs from channel_id (an edit that
    changed the ID), the old entry is removed so the channel is re-keyed."""
    with _channels_lock:
        channels = _channels_state_locked()["channels"]
        monitor = bool((channels.get(channel_id) or {}).get("monitor"))   # editing must never reset the Monitor switch
        if replace_id and replace_id != channel_id:
            monitor = bool((channels.get(replace_id) or {}).get("monitor"))
            channels.pop(replace_id, None)
        channels[channel_id] = {"name": name, "handle": handle, "monitor": monitor}
        _persist_channels_locked()


def set_channel_monitor(channel_id, enabled):
    """Turn automatic livestream monitoring on/off for one saved channel. Returns False if it isn't saved."""
    with _channels_lock:
        channels = _channels_state_locked()["channels"]
        if channel_id not in channels:
            return False
        changed = False
        if bool(channels[channel_id].get("monitor")) != bool(enabled):
            channels[channel_id]["monitor"] = bool(enabled)
            changed = True
        if enabled and channels[channel_id].get("monitor_note"):
            channels[channel_id].pop("monitor_note", None)   # v0.3.5.1: turning it back on clears the "channel not found" note
            changed = True
        if changed:
            _persist_channels_locked()
        return True


def turn_off_channel_monitor(channel_id, note):
    """v0.3.5.1: turn Monitor off for a saved channel and remember why (shown on its Channels-tab card). False if not saved."""
    with _channels_lock:
        channels = _channels_state_locked()["channels"]
        if channel_id not in channels:
            return False
        channels[channel_id]["monitor"] = False
        channels[channel_id]["monitor_note"] = str(note)[:200]
        _persist_channels_locked()
        return True


def monitored_channel_ids():
    with _channels_lock:
        return [cid for cid, e in _channels_state_locked()["channels"].items() if e.get("monitor")]


def delete_saved_channel(channel_id):
    with _channels_lock:
        channels = _channels_state_locked()["channels"]
        if channel_id not in channels:
            return False
        del channels[channel_id]
        _persist_channels_locked()
        return True


def ensure_channel_saved(channel_id):
    """Make sure a channel ID that was just put on a stream is in the saved list
    (as an unnamed entry if it wasn't). Returns True if it was added."""
    if not thememasterchat_manual_channel_patch.is_valid_channel_id(channel_id):
        return False
    with _channels_lock:
        channels = _channels_state_locked()["channels"]
        if channel_id in channels:
            return False
        channels[channel_id] = {"name": "", "handle": "", "monitor": False}
        _persist_channels_locked()
        return True


def import_stream_channels_once(streams):
    """
    One-time import for people upgrading from v0.2.6: channel IDs already saved
    on streams are added to the list as unnamed entries. Runs only while the
    flag is unset AND the list is empty, and only writes when it actually adds
    something, so a failed/blank load can never overwrite a real list.
    """
    with _channels_lock:
        state = _channels_state_locked()
        if state["imported_stream_channels"] or state["channels"]:
            return 0
        added = 0
        for data in (streams or {}).values():
            cid = data.get("channel_id") if isinstance(data, dict) else None
            if cid and thememasterchat_manual_channel_patch.is_valid_channel_id(cid) and cid not in state["channels"]:
                state["channels"][cid] = {"name": "", "handle": "", "monitor": False}
                added += 1
        if added:
            state["imported_stream_channels"] = True
            _persist_channels_locked()
        return added


def lookup_handle_via_api(handle):
    """
    YouTube Data API fallback for @handle lookups (channels.list?forHandle=,
    about 1 quota unit), run through the usual Main -> Backup 1 -> Backup 2
    quota failover. Returns {"channel_id", "name"} or None.
    """
    handle = "@" + handle.lstrip("@")
    try:
        resp = call_with_quota_failover(
            lambda client: client.channels().list(part="id,snippet", forHandle=handle).execute(),
            "channel handle lookup",
        )
    except AllQuotasExhausted:
        add_log(f"Handle lookup for {handle} skipped: all API quotas are exhausted.")
        return None
    except TypeError as e:
        add_log(f"Handle lookup for {handle} via API failed: the installed google-api-python-client doesn't support forHandle (upgrade it). {e}")
        return None
    except Exception as e:
        add_log(f"Handle lookup for {handle} via API failed: {e}")
        return None

    items = resp.get("items") or []
    if not items:
        return None
    channel_id = items[0].get("id", "")
    if not thememasterchat_manual_channel_patch.is_valid_channel_id(channel_id):
        return None
    return {"channel_id": channel_id, "name": (items[0].get("snippet") or {}).get("title", "")}


def resolve_channel_input(text):
    """
    Turn whatever was typed in the Add Channel dialog into a channel.
    Returns ({"channel_id", "handle", "name"}, None) on success or
    (None, error_message). Order for a handle: /about page scrape (free),
    then the YouTube Data API, then ask for the UC... ID.
    """
    kind, value = thememasterchat_manual_channel_patch.parse_channel_input(text)

    if kind == "id":
        return {"channel_id": value, "handle": "", "name": ""}, None

    if kind == "handle":
        found = thememasterchat_manual_channel_patch.resolve_handle_to_channel_id(value)
        if not found:
            add_log(f"Page lookup for {value} found nothing — trying the YouTube API.")
            found = lookup_handle_via_api(value)
        if found:
            return {"channel_id": found["channel_id"], "handle": value, "name": found.get("name", "")}, None
        return None, (
            f"Couldn't look up {value} from the server (YouTube may be blocking the lookup, or the handle doesn't exist). "
            "Paste the channel's ID instead: it starts with UC and is 24 characters long."
        )

    return None, (
        "Enter a handle like @name, a youtube.com/@name or /channel/UC... link, "
        "or a channel ID (starts with UC, 24 characters)."
    )


# --- NeilCoins helpers ---

# Coins are read and written on every !gamble/!giftcoins, so they need two
# things at once: protection from hammering GitHub (secondary rate limits),
# and always-correct balances.
#
# Local disk is saved immediately on every save_coins(), but the GitHub
# backup is debounced: the first save in a quiet period starts a 30-second
# timer, and further saves before it fires just update what that timer will
# send (the clock isn't restarted, so sustained spamming is still backed up
# at least every 30 seconds).
#
# Reads come from an in-memory copy that save_coins() updates immediately
# (write-through), so the in-memory copy is the source of truth while the
# bot is running. Reading GitHub first on every load — which load_coins()
# used to do — is wrong once GitHub can lag up to 30 seconds behind: a
# gamble would read the stale GitHub balance, compute from it, and write
# the wrong result over the correct local copy.
#
# GitHub is only re-read when the cached copy is older than
# COINS_CACHE_TTL_SECONDS (to pick up manual edits made on GitHub) and no
# backup is pending, so stale GitHub data can never overwrite newer unsent
# changes. On a cold start the cache is empty, so the first load comes from
# GitHub as before.
#
# Tradeoff accepted: if the server loses its disk inside the 30-second window,
# the newest changes that had not reached GitHub yet are lost.
COINS_GITHUB_BACKUP_DELAY_SECONDS = 30
COINS_CACHE_TTL_SECONDS = 60
_coins_backup_timer = None
_pending_coins_data = None
_coins_cache = None
_coins_cache_time = 0
_coins_version = 0  # bumped on every save, so a slow GitHub fetch can't clobber a newer save
_coins_backup_lock = threading.Lock()
# v0.3.6.0: held across load_coins() -> change -> save_coins() so two stream threads can't
# overwrite each other's balance change (lost update). Reentrant. Use _coins_transaction(), which
# refreshes the coin cache BEFORE taking this lock, so a slow GitHub read never blocks other commands.
_coins_txn_lock = threading.RLock()


def load_coins():
    """
    Returns a private COPY of the coin data, never the shared cache — several
    stream threads use coins at once, and one thread mutating a dict while
    another serializes it would corrupt a save or crash it.
    """
    global _coins_cache, _coins_cache_time

    with _coins_backup_lock:
        if _coins_cache is not None:
            fresh = (time.time() - _coins_cache_time) < COINS_CACHE_TTL_SECONDS
            backup_pending = _pending_coins_data is not None
            if fresh or backup_pending:
                return copy.deepcopy(_coins_cache)
        version_before_fetch = _coins_version

    # Cache missing or stale, and nothing unsent: refresh from GitHub
    # (network call made outside the lock so it never blocks other threads).
    fetched = load_json_with_fallback(COINS_FILE, "coin balance(s)")

    with _coins_backup_lock:
        if _coins_version != version_before_fetch and _coins_cache is not None:
            # A save landed while we were fetching — the cache is newer
            # than what we just downloaded, so keep the cache.
            return copy.deepcopy(_coins_cache)
        _coins_cache = fetched
        _coins_cache_time = time.time()
        return copy.deepcopy(_coins_cache)


def _flush_coins_to_github():
    global _coins_backup_timer, _pending_coins_data
    with _coins_backup_lock:
        data_to_send = _pending_coins_data
        _coins_backup_timer = None
        _pending_coins_data = None

    if data_to_send is not None:
        if _github_configured():
            github_save_json(COINS_FILE, data_to_send, f"{len(data_to_send)} user(s)")
        else:
            _log_github_off_once()


def save_coins(coins):
    global _coins_backup_timer, _pending_coins_data, _coins_cache, _coins_cache_time, _coins_version

    snapshot = copy.deepcopy(coins)  # later changes by the caller must not leak in

    with _coins_backup_lock:
        # Memory first: the very next load_coins() sees this immediately.
        _coins_cache = snapshot
        _coins_cache_time = time.time()
        _coins_version += 1

        # Local disk: always immediate. Done inside the lock so two threads
        # can't interleave writes to the same file.
        try:
            with open(COINS_FILE, 'w') as f:
                json.dump(snapshot, f, indent=2)
            add_log(f"{COINS_FILE} saved to local disk.")
        except Exception as e:
            add_log(f"Error saving local {COINS_FILE}: {e}")

        # GitHub: debounced.
        _pending_coins_data = snapshot
        if _coins_backup_timer is None:
            _coins_backup_timer = threading.Timer(COINS_GITHUB_BACKUP_DELAY_SECONDS, _flush_coins_to_github)
            _coins_backup_timer.daemon = True
            _coins_backup_timer.start()


@contextmanager
def _coins_transaction():
    """v0.3.6.0: lock for a coin read -> change -> save. The cache is warmed first (that is the only
    step that can read GitHub), so inside the lock load_coins() is served from memory. Replies to
    chat are sent after the block ends."""
    load_coins()
    with _coins_txn_lock:
        yield


def get_user_record(coins, user_key, display_name=None):
    """
    Get (creating if needed) a user's coin record. Keyed by channel ID when
    available (stable even if display name changes), falling back to a
    lowercased username key when no channel ID is known.
    Record shape: {"name": display_name, "balance": int, "resetcoins_uses": int}

    display_name, when provided, is the user's actual current YouTube name —
    always stored as "name" (never the raw key) so leaderboards/messages
    show a real name instead of a channel ID. Kept up to date on every call
    in case the user's display name has changed since their last message.
    """
    if user_key not in coins:
        coins[user_key] = {
            "name": display_name or user_key,
            "balance": DEFAULT_STARTING_COINS,
            "resetcoins_uses": 0
        }
    elif display_name:
        coins[user_key]["name"] = display_name  # Keep name fresh on every interaction
    return coins[user_key]


# Infinite balances: set "balance": "infinity" by hand in the coins JSON. The string is what gets saved.
def _balance(record):
    """Balance for comparing and ranking: float('inf') when infinite, else the stored integer."""
    value = record.get('balance', 0)
    if isinstance(value, str) and value.strip().lower() == "infinity":
        return float('inf')
    return value


def _show_balance(record):
    return "∞" if _balance(record) == float('inf') else record.get('balance', 0)


def _change_balance(record, delta):
    """Add delta (may be negative). Infinite balances never change."""
    if _balance(record) != float('inf'):
        record['balance'] += delta


# --- Moderation helpers ---

def _default_stream_moderation():
    return {
        "enabled": False,
        "spam_threshold": DEFAULT_SPAM_THRESHOLD,
        "timeout_seconds": DEFAULT_TIMEOUT_SECONDS,
        "timeout_message": DEFAULT_TIMEOUT_MESSAGE,
        "warning_message": DEFAULT_WARNING_MESSAGE,
    }


def _default_blocklist_category(name=""):
    return {
        "name": name,
        "words": [],
        "timeout_seconds": DEFAULT_TIMEOUT_SECONDS,
        "timeout_message": DEFAULT_BLOCKLIST_TIMEOUT_MESSAGE,
        "warning_message": DEFAULT_BLOCKLIST_WARNING_MESSAGE,
        "exceptions": [],
    }


# run_moderation_check() calls load_moderation() on every single chat
# message across every stream — with no cache, that meant one fresh
# GitHub API read per message, which can trip GitHub's secondary rate
# limiting under normal chat traffic (confirmed via GitHub's own docs: a
# 403 from an endpoint that worked moments earlier is usually the rate
# limit, not a permission change). This short cache keeps reads local for
# MODERATION_CACHE_TTL_SECONDS at a time; save_moderation() below updates
# the cache immediately on every write, so edits made through /moderation
# still apply the instant they're saved, with no perceptible delay — the
# TTL only matters for catching an edit made directly on GitHub, outside
# the bot, which would take up to the TTL to be picked up.
MODERATION_CACHE_TTL_SECONDS = 60
_moderation_cache = None
_moderation_cache_time = 0
_moderation_cache_lock = threading.Lock()


def _migrate_moderation_messages(config):
    """v0.3.7.1: "reminder_message" became "warning_message", and old default texts get the new defaults.
    Only the All-Streams settings and the blocklist categories are touched (per-stream overrides no longer
    have messages). Returns True when something changed."""
    changed = False
    groups = [config.get("all_streams")] + list((config.get("blocklist_categories") or {}).values())
    for group in groups:
        if not isinstance(group, dict):
            continue
        if "reminder_message" in group:
            if "warning_message" not in group:
                group["warning_message"] = group["reminder_message"]
            del group["reminder_message"]
            changed = True
        for key in ("timeout_message", "warning_message"):
            value = group.get(key)
            if value in _OLD_DEFAULT_MESSAGES:
                group[key] = _OLD_DEFAULT_MESSAGES[value]
                changed = True
    return changed


def load_moderation():
    global _moderation_cache, _moderation_cache_time

    with _moderation_cache_lock:
        if _moderation_cache is not None and (time.time() - _moderation_cache_time) < MODERATION_CACHE_TTL_SECONDS:
            return _moderation_cache

    config = load_json_with_fallback(MODERATION_FILE, "moderation setting(s)")
    # Backfill structure for a fresh/empty file so callers can rely on these keys existing.
    if "blocklist_categories" not in config:
        config["blocklist_categories"] = {}
    if "streams" not in config:
        config["streams"] = {}
    if "all_streams" not in config:
        config["all_streams"] = _default_stream_moderation()

    if _migrate_moderation_messages(config):
        try:
            save_moderation(config)
            add_log("Moderation messages updated to the Warning wording (your custom messages were kept).")
        except Exception as e:
            add_log(f"Could not save the updated moderation messages: {e}")

    with _moderation_cache_lock:
        _moderation_cache = config
        _moderation_cache_time = time.time()

    return config


def save_moderation(config):
    save_json_with_backup(MODERATION_FILE, config, "moderation settings")

    global _moderation_cache, _moderation_cache_time
    with _moderation_cache_lock:
        _moderation_cache = config
        _moderation_cache_time = time.time()


def get_stream_moderation_settings(config, video_id):
    """
    Returns the effective spam-moderation settings for a given stream: its
    per-stream config if one exists and is enabled, otherwise the
    "All streams" config (only if enabled), otherwise None (spam detection
    inactive for this stream). Blocklist categories are checked separately
    via check_blocklist_categories() since they're global and independent
    of this enabled/disabled toggle.
    """
    per_stream = config.get("streams", {}).get(video_id)
    if per_stream and per_stream.get("enabled"):
        return per_stream

    all_streams = config.get("all_streams", {})
    if all_streams.get("enabled"):
        return all_streams

    return None


def check_blocklist_categories(config, lower_msg, creator_channel_id=None):
    """
    Checks a lowercased message against every blocklist category (global,
    applies to all streams). Returns the first matching category's settings
    dict, or None if no category matches. Categories are checked in
    insertion order; the first match wins if a message happens to match
    words from more than one category.

    Matches on whole-word boundaries (\\b) rather than a plain substring
    check — a plain "bad_word in lower_msg" test would false-positive on
    innocent words that merely CONTAIN a blocked word, e.g. "ass" matching
    inside "passeando" or "class". \\b treats each blocked entry as its own
    word (or exact phrase, for multi-word entries), bounded by whitespace,
    punctuation, or the start/end of the message.

    v0.3.3.0: creator_channel_id is the channel hosting the stream. A category
    that lists it under "exceptions" is skipped for that stream, so another
    category can still match. None (the default) skips nothing.
    """
    for category in config.get("blocklist_categories", {}).values():
        if creator_channel_id and creator_channel_id in (category.get("exceptions") or ()):
            continue
        for bad_word in category.get("words", []):
            bad_word = bad_word.strip().lower()
            if not bad_word:
                continue
            pattern = r'\b' + re.escape(bad_word) + r'\b'
            if re.search(pattern, lower_msg):
                return category
    return None


def stream_channel_id(video_id):
    """
    v0.3.3.0: the creator channel (UC...) hosting a stream, or "" if unknown.
    Reads the in-memory caches directly (no copy, no file/GitHub access), so it
    is cheap enough to call for every chat message.
    """
    cid = ""
    with _streams_cache_lock:
        entry = (_streams_cache or {}).get(video_id)
        if isinstance(entry, dict):
            cid = str(entry.get("channel_id") or "")
    if not cid and _mon_lock.acquire(timeout=0.25):   # never let a busy monitor stall chat handling
        try:
            cid = str((_mon_videos.get(video_id) or {}).get("channel_id") or "")
        finally:
            _mon_lock.release()
    return cid


EXCEPTIONS_UI_HTML = '''
<div class="exc-overlay" id="excOverlay" hidden role="dialog" aria-modal="true" aria-labelledby="excTitle">
  <div class="exc-panel">
    <h3 id="excTitle">Exceptions</h3>
    <p class="note" id="excSub"></p>
    <input type="text" id="excSearch" placeholder="Search channels..." oninput="excFilter()" autocomplete="off">
    <div class="exc-list" id="excList"></div>
    <p class="note">Matches the channel that hosts the stream. A manual Live-tab stream only matches if its channel ID is set.</p>
    <div class="exc-actions">
      <button type="button" class="save-btn" onclick="saveExceptions()">Save Exceptions</button>
      <button type="button" onclick="closeExceptions()">Cancel</button>
    </div>
  </div>
</div>
'''

EXCEPTIONS_UI_CSS = '''
.exc-overlay{position:fixed;inset:0;z-index:1000;display:flex;align-items:center;justify-content:center;padding:16px;background:rgba(0,0,0,.55)}
.exc-overlay[hidden]{display:none}
.exc-panel{background:var(--surface);color:var(--ink);border:1px solid var(--line);border-radius:14px;box-shadow:var(--shadow);width:100%;max-width:520px;max-height:85vh;display:flex;flex-direction:column;gap:10px;padding:16px}
.exc-panel h3{margin:0}
.exc-panel .note{margin:0}
.exc-list{overflow:auto;border:1px solid var(--line);border-radius:10px;background:var(--bg);min-height:80px}
.exc-row{display:flex;gap:10px;align-items:flex-start;padding:10px 12px;border-bottom:1px solid var(--line);cursor:pointer}
.exc-row:last-child{border-bottom:0}
.exc-row input{width:20px;height:20px;margin:2px 0 0;accent-color:var(--accent);flex:none}
.exc-row b{display:block;word-break:break-word}
.exc-row small{color:var(--muted);word-break:break-all}
.exc-row.gone b{color:var(--warn)}
.exc-empty{padding:14px;color:var(--muted)}
.exc-actions{display:flex;gap:8px;flex-wrap:wrap}
'''

EXCEPTIONS_UI_JS = r'''
var __excScope = null;
function excEsc(s) {
  return String(s).replace(/[&<>"']/g, function (c) { return {'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[c]; });
}
function openExceptions(scope) {
  var d = window.__EXC__ || {channels: [], scopes: {}, titles: {}};
  __excScope = scope;
  document.getElementById('excTitle').textContent = 'Exceptions: ' + (d.titles[scope] || scope);
  document.getElementById('excSub').textContent = scope === 'all_streams'
    ? 'Streams hosted by the ticked channels skip the All-Streams spam check.'
    : 'Streams hosted by the ticked channels skip this blocklist category.';
  var selected = {};
  (d.scopes[scope] || []).forEach(function (id) { selected[id] = true; });
  var known = {}, rows = [];
  (d.channels || []).forEach(function (c) { known[c.id] = true; rows.push(c); });
  Object.keys(selected).forEach(function (id) { if (!known[id]) rows.push({id: id, name: '', handle: '', gone: true}); });
  var list = document.getElementById('excList');
  if (!rows.length) {
    list.innerHTML = '<div class="exc-empty">No saved channels yet. Add channels on the Channels tab first.</div>';
  } else {
    list.innerHTML = rows.map(function (c) {
      var title = c.name || c.handle || c.id;
      var sub = (title === c.id) ? '' : [(c.name && c.handle) ? c.handle : '', c.id].filter(Boolean).join(' \u00b7 ');
      var hay = (c.name + ' ' + c.handle + ' ' + c.id).toLowerCase();
      return '<label class="exc-row' + (c.gone ? ' gone' : '') + '" data-hay="' + excEsc(hay) + '">' +
        '<input type="checkbox" value="' + excEsc(c.id) + '"' + (selected[c.id] ? ' checked' : '') + '>' +
        '<span><b>' + excEsc(title) + (c.gone ? ' (no longer on the Channels tab)' : '') + '</b><small>' + excEsc(sub) + '</small></span></label>';
    }).join('');
  }
  document.getElementById('excSearch').value = '';
  document.getElementById('excOverlay').hidden = false;
}
function excFilter() {
  var q = document.getElementById('excSearch').value.toLowerCase().trim();
  document.querySelectorAll('#excList .exc-row').forEach(function (r) {
    r.style.display = (!q || r.dataset.hay.indexOf(q) !== -1) ? '' : 'none';
  });
}
function closeExceptions() {
  var ov = document.getElementById('excOverlay');
  if (ov) ov.hidden = true;
}
function saveExceptions() {
  var ids = Array.prototype.map.call(document.querySelectorAll('#excList input[type=checkbox]:checked'), function (el) { return el.value; });
  fetch('/api/moderation/exceptions', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({scope: __excScope, channels: ids})
  }).then(function (r) { return r.json(); }).then(function (data) {
    alert(data.message);
    closeExceptions();
    refreshModeration();
  }).catch(function () { alert('Could not save exceptions.'); });
}
if (!window.__excKeyBound) {
  window.__excKeyBound = true;
  document.addEventListener('keydown', function (e) { if (e.key === 'Escape') closeExceptions(); });
}
'''


def make_user_key(userName, userChannelId):
    """Prefer the stable channel ID; fall back to lowercased name if absent."""
    if userChannelId:
        return str(userChannelId)
    return userName.strip().lower()




def _log_ts_prefix(ts):
    return time.strftime("[%H:%M:%S UTC]", time.gmtime(ts))


def _utc_date_label(ts):
    gm = time.gmtime(ts)
    return f"{time.strftime('%B', gm)} {gm.tm_mday}, {gm.tm_year}"


def _next_utc_midnight(now):
    return (int(now) // 86400 + 1) * 86400


def add_log(message):
    """Formats logs with a 24-hour UTC timestamp, then pushes to memory, the log file queue and stdout."""
    now = int(time.time())
    entry = f"{_log_ts_prefix(now)} {message}"
    day = time.strftime("%Y-%m-%d", time.gmtime(now))
    global _log_counter, _last_log_day
    with _log_lock:
        _log_counter += 1
        chat_logs.append((_log_counter, entry, now))
        try:
            _log_queue.put_nowait((_log_counter, now, str(message)))   # never blocks the caller
        except queue.Full:
            pass
        new_day = day != _last_log_day
        _last_log_day = day
    if new_day:
        print(f"----------- {_utc_date_label(now)} -----------", flush=True)
    print(entry, flush=True)


def _iter_log_file():
    """Yield (id, ts, message) for every valid line of LOG_FILE, oldest first. Bad lines are skipped."""
    try:
        f = open(LOG_FILE, "r", encoding="utf-8", errors="replace")
    except FileNotFoundError:
        return
    with f:
        for line in f:
            try:
                o = json.loads(line)
                yield int(o["i"]), int(o["ts"]), str(o["m"])
            except Exception:
                continue


def _log_report_disk(ok, err=None):
    """Report a disk problem once when it starts and once when it recovers (never on every write)."""
    global _log_disk_ok
    if ok and not _log_disk_ok:
        _log_disk_ok = True
        add_log(f"Disk logging recovered: writing to {LOG_FILE} again.")
    elif not ok and _log_disk_ok:
        _log_disk_ok = False
        add_log(f"Could not write {LOG_FILE}: {err}. Continuing with RAM-only logs until it recovers.")


def _log_append_batch(batch):
    """Append (id, ts, message) tuples to LOG_FILE. Returns bytes written, or None on failure."""
    text = "".join(
        json.dumps({"i": i, "ts": ts, "m": m}, ensure_ascii=False, separators=(",", ":")) + "\n"
        for i, ts, m in batch
    )
    try:
        with open(LOG_FILE, "a", encoding="utf-8", errors="replace") as f:
            f.write(text)
    except Exception as e:
        _log_report_disk(False, e)
        return None
    _log_report_disk(True)
    if not _log_state["oldest"] and batch:
        _log_state["oldest"] = batch[0][0]
    return len(text.encode("utf-8", errors="replace"))


def _prune_log_file():
    """
    Rewrite LOG_FILE keeping only entries inside the retention window and under the
    size cap (oldest lines go first). Uses a temp file + atomic replace, so a crash
    leaves either the full old file or the full new one. Only the writer thread (or
    boot, before the writer starts) calls this. Returns the number of lines dropped.
    """
    if not os.path.exists(LOG_FILE):
        _log_state["oldest"] = 0
        return 0
    cutoff = time.time() - LOG_RETENTION_DAYS * 86400
    kept = []
    total = 0
    dropped = 0
    with open(LOG_FILE, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            try:
                o = json.loads(line)
                int(o["i"])
                ts = int(o["ts"])
                str(o["m"])
            except Exception:
                dropped += 1          # corrupt or half-written line
                continue
            if ts < cutoff:
                dropped += 1
                continue
            if not line.endswith("\n"):
                line += "\n"
            n = len(line.encode("utf-8", errors="replace"))
            kept.append((line, n))
            total += n
    if total > LOG_FILE_MAX_BYTES:
        target = int(LOG_FILE_MAX_BYTES * 0.9)   # trim below the cap so it doesn't re-trim on every append
        start = 0
        while total > target and start < len(kept):
            total -= kept[start][1]
            start += 1
            dropped += 1
        kept = kept[start:]
    _log_state["oldest"] = int(json.loads(kept[0][0])["i"]) if kept else 0
    if dropped == 0:
        return 0
    tmp = LOG_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8", errors="replace") as f:
        f.writelines(line for line, _ in kept)
    os.replace(tmp, LOG_FILE)
    return dropped


def _log_prune_safely():
    try:
        dropped = _prune_log_file()
    except Exception as e:
        _log_report_disk(False, e)
        return
    if dropped:
        add_log(f"Log cleanup: removed {dropped} old entr{'y' if dropped == 1 else 'ies'} ({LOG_RETENTION_DAYS}-day retention, {LOG_FILE_MAX_BYTES // (1024 * 1024)} MB cap).")


def _log_writer_loop():
    """Background thread: the only code that writes, prunes or replaces LOG_FILE after boot."""
    next_prune = _next_utc_midnight(time.time())     # daily cleanup at 00:00 UTC
    written_since_check = 0
    while True:
        try:
            batch = []
            try:
                batch.append(_log_queue.get(timeout=30))
                while len(batch) < 500:
                    batch.append(_log_queue.get_nowait())
            except queue.Empty:
                pass
            if batch:
                n = _log_append_batch(batch)
                if n is not None:
                    written_since_check += n
            now = time.time()
            if now >= next_prune:
                next_prune = _next_utc_midnight(now)
                written_since_check = 0
                _log_prune_safely()
            elif written_since_check > 256 * 1024:
                written_since_check = 0
                try:
                    if os.path.getsize(LOG_FILE) > LOG_FILE_MAX_BYTES:
                        _log_prune_safely()
                except OSError:
                    pass
        except Exception as e:                         # the writer must never die
            print(f"[LOG] writer error: {e}", flush=True)
            time.sleep(5)


def _log_flush_on_exit():
    """Write whatever is still queued when the process exits normally."""
    batch = []
    while True:
        try:
            batch.append(_log_queue.get_nowait())
        except queue.Empty:
            break
    if batch:
        _log_append_batch(batch)


def get_logs_before(before_id, limit):
    """Entries older than before_id, read from the log file: (entries oldest first, has_more)."""
    limit = max(1, min(int(limit), LOG_PAGE_MAX))
    window = deque(maxlen=limit + 1)
    for i, ts, m in _iter_log_file():
        if i < before_id:
            window.append((i, ts, m))
    has_more = len(window) > limit
    items = list(window)[-limit:]
    return [{"id": i, "ts": ts, "text": f"{_log_ts_prefix(ts)} {m}"} for i, ts, m in items], has_more


def _init_log_persistence():
    """Boot: prune the file, reload the newest entries into RAM (IDs continue), start the writer."""
    global _log_counter, _last_log_day
    tail = deque(maxlen=LOG_MEMORY_ENTRIES)
    max_id = 0
    dropped = 0
    load_error = None
    try:
        dropped = _prune_log_file()
        for i, ts, m in _iter_log_file():
            tail.append((i, ts, m))
            max_id = max(max_id, i)
    except Exception as e:
        load_error = e
    with _log_lock:
        _log_counter = max(_log_counter, max_id)
        for i, ts, m in tail:
            chat_logs.append((i, f"{_log_ts_prefix(ts)} {m}", ts))
        if tail:
            _last_log_day = time.strftime("%Y-%m-%d", time.gmtime(tail[-1][1]))
    threading.Thread(target=_log_writer_loop, name="log-writer", daemon=True).start()
    atexit.register(_log_flush_on_exit)
    if load_error is not None:
        _log_report_disk(False, load_error)
    else:
        extra = f", removed {dropped} old" if dropped else ""
        add_log(f"Loaded {len(tail)} log entries from {LOG_FILE} ({LOG_RETENTION_DAYS}-day retention{extra}).")


_init_log_persistence()
atexit.register(_github_flush)   # v0.3.5.1: runs before the log flush, so its log lines are still saved


def seconds_until_next_midnight_pt():
    """
    Returns (seconds_to_wait, utc_offset_label) for the next 00:00 Pacific
    Time — i.e. YouTube's daily quota reset. Uses zoneinfo so the correct
    PDT (UTC-7) vs PST (UTC-8) offset is derived from today's actual date,
    not hardcoded — this stays correct automatically across DST transitions.
    """
    pt_zone = ZoneInfo("America/Los_Angeles")
    now_pt = datetime.now(pt_zone)

    next_midnight_pt = (now_pt + timedelta(days=1)).replace(
        hour=0, minute=0, second=0, microsecond=0
    )

    seconds_to_wait = (next_midnight_pt - now_pt).total_seconds()

    # UTC offset for Pacific Time at that moment (-7 during PDT, -8 during PST)
    utc_offset_hours = int(-next_midnight_pt.utcoffset().total_seconds() / 3600)
    utc_offset_label = f"{utc_offset_hours:02d}:00"

    return seconds_to_wait, utc_offset_label


# --- Global thread-safe tracking of which video IDs currently have an
# active listener thread running, plus a "stop" flag per stream so the
# Remove button can cleanly signal a listener thread to shut down. ---
active_streams_lock = threading.Lock()
active_stream_ids = set()      # video_ids with a running listener thread
stop_flags = {}                # video_id -> threading.Event(), set() to stop that listener

# v0.3.3.2: listener generations. Every start gets a new, never-reused number so
# a thread that is still shutting down can tell whether it is still the active
# listener for its video ID. Without this, a Remove followed by an immediate
# re-add could have the dying thread wipe the new listener's state.
_stream_lock = threading.Lock()
_stream_generations = {}       # video_id -> current listener generation
_stream_generation_counter = 0 # monotonic; never reset or reused

# v0.3.3.2: live ThemeMasterChat objects, so Remove can terminate them immediately
# instead of waiting for the listener thread's locals to be garbage collected.
_active_chats = {}             # video_id -> ThemeMasterChat core object

# v0.3.3.2: video_id -> liveChatId, needed to drop _mod_status_cache entries
# when a stream is removed (that cache is keyed by liveChatId, not video ID).
_stream_live_chat_ids = {}


def _stop_wait(stop_flag, seconds):
    """Sleep up to `seconds`, returning early (True) if the stream was stopped."""
    if seconds > 0:
        stop_flag.wait(seconds)   # Event.wait, unlike time.sleep, is interruptible
    return stop_flag.is_set()


def _next_stream_generation_locked(video_id):
    """Assign and return a fresh generation for a (re)started listener. Caller holds _stream_lock."""
    global _stream_generation_counter
    _stream_generation_counter += 1
    _stream_generations[video_id] = _stream_generation_counter
    return _stream_generation_counter


# When a stream's channel ID is added/edited on /live while that stream is
# already running in API-fallback mode, ThemeMasterChat would otherwise not be retried
# until the next THEMEMASTERCHAT_RETRY_INTERVAL (10 minutes). This set lets the API
# handler ask a running listener to retry ThemeMasterChat right away instead.
_force_thememasterchat_retry = set()
_force_thememasterchat_retry_lock = threading.Lock()


def request_thememasterchat_retry(video_id):
    with _force_thememasterchat_retry_lock:
        _force_thememasterchat_retry.add(video_id)


def _consume_thememasterchat_retry_request(video_id):
    """True (once) if a retry was requested for this stream; clears the request."""
    with _force_thememasterchat_retry_lock:
        if video_id in _force_thememasterchat_retry:
            _force_thememasterchat_retry.discard(video_id)
            return True
        return False


def _clear_thememasterchat_retry_request(video_id):
    with _force_thememasterchat_retry_lock:
        _force_thememasterchat_retry.discard(video_id)


# v0.3.0.3: live label registry. A listener thread used to keep the label it was started with
# for its whole life, so renaming a stream on /live never reached the running thread's logs.
# The thread now re-reads its label from here, and a rename updates it.
stream_labels = {}
stream_labels_lock = threading.Lock()


def set_stream_label(video_id, label):
    """Record the current display label for a stream (blank falls back to the video ID on read)."""
    with stream_labels_lock:
        stream_labels[video_id] = (label or "").strip()


def get_stream_label(video_id, fallback=None):
    """Current display label for a stream: the registry value, else fallback, else the video ID."""
    with stream_labels_lock:
        label = stream_labels.get(video_id)
    return label or fallback or video_id


def is_stream_running(video_id):
    """True if a listener thread is currently registered for this video ID."""
    with active_streams_lock:
        return video_id in active_stream_ids


def _dispose_chat(chat):
    """Terminate a ThemeMasterChat object and close its HTTP client (safe to call twice)."""
    if chat is None:
        return
    try:
        chat.terminate()
    except Exception:
        pass
    try:
        client = getattr(chat, "_client", None)
        if client is not None:
            client.close()
    except Exception:
        pass


def _register_chat(video_id, chat, generation):
    """Install this thread's ThemeMasterChat object; dispose it if the listener is already stale."""
    with _stream_lock:
        if _stream_generations.get(video_id) != generation:
            stale = True
            old = None
        else:
            stale = False
            old = _active_chats.get(video_id)
            _active_chats[video_id] = chat
    if stale:
        _dispose_chat(chat)       # a Remove happened while this object was being created
    elif old is not None and old is not chat:
        _dispose_chat(old)
    return chat


def _release_chat(video_id, generation=None):
    """Dispose the registered ThemeMasterChat object. With `generation`, only if that thread is still current."""
    with _stream_lock:
        if generation is not None and _stream_generations.get(video_id) != generation:
            return
        chat = _active_chats.pop(video_id, None)
    _dispose_chat(chat)


def _forget_live_chat_id(video_id):
    """Drop a video's liveChatId and its cached bot-mod status (no listener needs them any more)."""
    with _stream_lock:
        live_chat_id = _stream_live_chat_ids.pop(video_id, None)
    if live_chat_id:
        with _mod_status_cache_lock:
            _mod_status_cache.pop(live_chat_id, None)


def start_stream_listener(video_id, label):
    """Start a listener thread for a video ID if one isn't already running."""
    with active_streams_lock:
        if video_id in active_stream_ids:
            add_log(f"'{label}' ({video_id}) already has an active listener — skipping duplicate start.")
            return False
        active_stream_ids.add(video_id)
        stop_flag = threading.Event()
        stop_flags[video_id] = stop_flag
        with _stream_lock:
            generation = _next_stream_generation_locked(video_id)
    set_stream_label(video_id, label)

    thread = threading.Thread(
        target=listen_to_stream,
        args=(video_id, label, stop_flag, generation),
        daemon=True
    )
    thread.start()
    return True


def stop_stream_listener(video_id):
    """Signal a running listener thread for this video_id to stop (used by the /live Remove button)."""
    with active_streams_lock:
        flag = stop_flags.get(video_id)
        if flag:
            flag.set()
        active_stream_ids.discard(video_id)
        stop_flags.pop(video_id, None)
        with _stream_lock:
            _stream_generations.pop(video_id, None)   # invalidates the dying thread
            old_chat = _active_chats.pop(video_id, None)
        with stream_labels_lock:
            stream_labels.pop(video_id, None)
        # Held under active_streams_lock so a Remove + immediate re-add cannot
        # race: the new listener only registers after this cleanup finishes.
        clear_stream_state(video_id)                  # moderation / quiz / mod-status
    _dispose_chat(old_chat)                           # terminate + close ThemeMasterChat now


def _finish_self_stopped(video_id, generation):
    """
    Called by a listener thread on itself when it exits naturally (stream ended,
    too many API errors). Returns False without touching anything if a newer
    listener has since taken over this video ID. Cleanup runs under
    active_streams_lock so a restart cannot interleave and lose its state.
    """
    with active_streams_lock:
        with _stream_lock:
            if _stream_generations.get(video_id) != generation:
                return False
            _stream_generations.pop(video_id, None)
        active_stream_ids.discard(video_id)
        stop_flags.pop(video_id, None)
        with stream_labels_lock:
            stream_labels.pop(video_id, None)
        _clear_thememasterchat_retry_request(video_id)
        # Natural end: chat, labels, mod-status and quiz state go right away;
        # moderation tables stay for the 60-minute grace pruner.
        _forget_live_chat_id(video_id)
        _clear_quiz_state(video_id)
    return True



# --- Bulk stream delete (v0.2.8.0) -----------------------------------------
BULK_DELETE_MAX = 500   # safety cap on one Delete Selected request


def _remove_stream_record(streams, video_id, stop_listener=True):
    """
    Same cleanup the single-stream Remove (DELETE /api/streams/<id>) performs,
    minus the save: drops the record from the in-memory `streams` dict, stops
    its listener, and clears its manual channel ID and pending ThemeMasterChat retry.
    Returns (existed, was_running). The caller saves `streams` once.

    v0.3.4.0: stop_listener=False is for a listener thread that is removing its
    own record. That thread's normal finally-cleanup already stops it, and
    calling stop_stream_listener() there would set the stop flag and make the
    dashboard log claim the stream was removed via /live.
    """
    existed = video_id in streams
    if existed:
        del streams[video_id]
    with active_streams_lock:
        was_running = video_id in active_stream_ids
    if stop_listener:
        stop_stream_listener(video_id)
    thememasterchat_manual_channel_patch.set_manual_channel_id(video_id, None)
    _clear_thememasterchat_retry_request(video_id)
    return existed, was_running


def delete_streams_bulk(video_ids=None, only_stopped=False):
    """
    Delete many streams with ONE load and ONE save (saves can sync to GitHub).
    video_ids: explicit IDs for Delete Selected.
    only_stopped: delete every saved stream that has no running listener right
    now (decided here, on the server, so a stale /live page can't delete a
    stream that has since gone live).
    """
    with _streams_edit_lock:
        streams = load_streams()
        if only_stopped:
            video_ids = list(streams.keys())
        deleted = stopped_running = not_found = 0
        for video_id in (video_ids or []):
            if only_stopped:
                with active_streams_lock:
                    if video_id in active_stream_ids:
                        continue  # went live since the page loaded: leave it alone
            existed, was_running = _remove_stream_record(streams, video_id)
            if existed:
                deleted += 1
                if was_running:
                    stopped_running += 1
            else:
                not_found += 1
        if deleted:
            save_streams(streams)
    kind = "stopped streams" if only_stopped else "selected streams"
    add_log(f"Bulk delete ({kind}): removed {deleted} stream(s) ({stopped_running} were listening and got stopped).")
    return {"deleted": deleted, "stopped_running": stopped_running, "not_found": not_found}


def get_logs_since(since_id):
    """Return (latest_id, [{'id':..,'text':..}, ...]) for entries newer than since_id, oldest first."""
    with _log_lock:
        snapshot = list(chat_logs)
        latest = _log_counter
    return latest, [{"id": i, "text": t, "ts": ts} for i, t, ts in snapshot if i > since_id]


def get_oldest_log_id():
    """Oldest log entry ID available (file or RAM); the dashboard shows "Load older logs" only if its oldest on-screen ID is newer than this."""
    with _log_lock:
        ram_oldest = chat_logs[0][0] if chat_logs else 0
    candidates = [x for x in (ram_oldest, _log_state["oldest"]) if x]
    return min(candidates) if candidates else 0


def get_leaderboard_rows():
    """Top 50 users as plain dicts for /api/leaderboard. Ranking uses the stored integers; "balance" is returned as a decimal string."""
    coins = load_coins()
    ranked = sorted(coins.values(), key=_balance, reverse=True)[:50]
    medals = {1: "🥇", 2: "🥈", 3: "🥉"}
    return [
        {
            "rank": medals.get(i, f"#{i}"),
            "name": r.get('name', 'Unknown'),
            "balance": str(_show_balance(r)),   # decimal string: JSON numbers above 2**53 lose digits in browsers
            "resets": f"{r.get('resetcoins_uses', 0)}/{RESETCOINS_MAX_USES}",
        }
        for i, r in enumerate(ranked, start=1)
    ]


# ---------------------------------------------------------------------------
# Sudo mode (v0.3.4.0: optional): when ADMIN_PASSWORD is set, /channels, /live
# and /moderation are read-only unless the browser carries a valid signed cookie.
# When it is unset/empty, sudo is turned OFF and the dashboard is open access.
# The password lives in the ADMIN_PASSWORD env var (never in the code or repo).
# SESSION_SECRET is optional; if unset, the signing key is derived from the
# password, so changing the password logs everyone out.
# ---------------------------------------------------------------------------
SUDO_COOKIE_NAME = "sudo_session"
SUDO_SESSION_SECONDS = 30 * 24 * 60 * 60      # 30 days
SUDO_MAX_FAILS = 5
SUDO_LOCKOUT_SECONDS = 15 * 60                # 15 minutes
ADMIN_PASSWORD = (os.getenv("ADMIN_PASSWORD") or "").strip()
_SESSION_KEY = (os.getenv("SESSION_SECRET") or ("neilcoins-sudo:" + ADMIN_PASSWORD)).encode("utf-8")
_login_attempts = {}
_login_lock = threading.Lock()
SUDO_AUTH_ROUTES = ("/api/auth/login", "/api/auth/logout")



def _sudo_sign(expiry):
    return hmac.new(_SESSION_KEY, f"sudo:{expiry}".encode("utf-8"), hashlib.sha256).hexdigest()


def make_sudo_token():
    expiry = int(time.time()) + SUDO_SESSION_SECONDS
    return f"{expiry}.{_sudo_sign(expiry)}"


def verify_sudo_token(token):
    if not ADMIN_PASSWORD or not token:
        return False
    try:
        expiry_text, signature = token.split(".", 1)
        expiry = int(expiry_text)
    except ValueError:
        return False
    if expiry < time.time():
        return False
    return hmac.compare_digest(signature, _sudo_sign(expiry))


def sudo_lockout_remaining(ip):
    """Seconds left on this IP's lockout, or 0 if it may try."""
    with _login_lock:
        record = _login_attempts.get(ip)
        if record and record["locked_until"] > time.time():
            return int(record["locked_until"] - time.time()) + 1
    return 0


def sudo_register_failure(ip):
    now = time.time()
    with _login_lock:
        record = _login_attempts.setdefault(ip, {"fails": 0, "locked_until": 0})
        if record["locked_until"] and record["locked_until"] <= now:
            record["fails"] = 0
            record["locked_until"] = 0
        record["fails"] += 1
        if record["fails"] >= SUDO_MAX_FAILS:
            record["locked_until"] = now + SUDO_LOCKOUT_SECONDS
        if len(_login_attempts) > 500:   # keep the table small
            for key in [k for k, v in _login_attempts.items() if v["locked_until"] <= now and v["fails"] < SUDO_MAX_FAILS]:
                del _login_attempts[key]


def sudo_clear_failures(ip):
    with _login_lock:
        _login_attempts.pop(ip, None)


# ---------------------------------------------------------------------------
# v0.2.7: "Select Channel" dropdown + Add/Edit Channel dialog for /live.
# Plain (non-f) strings so CSS/JS braces need no escaping. v0.3.0.0: the CSS is themed
# and added to the dashboard shell; {CHANNEL_UI_HTML} and {CHANNEL_UI_JS} go into the
# /_view/live fragment. Saved channels reach it as window.__SAVED_CHANNELS__.
# ---------------------------------------------------------------------------
CHANNEL_UI_CSS = r"""
                    .picker-btn { display: inline-flex; align-items: center; justify-content: space-between; gap: 10px; min-width: 240px; max-width: 100%; box-sizing: border-box; text-align: left; padding: 8px 12px; margin: 0 8px 8px 0; background: #0d1117; color: #8b949e; border: 1px solid #30363d; border-radius: 4px; }
                    .picker-btn:hover { background: #0d1117; border-color: #58a6ff; }
                    .picker-btn.has-value { color: #58a6ff; border-color: #1f6feb; }
                    .picker-btn .picker-label { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
                    .picker-btn .caret { font-size: 11px; color: #8b949e; }
                    .chback[hidden], .chpanel[hidden], .chmodalback[hidden] { display: none !important; }
                    .chback { position: fixed; inset: 0; z-index: 900; background: transparent; }
                    .chpanel { position: fixed; z-index: 910; display: flex; flex-direction: column; background: #161b22; border: 1px solid #30363d; border-radius: 8px; box-shadow: 0 8px 24px rgba(1, 4, 9, 0.6); overflow: hidden; }
                    .chlist { overflow-y: auto; flex: 1; padding: 4px 0; }
                    .chrow { display: flex; align-items: center; gap: 8px; padding: 8px 8px 8px 12px; cursor: pointer; border-left: 3px solid transparent; }
                    .chrow:hover { background: #21262d; }
                    .chrow:focus { outline: none; background: #21262d; }
                    .chrow:focus-visible { outline: 2px solid #58a6ff; outline-offset: -2px; }
                    .chrow.sel { border-left-color: #58a6ff; background: #1c2128; }
                    .chmain { flex: 1; min-width: 0; }
                    .chname { display: block; color: #c9d1d9; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
                    .chrow.none .chname { color: #8b949e; font-style: italic; }
                    .chsub { display: block; margin-top: 2px; font-size: 12px; color: #8b949e; font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
                    .chedit { margin: 0; padding: 4px 10px; flex: none; }
                    .chfoot { border-top: 1px solid #30363d; padding: 8px; }
                    .chfoot button { width: 100%; margin: 0; }
                    .chempty { padding: 10px 12px; font-size: 13px; color: #8b949e; }
                    .chmodalback { position: fixed; inset: 0; z-index: 1000; display: flex; align-items: center; justify-content: center; padding: 16px; background: rgba(1, 4, 9, 0.72); }
                    .chmodal { width: 100%; max-width: 440px; max-height: 100%; overflow-y: auto; box-sizing: border-box; background: #161b22; border: 1px solid #30363d; border-radius: 8px; padding: 20px; }
                    .chmodal h3 { margin: 0 0 6px 0; color: #58a6ff; }
                    .chmodal label { display: block; margin: 14px 0 4px 0; font-size: 14px; color: #c9d1d9; }
                    .chmodal .chhint { font-size: 12px; color: #8b949e; }
                    .chmodal input { width: 100%; box-sizing: border-box; padding: 8px; background: #0d1117; border: 1px solid #30363d; color: #c9d1d9; border-radius: 4px; }
                    .chmodal .chhelp { margin: 10px 0 0 0; font-size: 12px; color: #8b949e; }
                    .chmodal .chstatus { min-height: 18px; margin: 8px 0 0 0; font-size: 13px; color: #8b949e; }
                    .chmodal .chstatus.err { color: #f85149; }
                    .chactions { display: flex; flex-wrap: wrap; gap: 8px; margin-top: 14px; }
                    .chactions button { margin: 0; }
                    .chactions .chdanger { margin-left: auto; color: #f85149; border-color: #6e2a2d; }
                    @media (max-width: 700px) {
                        .picker-btn { width: 100%; margin-right: 0; }
                        .chback { background: rgba(1, 4, 9, 0.55); }
                        .chpanel.sheet { top: auto !important; left: 0 !important; right: 0 !important; bottom: 0 !important; width: auto !important; max-height: 70vh !important; border-radius: 12px 12px 0 0; }
                        .chmodal { padding: 16px; }
                    }
"""

CHANNEL_UI_HTML = r"""
                <div class="chmodalback" id="chDlgBack" hidden>
                    <div class="chmodal" role="dialog" aria-modal="true" aria-labelledby="chDlgTitle">
                        <h3 id="chDlgTitle">Add Channel ID</h3>
                        <label for="chDlgName">Display name <span class="chhint">(Optional but Recommended to prevent confusion)</span></label>
                        <input type="text" id="chDlgName" maxlength="60" autocomplete="off" placeholder="e.g. My main channel">
                        <label for="chDlgInput">Handle or Channel ID</label>
                        <input type="text" id="chDlgInput" autocomplete="off" autocapitalize="off" spellcheck="false" placeholder="@handle or UC... (24 characters)">
                        <p class="chhelp">
                            A handle (like @name) or a youtube.com link is looked up automatically. If that lookup fails
                            from the server, paste the channel ID instead (YouTube Studio, Settings, Channel, Advanced settings).
                            Use the stream creator's channel, not your bot's.
                        </p>
                        <p class="chstatus" id="chDlgStatus" role="status" aria-live="polite"></p>
                        <div class="chactions">
                            <button type="button" id="chDlgSave" class="add-btn">Save</button>
                            <button type="button" id="chDlgCancel">Cancel</button>
                            <button type="button" id="chDlgDelete" class="chdanger" hidden>Delete</button>
                        </div>
                    </div>
                </div>
"""

CHANNEL_UI_JS = r"""
(function () {
    var channels = [];
    var selectedId = '';      // the Add Live Stream box's choice ('' = none)
    var panelState = null;    // {anchor, selectedId, onPick} while the dropdown is open
    var dlgState = null;      // {editingId, lastFocus} while the dialog is open
    var $ = function (id) { return document.getElementById(id); };

    function shortId(id) { return id.length > 14 ? id.slice(0, 6) + '\u2026' + id.slice(-6) : id; }
    function labelOf(c) { return c.name || c.handle || shortId(c.id); }
    function subOf(c) {
        if (c.name && c.handle) return c.handle + ' (' + shortId(c.id) + ')';
        if (c.name || c.handle) return shortId(c.id);
        return '';
    }
    function findChannel(id) {
        for (var i = 0; i < channels.length; i++) { if (channels[i].id === id) return channels[i]; }
        return null;
    }
    function parseJson(r) { return r.json().then(function (d) { return { ok: r.ok, d: d }; }); }

    function setChannels(list) {
        channels = (list || []).slice();
        if (selectedId && !findChannel(selectedId)) selectedId = '';
        updateTrigger();
        if (panelState) renderPanel();
    }

    function updateTrigger() {
        var btn = $('channelPickerBtn');
        if (!btn) return;
        var c = selectedId ? findChannel(selectedId) : null;
        btn.querySelector('.picker-label').textContent = c ? labelOf(c) : 'Select Channel (optional)';
        btn.classList.toggle('has-value', !!c);
    }

    // ---- dropdown panel ----
    var backdrop = document.createElement('div');
    backdrop.className = 'chback';
    backdrop.hidden = true;
    var panel = document.createElement('div');
    panel.className = 'chpanel';
    panel.hidden = true;
    panel.setAttribute('role', 'dialog');
    panel.setAttribute('aria-label', 'Select channel');
    document.body.appendChild(backdrop);
    document.body.appendChild(panel);
    backdrop.addEventListener('click', function () { closePicker(); });

    function makeRow(c, st) {
        var isNone = !c;
        var isSel = isNone ? !st.selectedId : c.id === st.selectedId;
        var row = document.createElement('div');
        row.className = 'chrow' + (isNone ? ' none' : '') + (isSel ? ' sel' : '');
        row.setAttribute('role', 'option');
        row.setAttribute('aria-selected', isSel ? 'true' : 'false');
        row.tabIndex = 0;

        var main = document.createElement('div');
        main.className = 'chmain';
        var nm = document.createElement('span');
        nm.className = 'chname';
        nm.textContent = isNone ? 'None (automatic lookup)' : labelOf(c);
        main.appendChild(nm);
        if (!isNone) {
            var s = subOf(c);
            if (s) {
                var sub = document.createElement('span');
                sub.className = 'chsub';
                sub.textContent = s;
                main.appendChild(sub);
            }
        }
        row.appendChild(main);

        if (!isNone) {
            var ed = document.createElement('button');
            ed.type = 'button';
            ed.className = 'chedit';
            ed.textContent = '\u270F\uFE0F';
            ed.title = 'Edit';
            ed.setAttribute('aria-label', 'Edit ' + labelOf(c));
            ed.addEventListener('click', function (e) { e.stopPropagation(); openDialog(c); });
            row.appendChild(ed);
        }

        row.addEventListener('click', function () { pick(isNone ? '' : c.id); });
        row.addEventListener('keydown', function (e) {
            if (e.target !== row) return;
            if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); pick(isNone ? '' : c.id); return; }
            if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
                e.preventDefault();
                var rows = Array.prototype.slice.call(panel.querySelectorAll('.chrow'));
                var next = rows[rows.indexOf(row) + (e.key === 'ArrowDown' ? 1 : -1)];
                if (next) next.focus();
            }
        });
        return row;
    }

    function renderPanel() {
        var st = panelState;
        if (!st) return;
        panel.textContent = '';
        var list = document.createElement('div');
        list.className = 'chlist';
        list.setAttribute('role', 'listbox');
        list.appendChild(makeRow(null, st));
        if (!channels.length) {
            var empty = document.createElement('div');
            empty.className = 'chempty';
            empty.textContent = 'No saved channels yet. Use Add Channel ID below.';
            list.appendChild(empty);
        }
        channels.forEach(function (c) { list.appendChild(makeRow(c, st)); });
        panel.appendChild(list);

        var foot = document.createElement('div');
        foot.className = 'chfoot';
        var add = document.createElement('button');
        add.type = 'button';
        add.className = 'add-btn';
        add.textContent = '\u2795 Add Channel ID';
        add.addEventListener('click', function () { openDialog(null); });
        foot.appendChild(add);
        panel.appendChild(foot);
    }

    function positionPanel() {
        if (!panelState) return;
        if (window.innerWidth <= 700) {
            panel.classList.add('sheet');
            panel.style.top = panel.style.left = panel.style.bottom = panel.style.width = panel.style.maxHeight = '';
            return;
        }
        panel.classList.remove('sheet');
        var r = panelState.anchor.getBoundingClientRect();
        var w = Math.min(380, window.innerWidth - 16);
        var left = Math.max(8, Math.min(r.left, window.innerWidth - w - 8));
        var below = window.innerHeight - r.bottom - 12;
        var above = r.top - 12;
        panel.style.width = w + 'px';
        panel.style.left = left + 'px';
        if (below < 240 && above > below) {
            panel.style.top = 'auto';
            panel.style.bottom = (window.innerHeight - r.top + 4) + 'px';
            panel.style.maxHeight = Math.max(160, above) + 'px';
        } else {
            panel.style.bottom = 'auto';
            panel.style.top = (r.bottom + 4) + 'px';
            panel.style.maxHeight = Math.max(160, below) + 'px';
        }
    }
    window.addEventListener('resize', positionPanel);
    window.addEventListener('scroll', positionPanel, true);

    function openPicker(anchor, opts) {
        closePicker(true);
        panelState = { anchor: anchor, selectedId: opts.selectedId || '', onPick: opts.onPick };
        renderPanel();
        backdrop.hidden = false;
        panel.hidden = false;
        anchor.setAttribute('aria-expanded', 'true');
        positionPanel();
        var first = panel.querySelector('.chrow.sel') || panel.querySelector('.chrow');
        if (first) first.focus();
    }

    function closePicker(noRefocus) {
        if (!panelState) return;
        var a = panelState.anchor;
        panelState = null;
        panel.hidden = true;
        backdrop.hidden = true;
        panel.textContent = '';
        if (a) {
            a.setAttribute('aria-expanded', 'false');
            if (!noRefocus && a.focus) a.focus();
        }
    }

    function pick(id) {
        var st = panelState;
        if (!st) return;
        closePicker(true);
        st.onPick(id);
    }

    // ---- add / edit dialog ----
    var dlgBack = $('chDlgBack');
    function setStatus(msg, isErr) {
        var el = $('chDlgStatus');
        el.textContent = msg || '';
        el.classList.toggle('err', !!isErr);
    }
    function setBusy(busy) {
        ['chDlgSave', 'chDlgCancel', 'chDlgDelete'].forEach(function (id) { $(id).disabled = busy; });
    }

    function openDialog(c) {
        dlgState = { editingId: c ? c.id : '', lastFocus: document.activeElement };
        $('chDlgTitle').textContent = c ? 'Edit Channel' : 'Add Channel ID';
        $('chDlgName').value = c ? c.name : '';
        $('chDlgInput').value = c ? (c.handle || c.id) : '';
        $('chDlgDelete').hidden = !c;
        setStatus('');
        setBusy(false);
        dlgBack.hidden = false;
        // Add: start on the display name (recommended). Edit: same.
        setTimeout(function () { $('chDlgName').focus(); }, 30);
    }

    function closeDialog() {
        if (!dlgState) return;
        var back = dlgState.lastFocus;
        dlgState = null;
        dlgBack.hidden = true;
        if (back && back.focus && document.body.contains(back)) back.focus();
    }

    function saveDialog() {
        if (!dlgState) return;
        var editedId = dlgState.editingId;
        var name = $('chDlgName').value.trim();
        var input = $('chDlgInput').value.trim();
        if (!input) { setStatus('Enter a handle or a channel ID.', true); return; }

        setBusy(true);
        setStatus(/^@|youtube\.com/i.test(input) || !/^UC/.test(input) ? 'Looking up the channel\u2026' : 'Saving\u2026');
        fetch('/api/channels', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ id: editedId, name: name, input: input })
        }).then(parseJson).then(function (res) {
            setBusy(false);
            var d = res.d || {};
            if (!res.ok) {
                if (d.channels) setChannels(d.channels);
                setStatus(d.message || 'Could not save.', true);
                return;
            }
            // Editing can change the ID (re-keyed): keep any selection pointing at it.
            if (editedId && d.channel && d.channel.id !== editedId) {
                if (selectedId === editedId) selectedId = d.channel.id;
                if (panelState && panelState.selectedId === editedId) panelState.selectedId = d.channel.id;
            }
            setChannels(d.channels);
            closeDialog();
            // Newly added channel: select it right away.
            if (!editedId && d.channel && panelState) pick(d.channel.id);
        }).catch(function (e) {
            setBusy(false);
            setStatus('Error: ' + e, true);
        });
    }

    function deleteFromDialog() {
        if (!dlgState || !dlgState.editingId) return;
        var id = dlgState.editingId;
        var c = findChannel(id);
        if (!confirm('Delete "' + (c ? labelOf(c) : id) + '" from the saved list?\nStreams already using it keep their channel ID.')) return;
        setBusy(true);
        setStatus('Deleting\u2026');
        fetch('/api/channels/' + encodeURIComponent(id), { method: 'DELETE' })
            .then(parseJson).then(function (res) {
                setBusy(false);
                var d = res.d || {};
                if (d.channels) setChannels(d.channels);
                if (!res.ok) { setStatus(d.message || 'Could not delete.', true); return; }
                if (panelState && panelState.selectedId === id) panelState.selectedId = '';
                closeDialog();
                if (panelState) renderPanel();
            }).catch(function (e) {
                setBusy(false);
                setStatus('Error: ' + e, true);
            });
    }

    $('chDlgSave').addEventListener('click', saveDialog);
    $('chDlgCancel').addEventListener('click', function () { closeDialog(); });
    $('chDlgDelete').addEventListener('click', deleteFromDialog);
    ['chDlgName', 'chDlgInput'].forEach(function (id) {
        $(id).addEventListener('keydown', function (e) { if (e.key === 'Enter') { e.preventDefault(); saveDialog(); } });
    });

    // Keep Tab inside the dialog while it is open.
    dlgBack.addEventListener('keydown', function (e) {
        if (e.key !== 'Tab') return;
        var items = Array.prototype.slice.call(dlgBack.querySelectorAll('input, button')).filter(function (el) {
            return !el.disabled && !el.hidden && el.offsetParent !== null;
        });
        if (!items.length) return;
        var first = items[0], last = items[items.length - 1];
        if (e.shiftKey && document.activeElement === first) { e.preventDefault(); last.focus(); }
        else if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus(); }
    });

    // Escape closes the dialog first, then the dropdown.
    document.addEventListener('keydown', function (e) {
        if (e.key !== 'Escape') return;
        if (dlgState) { if (!$('chDlgSave').disabled) closeDialog(); }
        else if (panelState) closePicker();
    });

    // ---- wiring ----
    var trigger = $('channelPickerBtn');
    if (trigger) {
        trigger.addEventListener('click', function () {
            openPicker(trigger, {
                selectedId: selectedId,
                onPick: function (id) { selectedId = id; updateTrigger(); }
            });
        });
    }

    window.getSelectedChannelId = function () { return selectedId; };

    // Per-row "Change Channel" button in the streams table.
    window.changeChannel = function (videoId, currentId, btn) {
        openPicker(btn, {
            selectedId: currentId,
            onPick: function (id) {
                if (id === currentId) return;
                fetch('/api/streams', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ video_id: videoId, channel_id: id })
                }).then(function (r) { return r.json(); }).then(function (data) {
                    alert(data.message);
                    if (window.__refreshView) window.__refreshView('live'); else location.reload();
                }).catch(function (e) { alert('Error: ' + e); });
            }
        });
    };

    setChannels(window.__SAVED_CHANNELS__ || []);
})();
"""

# --- SillyDev Port Binding & HTTP Server ---
# ---------------------------------------------------------------------------
# v0.3.0.0 dashboard: one shell page with hash routing (/#/home, /#/logs, ...).
# The shell is a plain (non-f) string; __BOOT__ becomes JSON (admin flag, commands, counts).
# Channels, Live and Moderation are served as fragments (/_view/channels, /_view/live, /_view/moderation) and run inside the shell.
# ---------------------------------------------------------------------------

# v0.3.7.0: CHAT_LINK_BASE_URL has NO default. It is the public address of YOUR dashboard, used for the
# links !commands and !leaderboard post in chat (no trailing slash needed). YouTube chat only makes
# https:// links clickable, so a plain http://IP:port address works but is not clickable. While it is
# empty (or does not start with http:// or https://) those two commands tell viewers the page isn't set up.
# v0.3.6.0: set TRUST_PROXY=1 in .env only when a reverse proxy (nginx, Cloudflare...) is in front of the bot.
TRUST_PROXY = os.getenv("TRUST_PROXY", "").strip().lower() in ("1", "true", "yes", "on")
_chat_link_raw = os.getenv("CHAT_LINK_BASE_URL", "").strip()
CHAT_LINK_BASE_URL = _chat_link_raw.rstrip("/") if _chat_link_raw.lower().startswith(("http://", "https://")) else ""
BOT_STARTED_AT = time.time()
DASHBOARD_PAGES = ("home", "commands", "leaderboard", "logs", "channels", "live", "moderation", "themes")


def _cached_user_count():
    """Number of NeilCoins users from the in-memory cache only (None until it is warm).
    Never calls load_coins(): that can fetch from GitHub, and a page load must not wait on the network."""
    with _coins_backup_lock:
        return len(_coins_cache) if _coins_cache is not None else None


DASHBOARD_COMMANDS = [('hello / hi / hey', 'Greets the user.'), ('!revertical', 'dawg WHO said "revertical" 😭✌️'), ('!random / !rand', 'Tells a random joke.'), ('!chatmbr <query> / !ai <query>', 'Asks ChatMBR a question.'), ('E', 'E'), ('!say <text>', 'Makes the bot repeat your text.'), ('!commands / !help', 'Displays this command list page.'), ('!coins', 'Shows your current NeilCoins balance.'), ('!gamble <number>', 'Bets that many NeilCoins — 50/50 chance to double it or lose it.'), ('!giftcoins / !giftpoint @Username <coins>', "Gifts NeilCoins to another user (can't gift yourself)."), ('!resetcoins', 'Grants +25 NeilCoins, but only if your balance is exactly 0. Max 5 uses ever.'), ('!angryrevertical', 'Lose 1,000 NeilCoins, but only if your balance is above 1,000.'), ('!leaderboard', 'Links to the /leaderboard page (top 50 users by NeilCoins).'), ('!quiz', 'Starts a 3 minute tech quiz with A, B, C, D choices (one quiz at a time per stream).'), ('!ans a', 'Answers the quiz (a, b, c or d). The first correct answer wins +67 NeilCoins. Wrong answers cost nothing and you can try again.')]

# The channel picker/dialog CSS was written for the old dark pages; map its hex palette onto the theme variables.
_THEME_HEX = {"#0d1117": "var(--bg)", "#161b22": "var(--surface)", "#30363d": "var(--line)", "#21262d": "var(--surface2)",
              "#1c2128": "var(--surface2)", "#c9d1d9": "var(--ink)", "#8b949e": "var(--muted)", "#58a6ff": "var(--accent)",
              "#1f6feb": "var(--accent)", "#f85149": "var(--bad)", "#6e2a2d": "var(--bad)"}


def _theme_css(css_text):
    return re.sub(r"#[0-9a-fA-F]{6}\b", lambda m: _THEME_HEX.get(m.group(0).lower(), m.group(0)), css_text)


DASHBOARD_SHELL_HTML = (r"""<!DOCTYPE html>
<html lang="en" data-theme="light">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>__BOT_NAME__</title>
<link rel="icon" type="image/svg+xml" href="/favicon.svg?v=__VERSION__">
<link rel="icon" type="image/png" sizes="32x32" href="/favicon-32.png?v=__VERSION__">
<link rel="apple-touch-icon" href="/apple-touch-icon.png?v=__VERSION__">
<meta name="theme-color" content="#f4f1ea">
<script>
/* Theme engine (v0.3.1.0). Modes: system (default) | light | dark | black.
   <html data-theme> always holds the RESOLVED theme (light | dark | black), so all CSS keeps working.
   Runs before first paint (no flash) and follows the phone's light/dark setting live while mode is "system". */
(function () {
  var KEY = 'tmb-theme-mode', BKEY = 'tmb-system-black', MODES = ['system', 'light', 'dark', 'black'];
  var BAR = { light: '#f4f1ea', dark: '#11141b', black: '#000000' };
  var mq = null; try { mq = window.matchMedia('(prefers-color-scheme: dark)'); } catch (e) {}
  function load(k) { try { return localStorage.getItem(k); } catch (e) { return null; } }
  function save(k, v) { try { localStorage.setItem(k, v); return true; } catch (e) { return false; } }
  var st = { mode: 'system', sysBlack: false };
  var m = load(KEY); if (MODES.indexOf(m) > -1) st.mode = m;
  st.sysBlack = load(BKEY) === '1';
  function phoneDark() { return !!(mq && mq.matches); }
  function resolve() {
    if (st.mode !== 'system') return st.mode;
    if (!phoneDark()) return 'light';
    return st.sysBlack ? 'black' : 'dark';
  }
  function apply() {
    var t = resolve();
    document.documentElement.setAttribute('data-theme', t);
    var meta = document.querySelector('meta[name="theme-color"]'); if (meta) meta.setAttribute('content', BAR[t]);
    try { document.dispatchEvent(new Event('tmb-theme-change')); } catch (e) {}
    return t;
  }
  if (mq) {
    var onPhone = function () { if (st.mode === 'system') apply(); };
    if (mq.addEventListener) mq.addEventListener('change', onPhone); else if (mq.addListener) mq.addListener(onPhone);
  }
  window.__tmbTheme = {
    state: st, resolve: resolve, phoneDark: phoneDark, apply: apply,
    setMode: function (v) { if (MODES.indexOf(v) < 0) v = 'system'; st.mode = v; var ok = save(KEY, v); apply(); return ok; },
    setSysBlack: function (on) { st.sysBlack = !!on; var ok = save(BKEY, on ? '1' : '0'); apply(); return ok; }
  };
  apply();
})();
</script>
<style>
:root{--bg:#f4f1ea;--surface:#fffdf9;--surface2:#efeae0;--ink:#1f2430;--muted:#6a6f7b;--line:#ddd6c8;--accent:#b4440b;--accent-ink:#fff;--ok:#2d7a46;--warn:#a86a00;--bad:#b42318;--term:#faf8f3;--shadow:0 1px 2px rgba(31,36,48,.06),0 6px 18px rgba(31,36,48,.05);color-scheme:light}
:root[data-theme="black"]{--bg:#000000;--surface:#0b0b0b;--surface2:#161616;--ink:#ebe8e1;--muted:#8d94a3;--line:#262626;--accent:#f0913a;--accent-ink:#1a1206;--ok:#4cc27a;--warn:#e2a23b;--bad:#f2766b;--term:#050505;--shadow:0 1px 2px rgba(0,0,0,.6),0 6px 18px rgba(0,0,0,.5);color-scheme:dark}
:root[data-theme="dark"]{--bg:#11141b;--surface:#1a1f2a;--surface2:#232a38;--ink:#ebe8e1;--muted:#98a0b0;--line:#2c3445;--accent:#f0913a;--accent-ink:#1a1206;--ok:#4cc27a;--warn:#e2a23b;--bad:#f2766b;--term:#0d1016;--shadow:0 1px 2px rgba(0,0,0,.3),0 6px 18px rgba(0,0,0,.25);color-scheme:dark}
*{box-sizing:border-box}
html,body{margin:0;height:100%}
body{background:var(--bg);color:var(--ink);font:15px/1.5 "Segoe UI",system-ui,-apple-system,Roboto,Helvetica,Arial,sans-serif}
code,.mono{font-family:ui-monospace,"SF Mono",Menlo,Consolas,monospace}
code{background:var(--surface2);padding:2px 6px;border-radius:5px;font-size:.88em}
a{color:var(--accent)}
button,input,select,textarea{font:inherit;color:inherit}
button{cursor:pointer;background:var(--surface2);border:1px solid var(--line);border-radius:8px;padding:8px 14px;min-height:38px}
button:hover:not(:disabled){border-color:var(--accent)}
a.btn{display:inline-flex;align-items:center;justify-content:center;text-decoration:none;color:var(--ink);background:var(--surface2);border:1px solid var(--line);border-radius:8px;padding:8px 14px;min-height:38px}
a.btn:hover{border-color:var(--accent)}
a.btn.primary{background:var(--accent);color:var(--accent-ink);border-color:var(--accent);font-weight:600}
:focus-visible{outline:2px solid var(--accent);outline-offset:2px}
button.primary{background:var(--accent);color:var(--accent-ink);border-color:var(--accent);font-weight:600}
button.danger{color:var(--bad)}
button:disabled,input:disabled,select:disabled,textarea:disabled{opacity:.5;cursor:not-allowed}
input[type=text],input[type=password],input[type=number],select,textarea{background:var(--bg);border:1px solid var(--line);border-radius:8px;padding:8px 10px;min-height:38px;max-width:100%}
textarea{width:100%;min-height:60px}
.app{display:grid;grid-template-columns:230px 1fr;min-height:100%}
.side{background:var(--surface);border-right:1px solid var(--line);padding:18px 14px;position:sticky;top:0;align-self:start;height:100vh;display:flex;flex-direction:column;gap:14px}
.brand{display:flex;align-items:center;gap:10px;font-weight:700;font-size:17px;letter-spacing:-.01em}
.brand i{width:30px;height:30px;border-radius:9px;background:var(--accent);color:var(--accent-ink);display:grid;place-items:center;font-style:normal;font-weight:800}
.brand small{display:block;font-weight:500;font-size:11px;color:var(--muted)}
nav{display:flex;flex-direction:column;gap:2px}
nav a{display:flex;align-items:center;gap:10px;padding:9px 12px;border-radius:9px;color:var(--ink);text-decoration:none;font-weight:500}
nav a:hover{background:var(--surface2)}
nav a.on{background:var(--accent);color:var(--accent-ink)}
.sudo{margin-top:auto;border:1px solid var(--line);border-radius:12px;padding:12px;background:var(--bg)}
.sudo .st{font-size:12px;color:var(--muted);margin-bottom:8px}
.sudo.on .st{color:var(--ok)}
.sudo button{width:100%}
main{padding:28px clamp(16px,4vw,40px) 60px;max-width:1100px;width:100%}
h1{font-size:26px;margin:0 0 4px;letter-spacing:-.02em}
.sub{color:var(--muted);margin:0 0 22px}
#view.refreshing{opacity:.45;transition:opacity .15s}
.rf-badge{position:fixed;top:14px;left:50%;transform:translateX(-50%);z-index:60;background:var(--surface);color:var(--ink);border:1px solid var(--line);border-radius:999px;padding:6px 16px;font-size:13px;box-shadow:var(--shadow)}
.qrow{margin-bottom:14px}.qtitle{font-weight:600;font-size:14px;margin-bottom:6px}
.qbar{height:12px;border-radius:999px;background:var(--line);overflow:hidden}
.qfill{height:100%;border-radius:999px;transition:width .4s}
.q-ok{background:var(--ok)}.q-warn{background:var(--warn)}.q-crit{background:var(--bad)}
.upd{background:var(--surface);border:1px solid var(--warn);border-left:6px solid var(--warn);border-radius:12px;padding:12px 14px;margin-bottom:14px;font-size:14px}.upd a{display:inline-block;margin-top:6px;font-weight:600}
.qmeta{display:flex;justify-content:space-between;font-size:12px;color:var(--muted);margin-top:4px}
.card{background:var(--surface);border:1px solid var(--line);border-radius:14px;padding:18px;box-shadow:var(--shadow);margin-bottom:16px}
.card h3{margin:0 0 10px;font-size:15px}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:14px;margin-bottom:16px}
.stat{background:var(--surface);border:1px solid var(--line);border-radius:14px;padding:16px;box-shadow:var(--shadow)}
.stat b{display:block;font-size:28px;letter-spacing:-.02em}
.stat span{color:var(--muted);font-size:13px}
.hero{background:var(--surface);border:1px solid var(--line);border-radius:16px;padding:26px;margin-bottom:16px;box-shadow:var(--shadow);border-left:6px solid var(--accent)}
.hero h1{font-size:30px}
.dot{display:inline-block;width:9px;height:9px;border-radius:50%;background:var(--ok);margin-right:6px}
.tablewrap{overflow-x:auto;-webkit-overflow-scrolling:touch}
table{width:100%;border-collapse:collapse}
th,td{text-align:left;padding:10px 12px;border-bottom:1px solid var(--line);vertical-align:middle}
th{font-size:12px;text-transform:uppercase;letter-spacing:.05em;color:var(--muted)}
.row{display:flex;gap:8px;flex-wrap:wrap;align-items:center}
label.f{display:block;font-size:13px;color:var(--muted);margin:10px 0 4px}
.term{background:var(--term);border:1px solid var(--line);border-radius:12px;height:min(62vh,520px);overflow-y:auto;padding:10px 14px;font-size:13px;position:relative}
.term div{padding:3px 0;border-bottom:1px solid var(--line);word-break:break-word}
.term .logsep{text-align:center;color:var(--muted);font-weight:600;border-bottom:0;padding:10px 0 4px}
.term #loglist{padding:0;border-bottom:0}
.term .logmore{text-align:center;border-bottom:0;padding:4px 0 10px}
.term .t{color:var(--muted)}
.lockbar{background:var(--surface2);border:1px dashed var(--line);border-radius:10px;padding:9px 12px;font-size:13px;margin-bottom:14px}
.themes{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(160px,100%),1fr));gap:16px}
.tnote{color:var(--muted);margin:14px 0 0}
.tcheck{display:flex;align-items:flex-start;gap:10px;margin-top:14px;padding:12px 14px;border:1px solid var(--line);border-radius:12px;background:var(--surface);cursor:pointer}
.tcheck input{width:20px;height:20px;margin:2px 0 0;accent-color:var(--accent);flex:none}
.tcheck small{display:block;color:var(--muted)}
.tcard{border:2px solid var(--line);border-radius:14px;padding:14px;background:var(--surface);text-align:left;display:block;width:100%}
.tcard.sel{border-color:var(--accent)}
.swatch{border-radius:10px;height:92px;margin-bottom:10px;padding:10px;display:flex;flex-direction:column;gap:6px;border:1px solid #8884}
.swatch i{display:block;height:10px;border-radius:5px}
.nf{text-align:center;padding:60px 10px}
.nf .big{font-size:clamp(70px,18vw,140px);font-weight:800;letter-spacing:-.05em;color:var(--accent);line-height:1}
#toast{position:fixed;left:50%;bottom:22px;transform:translateX(-50%);background:var(--ink);color:var(--bg);padding:10px 16px;border-radius:10px;font-size:14px;z-index:60;max-width:90vw}
#toast[hidden],#modal[hidden]{display:none}
#modal{position:fixed;inset:0;background:rgba(5,8,14,.6);display:grid;z-index:50;padding:16px;overflow-y:auto;overscroll-behavior:contain}
#modal .box{background:var(--surface);border:1px solid var(--line);border-radius:14px;padding:20px;width:min(380px,100%);margin:auto;overflow-wrap:anywhere}
#modal h3{margin:0 0 6px}
.tag{font-size:11px;background:var(--warn);color:#fff;border-radius:6px;padding:2px 6px;margin-left:6px;vertical-align:middle}
@media (max-width:820px){
  .app{grid-template-columns:1fr}
  .side{position:sticky;top:0;z-index:20;height:auto;flex-direction:row;flex-wrap:wrap;align-items:center;padding:10px 12px;gap:8px;border-right:0;border-bottom:1px solid var(--line)}
  .brand small{display:none}
  nav{flex-direction:row;overflow-x:auto;order:3;width:100%;gap:4px;padding-bottom:2px}
  nav a{white-space:nowrap;padding:8px 12px}
  .sudo{margin:0 0 0 auto;padding:6px 8px;display:flex;align-items:center;gap:8px}
  .sudo .st{margin:0}
  .sudo button{width:auto;min-height:34px;padding:4px 10px}
  input[type=text],input[type=password],input[type=number],select,textarea{font-size:16px}
  main{padding-top:18px}
}

/* ===== responsive + accessibility layer ===== */
.app{overflow-x:clip}
.side,main{min-width:0}
.statsbox{container-type:inline-size}
body{padding-left:env(safe-area-inset-left,0px);padding-right:env(safe-area-inset-right,0px)}
#toast{bottom:calc(22px + env(safe-area-inset-bottom,0px))}
code,td,.mono,.term div{overflow-wrap:anywhere}
nav{scrollbar-width:thin;overscroll-behavior-x:contain}
.vh{position:absolute;width:1px;height:1px;margin:-1px;padding:0;border:0;overflow:hidden;clip-path:inset(50%);white-space:nowrap}
.cell-label{display:none}
label.cell-label.ctl{display:block;position:absolute;width:1px;height:1px;margin:-1px;overflow:hidden;clip-path:inset(50%);white-space:nowrap}
.ts{white-space:nowrap}
.act{padding:3px 0}
.grow{flex:1;min-width:150px}.w70{width:70px}.w80{width:80px}
.grid.stats{grid-template-columns:repeat(2,minmax(0,1fr))}
.stat b{overflow-wrap:anywhere;font-size:22px}
.stat span{overflow-wrap:anywhere}
.stat b.up{font-size:22px;font-variant-numeric:tabular-nums;overflow-wrap:normal}
.nw{white-space:nowrap}
.lb td.usr{overflow-wrap:break-word}
.lb td.bal{overflow-wrap:normal;word-break:keep-all}
@media (max-width:640px){ .lbcard{padding:10px} .lb th,.lb td{padding:8px 4px} .lb td{font-size:14px} .lb th{font-size:11px;letter-spacing:.03em} }
@container (min-width:640px){
  .grid.stats{grid-template-columns:repeat(4,minmax(0,1fr))}
  .stat b{font-size:28px;font-size:clamp(22px,3.6cqi,28px)}
}
@container (max-width:639px){ .stat b{font-size:clamp(20px,7cqi,24px)} .stat b.up{font-size:16px} }
@media (max-width:820px){
  nav{position:relative;scroll-padding-inline:12px;-webkit-overflow-scrolling:touch}
  nav a{flex:0 0 auto}
}
@media (max-width:640px){
  main{padding:14px 12px 40px}
  h1{font-size:22px}.hero{padding:18px}.hero h1{font-size:24px}.sub{margin-bottom:16px}
  .card{padding:14px;margin-bottom:12px;border-radius:12px}
  .stat{padding:12px}
  th,td{padding:8px 10px}
  .term{padding:8px 10px;height:min(65vh,560px);min-height:240px}
  .nf{padding:36px 6px}.tcard{padding:12px}
  .addform>*{flex:1 1 100%}
  .bulk>button{flex:1 1 140px}
  .fields>label{flex:1 1 100%;display:flex;align-items:center;justify-content:space-between;gap:10px}
  .fields>button{flex:1 1 100%}
  .fields input[type=number]{width:96px}
  /* stacked cards for the Live and Moderation per-stream tables */
  .stk,.stk tbody,.stk tr,.stk td{display:block}
  .stk thead{display:block;position:absolute;width:1px;height:1px;margin:-1px;overflow:hidden;clip-path:inset(50%);white-space:nowrap}
  .stk tr{border:1px solid var(--line);border-radius:12px;background:var(--bg);padding:2px 12px;margin-bottom:12px}
  .stk td{display:flex;align-items:center;justify-content:space-between;gap:12px;border-bottom:1px dashed var(--line);padding:9px 0}
  .stk tr td:last-child{border-bottom:0}
  .stk .cell-label,.stk label.cell-label.ctl{display:block;position:static;width:auto;height:auto;margin:0;overflow:visible;clip-path:none;white-space:normal;flex:0 0 38%;font-size:12px;text-transform:uppercase;letter-spacing:.05em;color:var(--muted)}
  .stk .cv{flex:1 1 auto;min-width:0;text-align:right}
  .stk input[type=checkbox]{margin-left:auto}
  .stk input[type=number]{width:96px}
  .stk .btns{flex:1 1 auto;justify-content:flex-end}
}
@media (max-width:480px){
  .brand{font-size:15px;min-width:0}.brand i{width:26px;height:26px}
  .sudo .st{position:absolute;width:1px;height:1px;margin:-1px;overflow:hidden;clip-path:inset(50%);white-space:nowrap}
}
@media (pointer:coarse){
  button,a.btn,nav a,.sudo button,input[type=text],input[type=password],input[type=number],select{min-height:44px}
  input[type=checkbox]{width:22px;height:22px}
}

/* ===== Live / Moderation fragments (existing markup, themed) ===== */
.frag .box,.frag .add-box{background:var(--surface);border:1px solid var(--line);border-radius:14px;padding:18px;box-shadow:var(--shadow);margin-bottom:16px}
.frag h2{font-size:18px;margin:20px 0 8px;letter-spacing:-.01em}
.frag h3{margin:0 0 8px;font-size:15px}
.frag .note{color:var(--muted);font-size:13px}
.frag .box label,.frag .add-box label{display:block;margin:10px 0 4px;color:var(--muted);font-size:13px}
.frag input[type=text]:not(.grow),.frag textarea{width:100%}
.frag textarea{min-height:70px;margin-bottom:8px;font-family:ui-monospace,Menlo,Consolas,monospace;font-size:13px}
.frag .add-box input{margin:0 8px 8px 0}
.frag .add-btn,.frag .save-btn{background:var(--ok);color:var(--bg);border-color:var(--ok);font-weight:700}
.frag-mod .add-btn{background:var(--accent);color:var(--accent-ink);border-color:var(--accent);font-weight:700}
.frag .copy-btn{background:var(--warn);color:var(--bg);border-color:var(--warn);font-weight:700}
.frag .danger-btn,.frag .delete-btn{background:var(--bad);color:var(--bg);border-color:var(--bad);font-weight:700}
.frag .bulk-bar{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin:10px 0}
.frag .bulk-bar button{margin:0}
.frag .stream-check,.frag #selectAllStreams{width:20px;height:20px;cursor:pointer}
.frag .box button,.frag .add-box button{margin:4px 8px 4px 0}
.frag .sa-text{display:none}
@media (max-width:640px){
  .frag .add-box input[type=text]{width:100% !important;margin-right:0}
  .frag .add-btn{width:100%}
  .stk-live thead{display:block;position:static;width:auto;height:auto;margin:0;overflow:visible;clip-path:none}
  .stk-live thead tr{display:block;border:0;background:none;padding:0 2px 6px;margin:0}
  .stk-live thead th{position:absolute;width:1px;height:1px;margin:-1px;padding:0;border:0;overflow:hidden;clip-path:inset(50%)}
  .stk-live thead th:first-child{position:static;width:auto;height:auto;margin:0;overflow:visible;clip-path:none;display:flex;align-items:center;gap:10px;padding:4px 0}
  .stk-live .sa-text{display:inline}
  .stk textarea{width:100%;margin:0}
  .stk .cv{text-align:right}
}
__CHANNEL_CSS__
</style>
</head>
<body>
<div class="app" id="app">
  <aside class="side">
    <div class="brand"><i>__BOT_INITIAL__</i><div>__BOT_NAME__<small>Dashboard v__VERSION__</small></div></div>
    <nav id="nav" aria-label="Main"></nav>
    <div class="sudo" id="sudo"><div class="st" id="sudoSt" role="status">🔒 Read-only</div><button id="sudoBtn" type="button">🔒 Sudo mode</button></div>
  </aside>
  <main id="view"></main>
</div>
<div id="modal" hidden><div class="box" role="dialog" aria-modal="true" aria-labelledby="mTitle" aria-describedby="mDesc">
  <h3 id="mTitle">🔒 Sudo mode</h3>
  <p id="mDesc" style="color:var(--muted);font-size:13px;margin:0 0 10px">Enter the password to edit. This device stays logged in for 30 days, or until you tap Log out.</p>
  <input type="password" id="pw" placeholder="Password" style="width:100%" autocomplete="current-password">
  <p id="pwErr" role="alert" style="color:var(--bad);min-height:18px;margin:6px 0;font-size:13px"></p>
  <div class="row"><button class="primary" id="pwOk" type="button" style="flex:1">Unlock</button><button id="pwNo" type="button" style="flex:1">Cancel</button></div>
</div></div>
<div id="toast" hidden></div>
<script type="application/json" id="boot">__BOOT__</script>
<script>
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var view = $('view'), boot = {};
  try { boot = JSON.parse($('boot').textContent); } catch (e) {}
  var admin = !!boot.admin;           // cosmetic only: the server enforces sudo on every write
  var cleanups = [], navTok = 0;
  var FRAG = { channels: 1, live: 1, moderation: 1 };

  function esc(s) { return String(s).replace(/[&<>"']/g, function (c) { return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]; }); }
  function pad(n) { return (n < 10 ? '0' : '') + n; }
  function hhmmss(d) { return pad(d.getHours()) + ':' + pad(d.getMinutes()) + ':' + pad(d.getSeconds()); }
  var toastT;
  function toast(m, ms) { var t = $('toast'); t.textContent = m; t.hidden = false; clearTimeout(toastT); toastT = setTimeout(function () { t.hidden = true; }, ms || 2600); }
  function getJson(url) { return fetch(url, { cache: 'no-store' }).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
  function href(k) { return (boot.notFound ? '/' : '') + '#/' + k; }
  function head(t, s) { return '<h1>' + t + '</h1><p class="sub">' + s + '</p>'; }
  function fmtBig(v) {          /* thousands separators on the decimal string itself: no Number(), parseInt() or unary + */
    var m = /^(-?)(\d+)$/.exec(String(v));
    if (!m) return String(v);
    var d = m[2].replace(/^0+(?=\d)/, '');
    return (d === '0' ? '' : m[1]) + d.replace(/\B(?=(\d{3})+(?!\d))/g, ',');
  }
  var loadedAt = Date.now();      /* uptime = server uptime when the page was built + time elapsed here, so the device's own clock offset or timezone does not matter */
  function tickUptime() {
    var a = $('upA'), b = $('upB'); if (!a || !b) return;
    if (boot.startedAt == null || boot.serverNow == null) { a.textContent = '–'; b.textContent = ''; return; }
    var s = Math.floor(Math.max(0, boot.serverNow - boot.startedAt + (Date.now() - loadedAt) / 1000));
    a.textContent = Math.floor(s / 86400) + 'd ' + Math.floor(s % 86400 / 3600) + 'h';
    b.textContent = Math.floor(s % 3600 / 60) + 'm ' + (s % 60) + 's';
  }
  /* text with invisible line-break opportunities after each delimiter (a capturing group); textContent stays identical */
  function softWrap(td, text, delim, longRun) {
    String(text).split(delim).forEach(function (p, i) {
      if (!p) return;
      if (i % 2 === 0 && longRun && Array.from(p).length > longRun) {      /* very long unbroken token: last-resort break opportunity every 6 characters */
        var cps = Array.from(p);
        for (var k = 0; k < cps.length; k += 6) { if (k) td.appendChild(document.createElement('wbr')); td.appendChild(document.createTextNode(cps.slice(k, k + 6).join(''))); }
      } else td.appendChild(document.createTextNode(p));
      if (i % 2 === 1) td.appendChild(document.createElement('wbr'));
    });
  }

  /* ---------- router ---------- */
  var ROUTES = {
    home: ['🏠', 'Home', renderHome], commands: ['📜', 'Commands', renderCommands], leaderboard: ['🏆', 'Leaderboard', renderBoard],
    logs: ['🧾', 'Logs', renderLogs], channels: ['📺', 'Channels', function () { loadFragment('channels'); }], live: ['📡', 'Live', function () { loadFragment('live'); }],
    moderation: ['🛡️', 'Moderation', function () { loadFragment('moderation'); }], themes: ['🎨', 'Themes', renderThemes]
  };
  $('nav').innerHTML = Object.keys(ROUTES).map(function (k) {
    return '<a href="' + href(k) + '" data-r="' + k + '"><span>' + ROUTES[k][0] + '</span>' + ROUTES[k][1] + '</a>';
  }).join('');

  function current() { return location.hash.replace(/^#\/?/, '').split('?')[0].replace(/\/+$/, '').toLowerCase() || 'home'; }

  function render() {
    cleanups.forEach(function (fn) { try { fn(); } catch (e) {} }); cleanups = []; navTok++; endSoft();
    var k = boot.notFound ? '' : current();
    document.querySelectorAll('#nav a').forEach(function (a) {
      var on = a.dataset.r === k; a.classList.toggle('on', on);
      if (on) a.setAttribute('aria-current', 'page'); else a.removeAttribute('aria-current');
    });
    var act = document.querySelector('#nav a.on'), nv = $('nav');
    if (act && nv.scrollWidth > nv.clientWidth) {
      var off = act.getBoundingClientRect().left - nv.getBoundingClientRect().left + nv.scrollLeft;
      nv.scrollLeft = Math.max(0, off - (nv.clientWidth - act.offsetWidth) / 2);
    }
    if (ROUTES[k]) { document.title = ROUTES[k][1] + ' - ' + (boot.botName || 'Bot'); ROUTES[k][2](); }
    else { document.title = '404 - ' + (boot.botName || 'Bot'); render404(); }
    applyLock();
    window.scrollTo(0, 0);
  }
  if (!boot.notFound && (!location.hash || location.hash === '#')) {        /* "/" -> /#/home and legacy "/logs" -> /#/logs, no reload */
    var start = '/#/' + (boot.legacy || 'home');
    try { history.replaceState(null, '', start); } catch (e) { location.hash = '#/' + (boot.legacy || 'home'); }
  }
  window.addEventListener('hashchange', render);

  /* ---------- sudo (real: talks to the existing /api/auth endpoints) ---------- */
  function applyLock() {
    var sudoRequired = !!boot.sudoRequired;
    $('sudo').classList.toggle('on', admin);
    if (!sudoRequired) {
      $('sudoSt').textContent = '🔓 Open access (no ADMIN_PASSWORD)';
      $('sudoSt').title = 'SECURITY WARNING: no ADMIN_PASSWORD is set, so anyone who can reach this dashboard may use privileged controls.';
      $('sudoBtn').textContent = '🔓 Sudo off';
      $('sudoBtn').disabled = true;
      $('sudoBtn').title = 'No ADMIN_PASSWORD is set, so anyone who can reach the dashboard can use privileged controls.';
    } else {
      $('sudoSt').textContent = admin ? '🔓 Sudo mode active' : '🔒 Read-only';
      $('sudoSt').title = '';
      $('sudoBtn').textContent = admin ? '🔓 Log out' : '🔒 Sudo mode';
      $('sudoBtn').disabled = false;
      $('sudoBtn').title = '';
    }
    $('sudoBtn').classList.toggle('on', admin);
    var lb = $('lockbar');
    if (lb) lb.textContent = !sudoRequired
      ? '⚠️ Open access: no ADMIN_PASSWORD is set. Anyone who can reach this dashboard can use privileged controls. Set ADMIN_PASSWORD to require a password.'
      : (admin ? '🔓 Sudo mode active: editing is enabled.' : '🔒 Read-only: unlock sudo mode to edit. The server also enforces this.');
    if (!admin && FRAG[current()] && !boot.notFound) {    /* same rule as before: lock every control except the sudo UI and the harmless Copy button */
      view.querySelectorAll('button, input, textarea, select').forEach(function (el) { if (!el.classList.contains('copy-btn')) el.disabled = true; });
    }
  }
  function setInert(on) { [$('app')].forEach(function (el) { if (on) el.setAttribute('inert', ''); else el.removeAttribute('inert'); }); }
  function openModal() { $('pwErr').textContent = ''; $('pw').value = ''; $('modal').hidden = false; setInert(true); setTimeout(function () { $('pw').focus(); }, 50); }
  function closeModal() { $('modal').hidden = true; setInert(false); $('sudoBtn').focus(); }
  function doLogin() {
    var pw = $('pw'), err = $('pwErr'), ok = $('pwOk');
    if (!pw.value) { err.textContent = 'Enter the password to continue.'; return; }
    ok.disabled = true;
    fetch('/api/auth/login', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ password: pw.value }) })
      .then(function (r) { return r.json().then(function (d) { return { s: r.status, d: d }; }); })
      .then(function (x) {
        if (x.s === 200) { location.reload(); return; }
        err.textContent = (x.d && x.d.message) || 'Login failed.'; ok.disabled = false; pw.select();
      })
      .catch(function () { err.textContent = 'Network error. Try again.'; ok.disabled = false; });
  }
  function doLogout() {
    fetch('/api/auth/logout', { method: 'POST' }).catch(function () {}).then(function () {
      try { sessionStorage.setItem('sudoMsg', "Logged out. If you tap Sudo mode again, you'll need to enter the password again."); } catch (e) {}
      location.reload();
    });
  }
  $('sudoBtn').addEventListener('click', function () { if (!boot.sudoRequired) return; if (admin) doLogout(); else openModal(); });
  $('pwOk').addEventListener('click', doLogin);
  $('pwNo').addEventListener('click', closeModal);
  $('modal').addEventListener('click', function (e) { if (e.target === $('modal')) closeModal(); });
  $('pw').addEventListener('keydown', function (e) { if (e.key === 'Enter') doLogin(); });
  $('modal').addEventListener('keydown', function (e) {
    if (e.key === 'Escape') { e.preventDefault(); closeModal(); return; }
    if (e.key !== 'Tab') return;
    var f = [$('pw'), $('pwOk'), $('pwNo')], i = f.indexOf(document.activeElement);
    if (e.shiftKey && i <= 0) { e.preventDefault(); f[f.length - 1].focus(); }
    else if (!e.shiftKey && (i === -1 || i === f.length - 1)) { e.preventDefault(); f[0].focus(); }
  });
  $('toast').addEventListener('click', function () { $('toast').hidden = true; });
  try { var pending = sessionStorage.getItem('sudoMsg'); if (pending) { sessionStorage.removeItem('sudoMsg'); toast(pending, 9000); } } catch (e) {}

  /* ---------- pages ---------- */
  function logHtml(t) { var m = /^(\[[^\]]*\]) ([\s\S]*)$/.exec(t); return m ? '<span class="ts">' + esc(m[1]) + '</span> ' + esc(m[2]) : esc(t); }
  function logNode(t) {
    var d = document.createElement('div'), m = /^(\[[^\]]*\]) ([\s\S]*)$/.exec(t);
    if (m) { var sp = document.createElement('span'); sp.className = 'ts'; sp.textContent = m[1]; d.appendChild(sp); d.appendChild(document.createTextNode(' ' + m[2])); }
    else d.textContent = t;
    return d;
  }

  function updBanner() {
    var u = boot.update; if (!u || !u.version) return '';
    var href = (typeof u.url === 'string' && u.url.indexOf('https://github.com/') === 0) ? u.url : '';
    return '<div class="upd"><b>🆕 Update available: v' + esc(u.version) + '</b> (you are running v' + esc(boot.version) + ')' +
      (u.notes ? '<div class="sub" style="margin:4px 0 0">' + esc(u.notes) + '</div>' : '') +
      (href ? '<a href="' + esc(href) + '" target="_blank" rel="noopener">View on GitHub</a>' : '') + '</div>';
  }

  function loadQuota() {
    getJson('/api/quota').then(function (q) {
      var b = $('quotaBody'); if (!b) return;
      var left = Math.max(0, q.reset_at - Date.now() / 1000), mins = Math.ceil(left / 60), h = Math.floor(mins / 60), m = mins % 60;
      b.innerHTML = q.rows.map(function (r) {
        return '<div class="qrow"><div class="qtitle">' + esc(r.label) + '</div><div class="qbar"><div class="qfill q-' + r.level + '" style="width:' + Math.min(100, r.percent) + '%"></div></div>' +
          '<div class="qmeta"><span>' + Number(r.used).toLocaleString('en-US') + '</span><span>' + r.percent.toFixed(1) + '%</span><span>' + Number(r.limit).toLocaleString('en-US') + '</span></div></div>';
      }).join('') + '<div class="sub" style="margin:0">Resets at 00:00 PT (' + esc(q.reset_utc) + ') · ' + (mins > 0 ? 'in ' + h + 'h ' + m + 'm' : 'Resetting…') + '</div>';
    }).catch(function () { var b = $('quotaBody'); if (b) b.textContent = 'Could not load quota usage.'; });
  }

  function renderHome() {
    var n = boot.listening || 0;
    view.innerHTML = updBanner() + '<div class="hero"><h1>Welcome back</h1><p class="sub" style="margin:0"><span class="dot"></span>Bot online · listening to ' + n + ' stream' + (n === 1 ? '' : 's') + '</p></div>' +
      '<div class="statsbox"><div class="grid stats"><div class="stat"><b>' + n + '</b><span>Streams listening</span></div><div class="stat"><b>' + (boot.commands || []).length + '</b><span>Chat commands</span></div><div class="stat"><b>' + (boot.users == null ? '–' : Number(boot.users).toLocaleString('en-US')) + '</b><span>Users with NeilCoins</span></div><div class="stat"><b class="up" id="uptime" role="timer"><span class="nw" id="upA"></span> <span class="nw" id="upB"></span></b><span>Uptime</span></div></div></div>' +
      '<div class="card"><h3>Jump to</h3><div class="row">' + Object.keys(ROUTES).filter(function (k) { return k !== 'home'; }).map(function (k) { return '<a class="btn" href="' + href(k) + '">' + ROUTES[k][0] + ' ' + ROUTES[k][1] + '</a>'; }).join('') + '</div></div>' +
      '<div class="card"><h3>📊 API Quota Usage</h3><div id="quotaBody">Loading…</div></div>' +
      '<div class="card"><h3>Latest activity</h3><div class="mono" id="act" style="font-size:13px">Loading…</div></div>';
    tickUptime();
    var upT = setInterval(tickUptime, 1000);
    cleanups.push(function () { clearInterval(upT); });
    loadQuota();
    var qT = setInterval(loadQuota, 10000);
    cleanups.push(function () { clearInterval(qT); });
    getJson('/api/logs?since=0').then(function (d) {
      var a = $('act'); if (!a) return;
      a.innerHTML = d.entries.slice(-4).map(function (e) { return '<div class="act">' + logHtml(e.text) + '</div>'; }).join('') || 'No chat activity logged yet.';
    }).catch(function () { var a = $('act'); if (a) a.textContent = 'Could not load activity.'; });
  }

  function renderCommands() {
    view.innerHTML = head('📜 Available Bot Commands', 'New users start with <b>' + esc(boot.startCoins) + ' NeilCoins</b> automatically.') +
      '<div class="card tablewrap"><table><thead><tr><th>Command</th><th>Description</th></tr></thead><tbody>' +
      (boot.commands || []).map(function (c) { return '<tr><td><code>' + esc(c[0]) + '</code></td><td>' + esc(c[1]) + '</td></tr>'; }).join('') + '</tbody></table></div>';
  }

  function renderBoard() {
    view.innerHTML = head('🏆 NeilCoins Leaderboard', '<span id="cnt"></span> user(s) shown. New viewers start with ' + esc(boot.startCoins) + ' NeilCoins. Updates every 30 seconds <span id="chk"></span>') +
      '<div class="card tablewrap lbcard"><table class="lb"><thead><tr><th>Rank</th><th>User</th><th>NeilCoins</th><th>Resets used</th></tr></thead><tbody id="lbody"><tr><td colspan="4">Loading…</td></tr></tbody></table></div>';
    function load() {
      getJson('/api/leaderboard').then(function (d) {
        var tb = $('lbody'); if (!tb) return;
        tb.textContent = '';
        d.rows.forEach(function (r) {
          var tr = document.createElement('tr');
          [[r.rank], [r.name, /([_\-. ]+)/, 'usr', 10], [fmtBig(r.balance), /(,)/, 'bal'], [r.resets]].forEach(function (c) {
            var td = document.createElement('td');
            if (c[2]) td.className = c[2];
            if (c[1]) softWrap(td, c[0], c[1], c[3]); else td.textContent = c[0];
            tr.appendChild(td);
          });
          tb.appendChild(tr);
        });
        if (!d.rows.length) { tb.innerHTML = '<tr><td colspan="4">No NeilCoins data yet.</td></tr>'; }
        $('cnt').textContent = 'Top ' + d.rows.length;
        $('chk').textContent = '(last checked ' + hhmmss(new Date()) + ')';
      }).catch(function () { var c = $('chk'); if (c) c.textContent = '(reconnecting…)'; });
    }
    load();
    var t = setInterval(load, 30000);
    cleanups.push(function () { clearInterval(t); });
  }

  function renderLogs() {
    view.innerHTML = head('🤖 YouTube Bot Live Logs (UTC)', 'Oldest at the top, newest at the bottom. <span id="lst"></span>') +
      '<div class="row" style="margin-bottom:10px"><button id="pz" type="button">⏸ Pause</button><button id="jump" type="button" hidden>↓ Jump to latest</button></div><div class="term mono" id="term"><div class="logmore" id="moreRow" hidden><button id="older" type="button">↑ Load older logs</button></div><div id="loglist"><span class="sub">Loading…</span></div></div>';
    var term = $('term'), list = $('loglist'), moreRow = $('moreRow'), lst = $('lst'), jump = $('jump'), pz = $('pz'), older = $('older');
    var LIVE_CAP = 1000, SCREEN_MAX = 5000, PAGE = 200;
    var lastId = 0, paused = false, seen = {}, timer = null, failures = 0, inFlight = false, resync = false, first = true;
    var count = 0, cap = LIVE_CAP, bottomDay = '', loadingOlder = false;
    var hasMore = false, oldestKnown = 0, exhaustedAt = 0, unseen = 0;
    function setStatus(m, err) { lst.textContent = m; lst.style.color = err ? 'var(--warn)' : ''; }
    function near() { return term.scrollHeight - term.scrollTop - term.clientHeight < 40; }
    function dayKey(ts) { return new Date(ts * 1000).toISOString().slice(0, 10); }
    function sepNode(ts) {   /* "----------- December 2, 2026 -----------" whenever the UTC date changes */
      var d = document.createElement('div'); d.className = 'logsep'; d.dataset.day = dayKey(ts);
      d.textContent = '----------- ' + new Date(ts * 1000).toLocaleDateString('en-US', { timeZone: 'UTC', year: 'numeric', month: 'long', day: 'numeric' }) + ' -----------';
      return d;
    }
    function entryNode(e) {
      var d = logNode(e.text); d.dataset.id = e.id;
      if (e.ts) { d.dataset.ts = e.ts; d.dataset.day = dayKey(e.ts); }
      return d;
    }
    function firstId() { var f = list.querySelector('[data-id]'); return f ? Number(f.dataset.id) : 0; }
    function refreshHasMore() {   /* older logs exist only if the oldest entry on screen is newer than the oldest one on the server */
      var f = firstId();
      hasMore = !!(oldestKnown && f && f > oldestKnown && f !== exhaustedAt);
    }
    function setMoreRow() {   /* the row lives at the top of the log box, so it is only seen after scrolling up to the top */
      moreRow.hidden = !hasMore;
      if (!hasMore) return;
      if (loadingOlder) { older.disabled = true; older.textContent = 'Loading…'; }
      else if (count >= SCREEN_MAX) { older.disabled = true; older.textContent = 'Screen limit reached (' + SCREEN_MAX + ')'; }
      else { older.disabled = false; older.textContent = '↑ Load older logs'; }
    }
    function trim() {   /* drop the oldest entries past the cap, then keep exactly one date line on top */
      var removed = false;
      while (count > cap && list.firstChild) {
        var n = list.firstChild;
        if (n.dataset && n.dataset.id) { delete seen[n.dataset.id]; count--; }
        list.removeChild(n); removed = true;
      }
      if (!removed) return;
      while (list.firstChild && list.firstChild.className === 'logsep') list.removeChild(list.firstChild);
      var f = list.firstChild;
      if (f && f.dataset && f.dataset.ts) list.insertBefore(sepNode(Number(f.dataset.ts)), f);
    }
    function add(entries) {
      var stick = first || near(), fresh = 0;
      if (first) { list.textContent = ''; first = false; }
      entries.forEach(function (e) {
        if (seen[e.id]) return;
        seen[e.id] = 1; fresh++; lastId = Math.max(lastId, e.id);
        var dk = e.ts ? dayKey(e.ts) : '';
        if (dk && dk !== bottomDay) list.appendChild(sepNode(e.ts));
        if (dk) bottomDay = dk;
        list.appendChild(entryNode(e)); count++;
      });
      trim();
      var note = list.querySelector('.empty');
      if (!list.querySelector('[data-id]')) {
        if (!note) { note = document.createElement('div'); note.className = 'empty'; note.textContent = 'No chat activity logged yet.'; list.appendChild(note); }
      } else if (note) note.parentNode.removeChild(note);
      if (stick) { term.scrollTop = term.scrollHeight; unseen = 0; jump.hidden = true; }
      else if (fresh) { unseen += fresh; jump.hidden = false; }   /* only when something new actually arrived while scrolled up */
      refreshHasMore(); setMoreRow();
    }
    function prepend(entries) {   /* entries: oldest first, all older than what is on screen */
      var frag = document.createDocumentFragment(), prevDay = '', added = 0;
      entries.forEach(function (e) {
        if (seen[e.id]) return;
        seen[e.id] = 1; added++;
        var dk = e.ts ? dayKey(e.ts) : '';
        if (dk && dk !== prevDay) frag.appendChild(sepNode(e.ts));
        if (dk) prevDay = dk;
        frag.appendChild(entryNode(e));
      });
      if (!added) return;
      var prevHeight = term.scrollHeight, prevTop = term.scrollTop;   /* measured BEFORE the date line is removed, so the correction is the true net height added */
      var firstEntry = list.querySelector('[data-id]');
      if (firstEntry && firstEntry.dataset.day && firstEntry.dataset.day === prevDay) {   /* same UTC day continues: drop the duplicate date line */
        var top = list.firstChild;
        if (top && top.className === 'logsep') list.removeChild(top);
      }
      list.insertBefore(frag, list.firstChild);
      term.scrollTop = prevTop + (term.scrollHeight - prevHeight);   /* keep the view where it was */
      count += added; cap = Math.min(SCREEN_MAX, Math.max(cap, count));
    }
    function resetView() {   /* server restarted or the log file was reset: rebuild without a page reload */
      list.textContent = ''; seen = {}; lastId = 0; first = true; resync = true; count = 0; cap = LIVE_CAP; bottomDay = '';
      hasMore = false; oldestKnown = 0; exhaustedAt = 0; unseen = 0; jump.hidden = true; setMoreRow();
    }
    function poll() {
      if (inFlight) return; inFlight = true;
      getJson('/api/logs?since=' + lastId).then(function (d) {
        failures = 0;
        if (d.latest < lastId) { resetView(); return; }
        oldestKnown = d.oldest || 0;
        add(d.entries); setStatus('Updated ' + hhmmss(new Date()), false);
      }).catch(function () { failures++; if (failures >= 2) setStatus('Reconnecting…', true); })
        .then(function () { inFlight = false; if (resync) { resync = false; poll(); } });
    }
    poll(); timer = setInterval(poll, 5000);
    pz.addEventListener('click', function () {
      paused = !paused; pz.textContent = paused ? '▶ Resume' : '⏸ Pause';
      if (paused) { clearInterval(timer); setStatus('Paused', false); } else { poll(); timer = setInterval(poll, 5000); }
    });
    older.addEventListener('click', function () {
      if (loadingOlder || !hasMore) return;
      var f = firstId(), room = SCREEN_MAX - count;
      if (!f || room <= 0) { setMoreRow(); return; }
      loadingOlder = true; setMoreRow();
      getJson('/api/logs?before=' + f + '&limit=' + Math.min(PAGE, room)).then(function (d) {
        var es = d.entries || [];
        loadingOlder = false;
        if (!d.has_more || !es.length) exhaustedAt = es.length ? Number(es[0].id) : f;
        hasMore = !!d.has_more && es.length > 0;
        setMoreRow();
        prepend(es);
        refreshHasMore(); setMoreRow();
      }).catch(function () { loadingOlder = false; setStatus('Could not load older logs', true); setMoreRow(); });
    });
    jump.addEventListener('click', function () { term.scrollTop = term.scrollHeight; jump.hidden = true; unseen = 0; });
    term.addEventListener('scroll', function () { if (near()) { jump.hidden = true; unseen = 0; } });
    cleanups.push(function () { clearInterval(timer); });
  }

  /* Live and Moderation: the server sends the page body plus its scripts as a fragment. The scripts run in
     a fresh scope each visit (indirect eval), and every listener or node they add outside the fragment is removed on leave. */
  function runScripts(codes) {
    var before = Array.prototype.slice.call(document.body.children), tracked = [];
    var dHad = Object.prototype.hasOwnProperty.call(document, 'addEventListener'), wHad = Object.prototype.hasOwnProperty.call(window, 'addEventListener');
    var dOrig = document.addEventListener, wOrig = window.addEventListener;
    document.addEventListener = function (t, f, o) { tracked.push([document, t, f, o]); return dOrig.call(document, t, f, o); };
    window.addEventListener = function (t, f, o) { tracked.push([window, t, f, o]); return wOrig.call(window, t, f, o); };
    try { codes.forEach(function (c) { try { (0, eval)(c); } catch (e) { console.error(e); } }); }
    finally {
      if (dHad) document.addEventListener = dOrig; else delete document.addEventListener;
      if (wHad) window.addEventListener = wOrig; else delete window.addEventListener;
    }
    var added = Array.prototype.slice.call(document.body.children).filter(function (n) { return before.indexOf(n) === -1; });
    cleanups.push(function () {
      tracked.forEach(function (t) { t[0].removeEventListener(t[1], t[2], t[3]); });
      added.forEach(function (n) { if (n.parentNode) n.parentNode.removeChild(n); });
    });
  }
  /* Soft refresh (v0.3.0.2): keeps the old content on screen (dimmed, not clickable) with a Loading badge,
     swaps in the fresh fragment, and restores the scroll position. Nothing reloads the page. */
  function endSoft() {
    view.classList.remove('refreshing'); view.removeAttribute('inert'); view.removeAttribute('aria-busy');
    var b = $('rfBadge'); if (b && b.parentNode) b.parentNode.removeChild(b);
  }
  function loadFragment(name, soft) {
    var tok = navTok, keepY = window.scrollY;
    if (soft) {
      view.classList.add('refreshing'); view.setAttribute('inert', ''); view.setAttribute('aria-busy', 'true');
      var badge = document.createElement('div'); badge.id = 'rfBadge'; badge.className = 'rf-badge'; badge.setAttribute('role', 'status'); badge.textContent = 'Loading…';
      document.body.appendChild(badge);
    } else {
      view.innerHTML = '<p class="sub">Loading…</p>';
    }
    fetch('/_view/' + name, { cache: 'no-store' }).then(function (r) { if (!r.ok) throw new Error(r.status); return r.text(); }).then(function (html) {
      if (tok !== navTok) return;
      var tpl = document.createElement('template'); tpl.innerHTML = html;
      var codes = Array.prototype.slice.call(tpl.content.querySelectorAll('script')).map(function (s) { var c = s.textContent; s.parentNode.removeChild(s); return c; });
      view.innerHTML = ''; view.appendChild(tpl.content);
      endSoft();
      runScripts(codes); applyLock();
      if (soft) window.scrollTo(0, keepY);
    }).catch(function () {
      if (tok !== navTok) return;
      if (soft) { endSoft(); toast('Could not refresh. Check your connection and reload the page.', 4000); return; }
      view.innerHTML = '<div class="card"><h3>Could not load this page</h3><p class="sub">Check your connection and try again.</p><button type="button" id="retry">Retry</button></div>';
      $('retry').addEventListener('click', render);
    });
  }
  /* Called by the Channels / Live / Moderation fragments after an add, edit or remove. Only refreshes if that tab is still open. */
  window.__refreshView = function (name) {
    if (boot.notFound || !FRAG[name] || current() !== name) return;
    loadFragment(name, true);
  };

  function renderThemes() {
    var T = window.__tmbTheme, st = T.state;
    var names = { light: 'Light', dark: 'Dark', black: 'Black' };
    function card(id, name, bg, ink, ac) {
      var sel = st.mode === id;
      return '<button type="button" class="tcard' + (sel ? ' sel' : '') + '" data-th="' + id + '"><div class="swatch" style="background:' + bg + '"><i style="background:' + ink + ';width:60%"></i><i style="background:' + ink + ';opacity:.5;width:80%"></i><i style="background:' + ac + ';width:30%"></i></div><b>' + name + '</b> ' + (sel ? '✓ Active' : '') + (id === 'system' ? ' <span style="color:var(--muted);font-size:12px">(default)</span>' : '') + '</button>';
    }
    var sysBg = 'linear-gradient(90deg,#f4f1ea 50%,' + (st.sysBlack ? '#000000' : '#11141b') + ' 50%)';
    var note = st.mode === 'system'
      ? 'Following your phone: ' + names[T.resolve()] + '.'
      : 'Fixed theme: ' + names[T.resolve()] + ' (not following your phone).';
    view.innerHTML = head('🎨 Themes', 'Your choice is saved in this browser and applies to every page.') +
      '<div class="themes">' + card('system', '🖥️ System', sysBg, '#888888', '#d9742a') + card('light', '☀️ Light', '#f4f1ea', '#1f2430', '#b4440b') + card('dark', '🌙 Dark', '#11141b', '#ebe8e1', '#f0913a') + card('black', '⚫ Black', '#000000', '#ebe8e1', '#f0913a') + '</div>' +
      '<p class="tnote" id="tnote">' + note + '</p>' +
      '<label class="tcheck"><input type="checkbox" id="sysBlack"' + (st.sysBlack ? ' checked' : '') + '><span>When System is dark, use Black instead of Dark<small>Only applies while System is selected. Black turns AMOLED pixels off.</small></span></label>';
    view.querySelectorAll('[data-th]').forEach(function (b) {
      b.addEventListener('click', function () {
        if (!T.setMode(b.dataset.th)) toast('Theme applied for this session only (browser storage unavailable).');
        renderThemes();
      });
    });
    $('sysBlack').addEventListener('change', function (e) {
      if (!T.setSysBlack(e.target.checked)) toast('Theme applied for this session only (browser storage unavailable).');
      renderThemes();
    });
    /* While this tab is open, refresh the note if the phone flips between light and dark. */
    var onChange = function () { var n = $('tnote'); if (n && st.mode === 'system') n.textContent = 'Following your phone: ' + names[T.resolve()] + '.'; };
    document.addEventListener('tmb-theme-change', onChange);
    cleanups.push(function () { document.removeEventListener('tmb-theme-change', onChange); });
  }

  function render404() {
    view.innerHTML = '<div class="nf"><div class="big">404</div><h1>404 - Page Not Found</h1><p class="sub">The page you are looking for does not exist or has moved.</p><a class="btn primary" href="' + href('home') + '">Back to the Homepage</a></div>';
  }

  render();
})();
</script>
</body>
</html>
""").replace("__CHANNEL_CSS__", _theme_css(CHANNEL_UI_CSS)).replace("__VERSION__", BOT_VERSION).replace("__BOT_NAME__", html_lib.escape(BOT_NAME)).replace("__BOT_INITIAL__", html_lib.escape(BOT_NAME[:1].upper() or "B"))


# ---------------------------------------------------------------------------
# v0.3.1.1: tab icon (favicon). Same orange rounded square + dark "T" as the dashboard header logo.
# The T is drawn as shapes (not text) so it looks identical on every device. PNGs are embedded as base64.
# ---------------------------------------------------------------------------
FAVICON_SVG = (
    '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64">'
    '<rect width="64" height="64" rx="19" fill="#f0913a"/>'
    '<rect x="16" y="17" width="32" height="9" fill="#1a1206"/>'
    '<rect x="27" y="17" width="10" height="31" fill="#1a1206"/>'
    '</svg>'
).encode("utf-8")
FAVICON_PNG_32 = base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAACAAAAAgCAYAAABzenr0AAADLklEQVR42u1XTWhcVRT+vvPum8nMvJlkYlpLEYVG3LQKbgSzkeBCXQS7aRdddVUQCq5cWtu1CA0UirhxbVeSlaCIP9h96dZCsVBBmkwz/+/ee46LyaTJOGaSiTKbHrib93PPd77znXPuJXbMDCRhANBYX1kuOrkcTNegPKOwzAzEEYyECdiC2ANH2egH/Xrh499+H/XFvQ/ss3dc50S4LsRHBSeLeTD4qFDDVCYE0kRQcEQedFMNt8t/ueu88VMY+qQZCAJ/fv5GuTpX/baSuXebrYAYNQIU8miRj5oZDDBNEkmqmUO7FX5o9pofnvrkXgcG0L65kGDrgWx3C9/VsnR1qxk8CXdcx+OAmCHUqy7dbvkfa6X8PdTPqPDindjoFq/V5gurjZbPRZD+1853NEERpI2Wz2vzhdVGt3iNF+9Ebt56+5Uk8n4iKPsI/h/OR5lIE1hUdGJi5xwjrlTnkqzRDVFIGf0hqsGO4TCR/RGRYB5NF0oue9oLVxzBtX4wI8kxtGGxkh4r4mYvIo7UMEn2gxnBNQdg2Ucl8ewbMyARoJsrvvr1Ebp5hAgxDRWX3jqJE1kKHw3DEAmIjwoAy45EeVydC4meV3zx/SM8aXukCWFTAHj/bB2nawXkcT8LagCJsjtoUxJ4oZKCwNQAkmHLGy9IuEkbBDUEHdA3DYBJvwhmbGysr4wFSQDRDH9s5Yg7DEQ1LJQcvvz5MW7/8hj18oDAp52A828u4dMPXsZ2L0D2FNRL9SIK7t/T5w6iTki8drI0UK8BXg1ZlmIpS3dLywCoGeZLDq+eLqPdDnDyDEA/6oGpm6iBrtd9eijnOiipMVqJuaLrFckeADKhr04EsHcD4WCR41M2fC9HaOYzF+FzAM8BCDk75yQgZugIZxE5YIYOG+sr94pOzvWCGiekxHam22bb40nb7zacqIZayeHFanqoI7wBOueE/aD3ncE2io6vd70pJ+RjOB+WshSn5gu7LXY4J3w83Lg0Mys6Si/YxlSHUrN/jllifIecdCiVxat3H6rhZiVLBTB/aPGMrMOL2XwlS0UNNxev3n0484vJ7K9mM7+czvp6/jc2/egqvaJ1cAAAAABJRU5ErkJggg==")
APPLE_TOUCH_ICON_PNG_180 = base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAALQAAAC0CAYAAAA9zQYyAAATRklEQVR42u2dW2xd1ZnH/9+31t7n4uNLAhMlVYdOhxIgZpiReglOQg5RS8tLmUrluJ1pp0+j8hCRAGl4mLY6sdp5aaA0jVKJ0Tx1ytD6tGqLNBKF0tQksZMC0gyDuSOmvAQlEHw7F++91vrm4djBMUlIHPvYJ3w/xQLJUpyzz+/89399e+9lwgpCAMJgiTF6gmhgyJ3xPQG9e6DvqijgahD1ArhOBFcBWBeCrANRDOBKKAvhbYgkzHQcwHEivAngJYiMpozXV20feZMIcsb7US5a9K4R9FcC4czvLSe0IkQug4Eiz5VYAJp+qHitpP7mIGFjAD4lgo8zU1fWMoiAIIAPAh8EIoALomouAMsEIsAwwTCBCRABGi4gBJkgwhsMPMPExygyhzJ3Dr08V2IpFy0wFGgA4UMttAyWDEY3CA0MhNkDU1/jN4vI7T7IrSD0duYsQ4DUBUw7aUor4gGACBAQQUAgzPxRFnBmFAgAghBEZFZVImOZkLGEyDJAwGTdBQhGDdMTRPRo7oQ5MhtEUi4zel8g6q/4D5XQMlgyc09VjQNbrxf4rwTIHZa5N7aMJA2opwECmUlt4hmHVdpWy978T2gKQzYXMeKIkbgAF8Iog35JML/Ibn/qxbnVcTnEpuUUub5/863C2B5EbuvI2sx0ElBLghCJB4hn5FWBV5jjMiO4CJl8zJSJGdWGm2aixyjgQO6uI08sl9gtkUXKYPSWTp+Kqvs3fRlMuyxTX2QIk3WPAHEzErM601YJHgAJDLKdOYPUC1yQEQR5oOOu4V+9Vy0r0oqOveRCHywX7baZjjX54y2fYyN7cpY3ewGmpl2AQIiadUL1aPPkFgkgUCFj2RBQd+FI8LSnc8fh3893oe2EljIYeyBEkPEfbbwmjqLvM6OfiTDVcF4A4qbIymVGEAkESCFrTRBBCBhM0vQ73Xcfe1UEhD2gpUrrJRHqYLloaQCBCJjav/lbUWSfycbcX0t8mGy4QERGZb58YSImIjPZcKGW+JCNuT+K7DNT+zd/iwigAYSD5aJd8QktAP2xXDTbBobc+P1b1tus/Fs+a4qTNQ8Xgmcio2/3hzKxvWU2nXmDWsMPuQZ9s/tbh185WC7aWwaG/GJemFk0oedWjMl9m75mLR2ILXdP1J0DyBBpR/6Qj0YEEN+VszZxYdw52d65c/jhxa4giyKZDJYM9Vf8wXLRfvov0h/lY7O9Oh2Qek1l5f1pHRk2HRlGLfEHnj4Z3b1tYMjNOrTsQs/+Q47v7VvTleOf53Nm29hk2pwjayor507r0NMZmVrdH5yoh6+u2z1yYjGkvqSFmZSLlvor/uT9fdd153konzHbxiZdSqQVQzlPihKIiMzYpEvzGbOtO89DJ+/vu476K14ucbG4YOlmP01v/WDjjV0d9nex4bUTDeeYyOpbplxEBXFdWWsTH96aqLovrL3v2HOXktQLSujTybx34y3dhegQEa2daDivMisXLSCRnWg4T0RruwvRoZN7N95yKUl90Qk9++l5Z2/fDdk8jzCo0Ei9J138KZfUq8VnI2MCZKpRC31X7B55fiFJfVEJLaXmDzhx/5b1+Tw/zqBCXWVWFqVXk6mn3jOokM/z4yfu37Ke+iteSqWLcuuCE1rKYAxAjv/rliu7u+VQbPnayWbNUJmVxezUvjNrTeLCy+PjdPO6bx9+G+ULn1NfkNAiIFSaj0ZNrE6f7Mrbre9WU2eIrD4joixqUgPwIm5VR2Qnau6prlPRZ9G7RlCqhPmPgS28cuwpGuqv+LGedF9XIdo6VnUpq8zKUnTpmYXiWNWlXYVo61hPuo/6Kx57iuZCPxAXtgh8sO8fVndE/zleTx2g0wylJXq77lxkT1XTf7zinpFHLmSRSB/Um2kAYWzfpqsji/8WoXzihFgvmigt6dOQ2JIQSS11+LuencOvzzq5kMpB6C2RCEgEP81aU0hcEJVZaRVMoMQFyVpTEMFPRZpOni+I+TxVg6m/4k/t67u3pzPaNF53TicaSuulJjNed66nM9p0al/fvdRf8TJY4ouqHLO3go7tv/mvYhOekyC51ENvNlKWp0kLJDIIxFRPPN/Yc9eh/zvXLadnN723RESQ4N0D+dgUEi9QmZXlggiUeEE+NoXg3QNEkJnq8cEJPbuSPLXvpmIhY/9Ym/Ye0KqhrIis9vmMMVPT7pbVO48OnW3q8f6EHt0gIiAE3ksgiA6blZVTPZpbZAXeKwLC6AY5b0LPGj+xb9PfF3LmN+M1p/dpKCtMavHdeWum6v5LXTuHfzs/pXl+OgNAGuS7PkCzWVmR+ABJg3x3rrPvS+jZbbrGfti3rSNnnqwmPhB0qwFlBaY0JHTEhqt1/9mee0cOzt1u7D1hKwABAkP3WMMAln9rVEU5B8EaBgzdQ4CgMi+hT1/ifuCmT5iYR0NAJOeYgijKSghpAsCM1Ceht2fX0ddmHZ5J6CIDgFj6eiFn4wDxKrOygqEA8YWcjcXS1+c6TDIr7kOftO/W4+fzsVlfT0PQXUCVld2jEXIRcy3xr6zKJTfgzmdds0MPlpgAmZzO3NSRMevrqVeZlZUf0QDXUx86Mmb95HTmJgIEgyVmjJ6YqRbypThi0cWg0k6Lw6az8iUAwOgJYgwMeZEyO4/bkjQQdFSntE9Oc5IGch63iZQZzY0fgfEHN13LFi/4cHohqAtCpU2qNGAYEhw2dN8z/HJz4GywtZC1LDrdUNosogXiC1nLwWBrc1HYnIHcpMdGaWuzZxxmERBIPp26AO3PSjv26NQFgOTTIiB65/6b/5Kte8EaKszckKSVQ2mrHm0Y5LxMBWc3MLO7JrJccF5lVtozop2HRJYLzO4aK5DerGWkzoV2eTIliOiDBy3AcLvkm4SsNSZJfK8lpuupjXKZAHRm7Mzv+VaWknriEdrkIBMBxHS9heBjIbTPPzr1gqHXxuF8gD63u7Tc+NEOdMQGXmTFH+kQAAg+ZoloXRABaGXntAhgmTA27fDP//EK3qmmiIw+87iUPLnzRmxYl0ctFaxoO4goiICI1lkQ1rgggLRH4BGAfMxopKxCt+CM2B4VGuSCAIQ1FkCm3e5GCvLelwqtAKfvqMswgCu9biSjtPeZhLwXALhSrwwqlxUqtKJCK4oKrSgqtKKo0IoKrSgqtKKo0IqiQiuKCq2o0IqiQiuKCq0oKrSiqNCKCq0oKrSiqNCKsrjYtvwU0ntfrX5GttUbr7A+6Xl5Cy0AaklANQmt3cZAmo/1Z6PWntRqSWi+xmUQux2fqG8boYkAL4KOjMG//9P6lu6cFATIWsKfT03jX377Rktf9w/vuBofW51Bw0nL03pdT4zEC9ppq7i2SmgRIGJC8RPdLd3bLggQR4xXjldb/pr7/roT69d1IElDy4Vu7m0nbbW/RVtWjslp19LTYRAg7xhT077lr3dq2qNWd6gtg9CmDQt8my4KqaWdkqT55vIynHuZCIZp5ufrou8Dj5ceAkWFVhQVWlFUaEVRoRUVWlFUaEVRoRVFhVYUFVpRoRVFhVYUFVpRVGhFUaEVFVpRVGhFUaEVRYVWFBVaUaEVRYVWFBVaUVRoRVGhFRVaUVRoRVGhFUWFVhQVWlGhFUWFVhQVWlFUaEVRoRUVWlFUaEVRoRVFhVZUaEVRoRVFhVYUFVpRVGhFhVYUFVpRVGhFUaEVRYVWVGhFUaEVRYVWlCUR+m1jCCIQPRxKOyICMYYA4G0GMK0xrVwmVWOaIThhmQDShFbaFIJYJkBwgkXkOBMBIiq00q6dQ5gIInKcQfgza+dQ2r1yMADCn1mCvKjZrFwGC0NIkBctgUYbLgAgzelzffoJmPYBH12VwX9tv6GlP/ujqzKY9gFM+j6cp0RzwwUQaNSGYF9NnZuyhgo+QADooTtHAsSWcP3afEt/7rQP0DPo+d8aa0CpC1Mh2FdJBDT+477/ycfmb6pJCKQXW85LaLFcmswfYDMQOmLmWuL/t3vHyN8yEQRCT0eWAUjQQ/TBgrXyS/lApUNkGRB6mgjCACCMo3pglLbWesZhBgD2eGqq4QKBTDPFFaU9PCaQmWq4wB5PAQALQF133/pq6uSlXMwkKrTSPv1ZcjFT6uSlrrtvfVUAYpSLhmggWIPH4ohFe7TSTv05jliswWNEAwHlomH0rplJZPpNkgaCTjmUNlqjN52l3wAAetcIyezc+aFP2nfr8fP52Kyvpzq+U1Z83Qi5iLmW+FdW5ZIbcOezDmhOhgTloqE7n02J8Egm1vGd0h51IxMziPAI3flsinLREGbGdsBQAABy8rOpuktYpx3KCreZQWaq7hJy8rO5DjMA0ACClEqmZ9fR11zA4505SwLxetyUlVk3xHfmLLmAx3t2HX1NSiVDA3hPaABACRCA4OVB5+d9T1FW2GLQ+QB4eVAAQmnON2b/h/orHuUyrbp35A+TDf9sIWNJRFNaWWHpLOILGUuTDf/sqntH/oBymai/4t8ndHPs8QIBQMT0PcN6152yMjEMipi+N9fZswpN/RUv5TJ37hh+dKzqny5krdGUVlZUOmetGav6pzt3DD8q5TLPTeez9+TeF4gIAg67BQLSnFZWCESAQAAOu4kg89P5rEJTf8XLYMms3nl0aLLuf92dj0zQlFaWmSDiu/ORmaz7X6/eeXRIBktmfjqfe5IxWhEREBu7q5b4qVg3olGWtWpAYkOoJX6Kjd0lAsJo5aw+nlVoGkBApcSrdhx6o5GGPR35yOhcWlk2oSG+Ix+ZRhr2rNpx6A1USjw7d36fu+erLDJYYpQqYWzfpsNdObNpvO48Exk9xEpLq0bOmom6H+7ZObwFlRJTfyXgHFey+bwfjNGKEEGI8I2G81OxZQpaPZSWyQyJLVPD+SkifIOo6STOc1vGea8G0gCCDJZMz87h1xuJfLMjNsyk1UNpDUziO2LDjUS+2bNz+HUZfO8S94KEPj31KBftFfeMPDJWdT/pLsRWBKkebmWJF4JpdyG2Y1X3kyvuGXlEykV7tqnGxXTouX85oVJijJ6gidXpk115u/XdauoMkdX+oSwmBMCLuFUdkZ2ouae6TkWfRe8aQakS6AI2FL2gG5BOd5eBIV+d4jtq0/7lzqy1XufTyiLjRXxn1tratH+5OsV3YGDIz67lLqimXPAnZwABpRJ/5NuHT1YbdLvz4XguMnrRRVnUiUYuMsb5cLzaoNs/8u3DJ1E694huwZXjjPoxc4Xmnb19N2TzPMKgQiP1nnScp1xSZxafjYwJkKlGLfRdsXvk+XNdDVyUhH7fInH3yPO1mvsiCBPZWJNaubRkzsbGgDBRq7kvXrF75PkLXQReckLPT+q3frDxxq4O+7vY8NqJhnNMZPUtUi5CZteVtTbx4a2JqvvC2vuOPbeQZF5wQs9P6rX3HXuuWg/bEh9eWtUR6UhPuYiagXRVR2QTH16q1sO2tfcde26hyXzJCT0/qY/v7VvTleOf53Nm29hk6gFiIn1IQDmryAJI6OmMTK3uD07Uw1fX7R45cSnJfMkJfUZSD5bMut0jJ/500n6+WncHuvPWWEOkvVo5W1+2hqg7b0217g786aT9/GLJvCgJffpTVwZjD4QIMrlv09espQOx5e6JunMAGU1rTWVAfFfO2sSFcedke+fO4YdFQNgDupjR3JIm9OlPxgACCDhYLtrOncMPJ3X6TCMNQz2FyBrWtP6wp7Jhop5CZBtpGErq9JnOncMPHywXLWjGncXycClewMFy0W4bGHIAaGr/5l3M+G4uNl1jtTSIAEz6+1w+JCIHIqAnH3E98RMh4HuFu448AEDmOLKoLFkNmFtBxn+08Zo4ir7PjH4mwlTDeWmuGlXsy1VkQApZa4IIQsBgkqbf6b772KuLXTFaJvRZ0hqTP97yOTayJ2d5sxdgatoFCISaYmvHbveaLBJAoELGsiGg7sKR4GlP547Dv5/vwlLREomkDEZv6fSGINX9m74Mpl2WqS8yhMm6R4A4gFh3PW0zi4EASGCQ7cwZpF7ggowgyAMddw3/CmiOdjFakaVK5ZYLffrFD5YM+iuBZp44qO/ffKswtgeR2zqyNjOdBNSSIETiZ+QmTe6VOLBozpFFyORjpkzMqDbcNBM9RgEHcncdeWJGdsJgiRdjHLcihT6X2I0DW68X+K8EyB2WuTe2jCQNqKcBApk5RTVrCangrU7gmUeemlssE8jmIkYcMRIX4EIYZdAvCeYX2e1PvbhcIi+r0GeIPbpBaGAgNKtJ0dbX+M0icrsPcisIvZ05yxAgdQHTTuCCADMjwObGI0QQEJqmq+wLlbb5K1eFIHL6F30SGcuEjCVElgECJusuQDBqmJ4gokdzJ8wRmunFUi4zel+g5RB5RQh9RsdGkWnOgkEAmn6oeK2k/uYgYWMAPiWCjzNTV9YyiJq/BNMHgQ8CETRlVy4aywQiwDDBMDV3wReg4QJCkAkivMHAM0x8jCJzKHPn0Ms050FVKRctMBRa0ZHbQui5EmOw+agXzVsNi4DePdB3VRRwNYh6AVwngqsArAtB1oEoBnCl6rkg3oZIwkzHARwnwpsAXoLIaMp4fdX2kTfnPzEi5aJF7xqZWx1XAv8PM1dM8Gu7iXEAAAAASUVORK5CYII=")
ICON_ROUTES = {
    "/favicon.svg": (FAVICON_SVG, "image/svg+xml"),
    "/favicon.ico": (FAVICON_PNG_32, "image/png"),
    "/favicon-32.png": (FAVICON_PNG_32, "image/png"),
    "/apple-touch-icon.png": (APPLE_TOUCH_ICON_PNG_180, "image/png"),
}


CHANNELS_FRAGMENT_HTML = r"""
<div class="frag frag-channels" id="chanRoot"><h1>📺 Channels</h1><p class="sub">Saved channels and automatic livestream monitoring.</p><div class="lockbar" id="lockbar"></div>
<style>
.frag-channels .chcard{background:var(--surface);border:1px solid var(--line);border-radius:14px;padding:14px;margin-bottom:12px}
.frag-channels .chhead{display:flex;gap:10px;justify-content:space-between;align-items:flex-start;flex-wrap:wrap}
.frag-channels .chname{font-weight:700;overflow-wrap:anywhere}
.frag-channels .mswitch{display:inline-flex;align-items:center;gap:8px;min-height:44px;cursor:pointer;font-weight:600}
.frag-channels .mswitch input{width:22px;height:22px}
.frag-channels .note{color:var(--muted);font-size:13px;margin:6px 0}
.frag-channels .bc{border-top:1px dashed var(--line);padding:8px 0;font-size:14px;overflow-wrap:anywhere}
.frag-channels .bc .start-lst{margin:6px 0 0 6px;min-height:34px;padding:4px 10px}
.frag-channels .editbox input{width:100%;margin:4px 0 8px}
.frag-channels .err{color:var(--warn)}
.frag-channels .st{min-height:20px;font-size:13px;margin:6px 0}
</style>
<div class="chcard"><h3>➕ Add Channel</h3>
<input type="text" id="chAddName" placeholder="Display name (optional)" autocomplete="off">
<input type="text" id="chAddInput" placeholder="@handle, channel link, or UC… ID" autocomplete="off" style="margin-top:8px">
<div class="row" style="margin-top:8px"><button type="button" id="chAddBtn" class="add-btn">Add Channel</button></div>
<div class="st" id="chanStatus" role="status"></div>
<p class="note">New channels start with monitoring OFF. Turn Monitor on only for channels you want the bot to watch.</p></div>
<div class="note" id="chanSummary">Loading…</div>
<div id="chanList"></div>
</div>
<script>
(function () {
  var ADMIN = __ADMIN__;
  var root = document.getElementById('chanRoot'); if (!root) return;
  var list = document.getElementById('chanList'), sum = document.getElementById('chanSummary'), st = document.getElementById('chanStatus');
  var editing = null, last = null, busy = false;
  var PHASE = { listening: '🟢 Listening', waiting_chat: '⏳ Waiting for chat to open', queued: '🕒 Waiting for a pre-start slot',
                starting: '▶ Connecting…', checking: '🔎 Checking…', manual: '✋ Managed on the Live tab', dismissed: '🚫 Removed on the Live tab' };
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function pad(n) { return (n < 10 ? '0' : '') + n; }
  function fmt(ts) {
    if (!ts) return '–';
    var d = new Date(ts * 1000), n = new Date(), t = pad(d.getHours()) + ':' + pad(d.getMinutes());
    return d.toDateString() === n.toDateString() ? t : pad(d.getMonth() + 1) + '-' + pad(d.getDate()) + ' ' + t;
  }
  function setSt(msg, isErr) { st.textContent = msg || ''; st.classList.toggle('err', !!isErr); }
  function api(url, method, body) {
    var opt = { method: method, cache: 'no-store' };
    if (body) { opt.headers = { 'Content-Type': 'application/json' }; opt.body = JSON.stringify(body); }
    return fetch(url, opt).then(function (r) { return r.json().catch(function () { return {}; }).then(function (d) { return { ok: r.ok, d: d }; }); });
  }
  function dis() { return ADMIN ? '' : ' disabled'; }

  function card(c) {
    var ident = c.handle ? esc(c.handle) : '<code>' + esc(c.id) + '</code>';
    var h = '<div class="chcard" data-id="' + esc(c.id) + '"><div class="chhead"><div><div class="chname">' + esc(c.name || c.handle || c.id) + '</div><div class="note" style="margin:2px 0">' + ident + '</div></div>' +
      '<label class="mswitch"><input type="checkbox" class="mon" data-id="' + esc(c.id) + '"' + (c.monitor ? ' checked' : '') + dis() + '> Monitor ' + (c.monitor ? 'ON' : 'OFF') + '</label></div>';
    if (c.monitor) {
      if (c.source === 'api') {
        h += '<div class="note">🛟 API fallback · checked ' + fmt(c.last_check) + ' · InnerTube retry ' + fmt(c.next_retry) +
             ' · API search ' + fmt(c.last_search) + ' (next: ' + esc(c.search_event || 'upcoming') + ')' + '</div>';
      } else {
        h += '<div class="note">🚀 InnerTube · checked ' + fmt(c.last_check) + ' · next ' + fmt(c.next_check) + '</div>';
      }
      if (c.search_note && c.source === 'api') h += '<div class="note">' + esc(c.search_note) + '</div>';
      if (c.last_error && c.source === 'api') h += '<div class="note"><span class="err">InnerTube error: ' + esc(c.last_error) + '</span></div>';
    } else {
      h += c.monitor_note ? '<div class="note"><span class="err">' + esc(c.monitor_note) + '</span></div>' : '<div class="note">Monitoring is off for this channel.</div>';
    }
    if (c.last_found) h += '<div class="note">Last livestream found: ' + esc(c.last_found.title) + ' (' + fmt(c.last_found.at) + ')</div>';
    (c.broadcasts || []).forEach(function (b) {
      h += '<div class="bc">' + (b.status === 'live' ? '🔴 Live' : '📅 Upcoming ' + fmt(b.scheduled)) + ' · ' + esc(b.title) + '<br><code>' + esc(b.id) + '</code> · ' + (PHASE[b.phase] || esc(b.phase));
      if (b.phase === 'dismissed') {
        h += ' <button type="button" class="start-lst add-btn" data-id="' + esc(b.id) + '"' + dis() + '>▶ Start listener</button>';
      }
      h += '</div>';
    });
    if (editing === c.id) {
      h += '<div class="editbox"><input type="text" class="eName" placeholder="Display name" value="' + esc(c.name) + '"' + dis() + '>' +
           '<input type="text" class="eInput" placeholder="@handle or UC… ID" value="' + esc(c.handle || c.id) + '"' + dis() + '>' +
           '<div class="row"><button type="button" class="eSave add-btn"' + dis() + '>Save</button><button type="button" class="eCancel">Cancel</button><button type="button" class="eDel"' + dis() + '>Delete</button></div></div>';
    } else {
      h += '<div class="row"><button type="button" class="eOpen" data-id="' + esc(c.id) + '"' + dis() + '>✏️ Edit</button></div>';
    }
    return h + '</div>';
  }

  function render(d) {
    last = d;
    var parts = Object.keys(d.search_today || {}).map(function (k) { return esc(k) + ' ' + d.search_today[k] + '/' + d.search_limit; });
    sum.innerHTML = 'Pre-start listeners: <b>' + d.prestart_running + ' / ' + d.cap + '</b> (auto-added upcoming broadcasts only) · ' +
      'InnerTube: <b>' + d.innertube_count + '</b> · API fallback: <b>' + d.fallback_count + '</b>' +
      (d.innertube_down_until ? ' · <span class="err">InnerTube down, next probe ' + fmt(d.innertube_down_until) + '</span>' : '') +
      (d.innertube_recovering ? ' · switching back gradually' : '') +
      ' · Search calls today: ' + (parts.join(' · ') || '–') +
      (d.search_next ? ' · next ' + fmt(d.search_next) : '') +
      (d.search_exhausted && d.search_exhausted.length ? ' · <span class="err">search used up: ' + esc(d.search_exhausted.join(', ')) + '</span>' : '');
    list.innerHTML = d.channels.length ? d.channels.map(card).join('') : '<p class="note">No saved channels yet. Add one above.</p>';
  }
  function load() {
    return api('/api/monitor/status', 'GET').then(function (r) { if (r.ok) render(r.d); else sum.textContent = 'Could not load channel status.'; })
      .catch(function () { sum.textContent = 'Could not load channel status.'; });
  }

  list.addEventListener('change', function (e) {
    var el = e.target; if (!el.classList.contains('mon')) return;
    var on = el.checked; el.disabled = true;
    api('/api/monitor/toggle', 'POST', { id: el.dataset.id, monitor: on }).then(function (r) {
      setSt(r.d.message || (r.ok ? 'Saved.' : 'Could not save.'), !r.ok);
      if (r.ok && r.d.status) render(r.d.status); else load();
    }).catch(function () { setSt('Network error.', true); load(); });
  });
  list.addEventListener('click', function (e) {
    var b = e.target.closest('button'); if (!b) return;
    var cardEl = b.closest('.chcard'), id = cardEl ? cardEl.dataset.id : '';
    if (b.classList.contains('start-lst')) {
      b.disabled = true; setSt('Starting…');
      api('/api/monitor/start', 'POST', { video_id: b.dataset.id }).then(function (r) {
        setSt(r.d.message || (r.ok ? 'Starting…' : 'Could not start.'), !r.ok);
        if (r.d && r.d.status) render(r.d.status); else load();
        if (r.ok) setTimeout(function () { if (root.isConnected) load(); }, 3000);
      }).catch(function () { setSt('Network error.', true); b.disabled = false; });
      return;
    }
    if (b.classList.contains('eOpen')) { editing = id; render(last); return; }
    if (b.classList.contains('eCancel')) { editing = null; render(last); return; }
    if (b.classList.contains('eSave')) {
      var name = cardEl.querySelector('.eName').value.trim(), input = cardEl.querySelector('.eInput').value.trim();
      if (!input) { setSt('Enter a handle or a channel ID.', true); return; }
      b.disabled = true; setSt('Saving…');
      api('/api/channels', 'POST', { id: id, name: name, input: input }).then(function (r) {
        setSt(r.d.message || 'Done.', !r.ok); if (r.ok) editing = null; load();
      }).catch(function () { setSt('Network error.', true); b.disabled = false; });
      return;
    }
    if (b.classList.contains('eDel')) {
      if (!confirm('Delete this channel from the saved list?\nStreams already using it keep their channel ID.')) return;
      b.disabled = true;
      api('/api/channels/' + encodeURIComponent(id), 'DELETE').then(function (r) {
        setSt(r.d.message || 'Done.', !r.ok); editing = null; load();
      }).catch(function () { setSt('Network error.', true); b.disabled = false; });
    }
  });
  document.getElementById('chAddBtn').addEventListener('click', function () {
    var btn = this, name = document.getElementById('chAddName').value.trim(), input = document.getElementById('chAddInput').value.trim();
    if (!input) { setSt('Enter a handle or a channel ID.', true); return; }
    btn.disabled = true; setSt('Looking up the channel…');
    api('/api/channels', 'POST', { id: '', name: name, input: input }).then(function (r) {
      btn.disabled = false; setSt(r.d.message || 'Done.', !r.ok);
      if (r.ok) { document.getElementById('chAddName').value = ''; document.getElementById('chAddInput').value = ''; load(); }
    }).catch(function () { btn.disabled = false; setSt('Network error.', true); });
  });

  load();
  var timer = setInterval(function () {
    if (!root.isConnected) { clearInterval(timer); return; }
    var a = document.activeElement;
    if (document.hidden || editing !== null || (a && root.contains(a) && /^(INPUT|TEXTAREA)$/.test(a.tagName))) return;
    load();
  }, 15000);
})();
</script>
"""


class HealthCheckHandler(BaseHTTPRequestHandler):
    # v0.3.3.2: one concise access-log line per response, with query strings
    # omitted. print() (not add_log) keeps these lines out of the public
    # /logs dashboard and out of its bounded chat_logs deque.
    def log_request(self, code="-", size="-"):
        route = urllib.parse.urlsplit(self.path).path or "/"
        print(f"[HTTP] {self.command} {route} -> {code}", flush=True)

    def _client_ip(self):
        # v0.3.6.0: X-Forwarded-For is only believed when TRUST_PROXY is on (a real proxy sits
        # in front and appends it). Reached directly, any visitor could fake the header and
        # dodge the login lockout, so the real connection address is used instead.
        if TRUST_PROXY:
            forwarded = self.headers.get("X-Forwarded-For", "")
            if forwarded:
                return forwarded.split(",")[-1].strip()   # rightmost = the one the proxy added
        return self.client_address[0]

    def _is_admin(self):
        # v0.3.4.0: sudo mode is optional. With no ADMIN_PASSWORD configured,
        # the dashboard is intentionally open access (no cookie required).
        if not ADMIN_PASSWORD:
            return True
        raw_cookie = self.headers.get("Cookie", "")
        if not raw_cookie:
            return False
        try:
            morsel = SimpleCookie(raw_cookie).get(SUDO_COOKIE_NAME)
        except Exception:
            return False
        return bool(morsel) and verify_sudo_token(morsel.value)

    def _cookie_header(self, value, max_age):
        parts = [f"{SUDO_COOKIE_NAME}={value}", f"Max-Age={max_age}", "Path=/", "HttpOnly", "SameSite=Strict"]
        if self.headers.get("X-Forwarded-Proto", "").lower() == "https":
            parts.append("Secure")
        return "; ".join(parts)

    def _send_json(self, status, payload, extra_headers=None):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        for name, value in (extra_headers or []):
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def _handle_login(self):
        if not ADMIN_PASSWORD:
            self._send_json(200, {"message": "Sudo mode is off: no ADMIN_PASSWORD is set, so access is already open."})
            return
        ip = self._client_ip()
        wait = sudo_lockout_remaining(ip)
        if wait:
            self._send_json(429, {"message": f"Too many wrong attempts. Try again in {math.ceil(wait / 60)} min."})
            return
        try:
            length = int(self.headers.get("Content-Length", 0))
            data = json.loads(self.rfile.read(min(length, 4096)).decode("utf-8"))
            supplied = str(data.get("password", "")).strip()
        except Exception:
            supplied = ""
        if hmac.compare_digest(supplied.encode("utf-8"), ADMIN_PASSWORD.encode("utf-8")):
            sudo_clear_failures(ip)
            self._send_json(200, {"message": "Sudo mode on."},
                            [("Set-Cookie", self._cookie_header(make_sudo_token(), SUDO_SESSION_SECONDS))])
        else:
            sudo_register_failure(ip)
            print("🔒 Failed sudo login attempt", flush=True)   # stdout only: /logs is public, so no IPs there
            self._send_json(401, {"message": "Wrong password."})

    def _handle_logout(self):
        if not ADMIN_PASSWORD:
            self._send_json(200, {"message": "Sudo mode is off; access stays open."})
            return
        self._send_json(200, {"message": "Logged out."}, [("Set-Cookie", self._cookie_header("", 0))])

    def _handle_channels_api(self, route):
        """GET/POST/DELETE for the saved-channel list (POST/DELETE are sudo-guarded in do_GET)."""
        if self.command == "GET":
            self._send_json(200, {"channels": list_saved_channels()})
            return

        if self.command == "DELETE":
            channel_id = urllib.parse.unquote(route.rsplit("/", 1)[-1])
            existing = get_saved_channel(channel_id)
            if existing is None:
                self._send_json(404, {"message": "That channel isn't in the saved list.", "channels": list_saved_channels()})
                return
            delete_saved_channel(channel_id)
            label = channel_display_name(channel_id, existing)
            add_log(f"Saved channel '{label}' ({channel_id}) deleted.")
            self._send_json(200, {
                "message": f"Deleted '{label}'. Streams already using it keep their channel ID.",
                "channels": list_saved_channels(),
            })
            return

        if self.command != "POST":
            self._send_json(405, {"message": "Method not allowed."})
            return

        try:
            length = min(int(self.headers.get('Content-Length', 0)), 8192)
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            if not isinstance(body, dict):
                raise ValueError("body must be an object")
        except Exception:
            self._send_json(400, {"message": "Bad request."})
            return

        editing_id = str(body.get("id") or "").strip()
        name = str(body.get("name") or "").strip()[:60]
        input_text = str(body.get("input") or "").strip()[:300]

        if not input_text:
            self._send_json(400, {"message": "Enter a handle or a channel ID."})
            return

        old = None
        if editing_id:
            old = get_saved_channel(editing_id)
            if old is None:
                self._send_json(404, {"message": "That channel no longer exists. Close this and try again.", "channels": list_saved_channels()})
                return

        # Edit with the ID/handle field left as it was: just rename, no new lookup.
        unchanged = False
        if old is not None:
            unchanged = input_text == editing_id or (
                bool(old["handle"]) and input_text.lstrip("@").lower() == old["handle"].lstrip("@").lower()
            )

        if unchanged:
            channel_id, handle, fetched_name = editing_id, old["handle"], ""
        else:
            resolved, error = resolve_channel_input(input_text)
            if error:
                self._send_json(400, {"message": error})
                return
            channel_id, handle, fetched_name = resolved["channel_id"], resolved["handle"], resolved.get("name", "")

        if channel_id != editing_id:
            duplicate = get_saved_channel(channel_id)
            if duplicate is not None:
                self._send_json(409, {
                    "message": f"That channel is already saved as '{channel_display_name(channel_id, duplicate)}'.",
                    "channels": list_saved_channels(),
                })
                return

        if not editing_id and not name:
            name = fetched_name[:60]

        upsert_saved_channel(channel_id, name, handle, replace_id=editing_id or None)
        saved = {"id": channel_id, "name": name, "handle": handle}
        label = channel_display_name(channel_id, saved)
        add_log(f"Saved channel '{label}' ({channel_id}) {'updated' if editing_id else 'added'}.")
        self._send_json(200, {
            "message": f"Saved '{label}'.",
            "channel": saved,
            "channels": list_saved_channels(),
        })

    def _handle_bulk_delete(self, route):
        """POST /api/streams/delete-selected and /api/streams/delete-stopped (sudo-guarded in do_GET)."""
        try:
            length = int(self.headers.get('Content-Length', 0))
            raw = self.rfile.read(length).decode('utf-8') if length else ''
            body = json.loads(raw) if raw.strip() else {}
        except (ValueError, UnicodeDecodeError):
            self._send_json(400, {"message": "Invalid request."})
            return

        if route == "/api/streams/delete-stopped":
            result = delete_streams_bulk(only_stopped=True)
            if result["deleted"] == 0:
                message = "No stopped streams to delete."
            else:
                message = f"Deleted {result['deleted']} stopped stream(s)."
        else:
            ids = body.get("video_ids") if isinstance(body, dict) else None
            if (not isinstance(ids, list) or not ids or len(ids) > BULK_DELETE_MAX
                    or any(not isinstance(v, str) or not v for v in ids)):
                self._send_json(400, {"message": "Select at least one stream first."})
                return
            result = delete_streams_bulk(video_ids=list(dict.fromkeys(ids)))
            message = f"Deleted {result['deleted']} stream(s)."
            if result["stopped_running"]:
                message += f" {result['stopped_running']} were listening and have been stopped."
            if result["not_found"]:
                message += f" {result['not_found']} were not found."
        self._send_json(200, dict(result, message=message))

    # ---- v0.3.0.0 dashboard: shell, fragments, unmatched-route handling ----
    def _send_html(self, status, text):
        body = text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_shell(self, status=200, legacy=None):
        with active_streams_lock:
            listening = len(active_stream_ids)
        users = _cached_user_count()
        boot = {
            "version": BOT_VERSION, "admin": self._is_admin(), "sudoRequired": bool(ADMIN_PASSWORD),
            "startedAt": BOT_STARTED_AT, "serverNow": time.time(),
            "commands": dashboard_commands_for_boot(), "startCoins": DEFAULT_STARTING_COINS,
            "botName": BOT_NAME, "update": update_info_for_boot(),
            "listening": listening, "users": users, "legacy": legacy, "notFound": status == 404,
        }
        data = json.dumps(boot).replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")
        self._send_html(status, DASHBOARD_SHELL_HTML.replace("__BOOT__", data))

    def _handle_unmatched(self, route):
        """Replaces the old catch-all 'Bot is active!'. GET / and the legacy page paths serve the dashboard shell (HTTP 200);
        unknown /api/ and /_view/ paths get a JSON 404; unknown pages get the shell with HTTP 404 so it can show the 404 view."""
        norm = route.rstrip("/") or "/"
        last = norm.rsplit("/", 1)[-1]
        if self.command == "GET" and norm == "/":
            self._send_shell(200)
        elif self.command == "GET" and norm.startswith("/") and norm[1:] in DASHBOARD_PAGES:
            self._send_shell(200, legacy=norm[1:])
        elif self.command != "GET" or norm == "/api" or norm.startswith("/api/") or norm.startswith("/_view/"):
            self._send_json(404, {"message": "Not found"})
        elif "." in last:
            body = b"Not found"
            self.send_response(404)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self._send_shell(404)

    def _live_fragment(self):
        esc = lambda v: html_lib.escape(str(v), quote=True)

        def js_arg(v):   # value for a '...' JS string inside an onclick="..." attribute (JS-escape, then HTML-escape)
            s = (str(v).replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r")
                 .replace("\u2028", "\\u2028").replace("\u2029", "\\u2029"))
            return html_lib.escape(s, quote=True)

        streams = load_streams()
        with active_streams_lock:
            running_ids = set(active_stream_ids)

        saved_by_id = {c["id"]: c for c in list_saved_channels()}
        channels_json = (
            json.dumps(list(saved_by_id.values()))
            .replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")
        )

        stream_rows = ""
        for i, (video_id, data) in enumerate(streams.items()):
            raw_label = data.get('label', '') or ''
            label = raw_label or 'N/A'
            status = "🟢 Listening" if video_id in running_ids else "⚪ Stopped"
            label_btn_text = "✏️ Edit/Remove Label" if raw_label else "➕ Add Label"
            raw_channel_id = (data.get('channel_id', '') or '') if isinstance(data, dict) else ''
            if raw_channel_id:
                saved_channel = saved_by_id.get(raw_channel_id)
                channel_cell = html_lib.escape(channel_display_name(raw_channel_id, saved_channel))
                if saved_channel and (saved_channel["name"] or saved_channel["handle"]):
                    channel_cell += f'<br><code style="font-size: 11px; color: var(--muted);">{html_lib.escape(_short_channel_id(raw_channel_id))}</code>'
            else:
                channel_cell = '<span style="color: var(--muted);">Automatic</span>'
            vid = esc(video_id)
            stream_rows += f"""
                <tr role="row">
                    <td role="cell"><label class="cell-label ctl" for="sel-{i}">Select<span class="vh"> {vid}</span></label><input type="checkbox" id="sel-{i}" class="stream-check" autocomplete="off" data-id="{vid}" data-running="{1 if video_id in running_ids else 0}"></td>
                    <td role="cell"><span class="cell-label" aria-hidden="true">Video ID</span><div class="cv"><code>{vid}</code></div></td>
                    <td role="cell"><span class="cell-label" aria-hidden="true">Label</span><div class="cv">{esc(label)}</div></td>
                    <td role="cell"><span class="cell-label" aria-hidden="true">Channel</span><div class="cv">{channel_cell}</div></td>
                    <td role="cell"><span class="cell-label" aria-hidden="true">Status</span><div class="cv">{status}</div></td>
                    <td role="cell"><span class="cell-label" aria-hidden="true">Actions</span><div class="row btns">
                        <button onclick="editLabel('{js_arg(video_id)}', '{js_arg(raw_label)}')">{label_btn_text}</button>
                        <button onclick="changeChannel('{js_arg(video_id)}', '{js_arg(raw_channel_id)}', this)" aria-haspopup="dialog" aria-expanded="false">📺 Change Channel</button>
                        <button onclick="removeStream('{js_arg(video_id)}')">Remove</button>
                    </div></td>
                </tr>
                """

        stopped_count = sum(1 for vid in streams if vid not in running_ids)
        stopped_disabled = "" if stopped_count else " disabled"

        return f"""
<div class="frag frag-live"><h1>📡 Live Streams</h1><p class="sub">Manage the streams the bot listens to.</p><div class="lockbar" id="lockbar"></div>
                <div class="container">
                    <div class="add-box">
                        <h3 style="color: var(--accent); margin-top: 0;">➕ Add Live Stream</h3>
                        <p style="font-size: 13px; color: var(--muted); margin-top: 0;">
                            Paste a YouTube video ID (livestream or premiere) to start listening immediately.
                            Supports multiple streams at once.
                        </p>
                        <input type="text" id="videoIdInput" placeholder="Video ID (e.g. BblhFWoDyWk)" style="width: 220px;">
                        <input type="text" id="labelInput" placeholder="Label (optional)" style="width: 180px;">
                        <button type="button" id="channelPickerBtn" class="picker-btn" aria-haspopup="dialog" aria-expanded="false"><span class="picker-label">Select Channel (optional)</span><span class="caret" aria-hidden="true">▾</span></button>
                        <button class="add-btn" onclick="addStream()">▶ Start Listening</button>
                        <p style="font-size: 12px; color: var(--muted); margin: 6px 0 0 0;">
                            Selecting a channel is optional and a last resort: only pick one if ThemeMasterChat can't find the
                            channel on its own (for example, the creator turned off embedding and the lookups fail from
                            the cloud server). Pick the stream creator's channel, not your bot's. New channel? Open the
                            dropdown and tap Add Channel ID.
                        </p>
                    </div>

                    <h2>📺 Active Streams</h2>
                    <div class="bulk-bar">
                        <button type="button" id="deleteSelectedBtn" class="danger-btn" onclick="deleteSelectedStreams()" disabled>🗑️ Delete Selected (0)</button>
                        <button type="button" id="deleteStoppedBtn" class="danger-btn" onclick="deleteStoppedStreams()"{stopped_disabled}>🧹 Delete Stopped Streams ({stopped_count})</button>
                    </div>
                    <div class="tablewrap"><table class="stk stk-live" role="table" aria-label="Streams">
                        <thead role="rowgroup"><tr role="row">
                            <th role="columnheader" scope="col"><input type="checkbox" id="selectAllStreams" autocomplete="off" onchange="toggleAllStreams(this)" aria-label="Select all streams"><label class="sa-text" for="selectAllStreams">Select all</label></th>
                            <th role="columnheader" scope="col">Video ID</th>
                            <th role="columnheader" scope="col">Label</th>
                            <th role="columnheader" scope="col">Channel</th>
                            <th role="columnheader" scope="col">Status</th>
                            <th role="columnheader" scope="col"><span class="vh">Actions</span></th>
                        </tr></thead>
                        <tbody role="rowgroup">{stream_rows or "<tr role='row'><td role='cell' colspan='6'>No streams added yet.</td></tr>"}</tbody>
                    </table></div>
                </div>

                <script>
                    function addStream() {{
                        const videoId = document.getElementById('videoIdInput').value.trim();
                        const label = document.getElementById('labelInput').value.trim();
                        const channelId = window.getSelectedChannelId ? window.getSelectedChannelId() : '';

                        if (!videoId) {{
                            alert('Please enter a Video ID!');
                            return;
                        }}

                        if (channelId && !isValidChannelId(channelId)) {{
                            alert(CHANNEL_ID_HELP);
                            return;
                        }}

                        const body = {{video_id: videoId, label: label}};
                        if (channelId) body.channel_id = channelId;  // omitted = leave any saved one untouched

                        fetch('/api/streams', {{
                            method: 'POST',
                            headers: {{'Content-Type': 'application/json'}},
                            body: JSON.stringify(body)
                        }}).then(r => r.json()).then(data => {{
                            alert(data.message);
                            refreshLive();
                        }}).catch(e => alert('Error: ' + e));
                    }}

                    const CHANNEL_ID_HELP = 'That is not a valid channel ID. It should start with UC and be 24 characters long.';
                    function isValidChannelId(value) {{
                        return /^UC[0-9A-Za-z_-]{{22}}$/.test(value);
                    }}

                    function refreshLive() {{
                        if (window.__refreshView) window.__refreshView('live'); else location.reload();
                    }}

                    function editLabel(videoId, currentLabel) {{
                        const result = prompt('Label for this stream (leave blank to remove):', currentLabel);
                        if (result === null) return;  // Cancelled

                        const newLabel = result.trim();
                        fetch('/api/streams', {{
                            method: 'POST',
                            headers: {{'Content-Type': 'application/json'}},
                            body: JSON.stringify({{video_id: videoId, label: newLabel}})
                        }}).then(r => r.json()).then(data => {{
                            refreshLive();
                        }}).catch(e => alert('Error: ' + e));
                    }}

                    const BULK_FOOTER = "\\n\\nThis can't be undone. Use Copy Current Streams first if unsure.";

                    function streamChecks() {{
                        return Array.from(document.querySelectorAll('.stream-check'));
                    }}

                    function updateBulkUI() {{
                        const checks = streamChecks();
                        const n = checks.filter(c => c.checked).length;
                        const btn = document.getElementById('deleteSelectedBtn');
                        btn.disabled = (n === 0);
                        btn.textContent = '🗑️ Delete Selected (' + n + ')';
                        const all = document.getElementById('selectAllStreams');
                        all.checked = checks.length > 0 && n === checks.length;
                        all.indeterminate = n > 0 && n < checks.length;
                    }}

                    function toggleAllStreams(src) {{
                        streamChecks().forEach(c => {{ c.checked = src.checked; }});
                        updateBulkUI();
                    }}

                    document.addEventListener('change', function (e) {{
                        if (e.target.classList && e.target.classList.contains('stream-check')) updateBulkUI();
                    }});

                    function bulkDeleteRequest(url, payload) {{
                        fetch(url, {{
                            method: 'POST',
                            headers: {{'Content-Type': 'application/json'}},
                            body: JSON.stringify(payload)
                        }}).then(r => r.json())
                          .then(data => {{
                              alert(data.message);
                              refreshLive();
                          }})
                          .catch(e => alert('Error: ' + e));
                    }}

                    function deleteSelectedStreams() {{
                        const checked = streamChecks().filter(c => c.checked);
                        if (checked.length === 0) return;
                        const running = checked.filter(c => c.dataset.running === '1').length;
                        let msg = `Delete ${{checked.length}} stream(s)?`;
                        if (running > 0) msg += `\\n${{running}} currently listening and will be stopped.`;
                        if (!confirm(msg + BULK_FOOTER)) return;
                        bulkDeleteRequest('/api/streams/delete-selected', {{video_ids: checked.map(c => c.dataset.id)}});
                    }}

                    function deleteStoppedStreams() {{
                        if (!confirm(`Delete all stopped stream(s)? (${{{stopped_count}}} shown as stopped)` + BULK_FOOTER)) return;
                        bulkDeleteRequest('/api/streams/delete-stopped', {{}});
                    }}

                    function removeStream(videoId) {{
                        if (!confirm('Remove and stop listening to ' + videoId + '?')) return;
                        fetch('/api/streams/' + videoId, {{method: 'DELETE'}})
                            .then(r => r.json())
                            .then(data => {{
                                alert(data.message);
                                refreshLive();
                            }})
                            .catch(e => alert('Error: ' + e));
                    }}
                </script>
                <script>window.__SAVED_CHANNELS__ = {channels_json};</script>
{CHANNEL_UI_HTML}
                <script>{CHANNEL_UI_JS}</script>
</div>
"""

    def _moderation_fragment(self):
        esc = lambda v: html_lib.escape(str(v), quote=True)

        def js_arg(v):
            s = (str(v).replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r")
                 .replace("\u2028", "\\u2028").replace("\u2029", "\\u2029"))
            return html_lib.escape(s, quote=True)

        config = load_moderation()
        streams = load_streams()
        with active_streams_lock:
            running_ids = set(active_stream_ids)

        all_streams_settings = config.get("all_streams", _default_stream_moderation())

        # v0.3.3.0: data for the Exceptions dialog (saved Channels-tab channels + current lists).
        exc_scopes = {"all_streams": list(all_streams_settings.get("exceptions") or [])}
        exc_titles = {"all_streams": "All-Streams spam"}
        for _cat_id, _cat in config.get("blocklist_categories", {}).items():
            exc_scopes[_cat_id] = list(_cat.get("exceptions") or [])
            exc_titles[_cat_id] = _cat.get("name") or "Untitled"
        exc_json = (json.dumps({
            "channels": [{"id": c["id"], "name": c.get("name", ""), "handle": c.get("handle", "")} for c in list_saved_channels()],
            "scopes": exc_scopes,
            "titles": exc_titles,
        }, ensure_ascii=False).replace("<", "\\u003c").replace("\u2028", "\\u2028").replace("\u2029", "\\u2029"))

        stream_rows = ""
        i = 0
        for video_id, data in streams.items():
            if video_id not in running_ids:
                continue  # Only currently-listening streams can be moderated
            label = data.get('label') or video_id
            settings = config.get("streams", {}).get(video_id, _default_stream_moderation())
            checked = "checked" if settings.get("enabled") else ""
            vid = esc(video_id)
            stream_rows += f"""
                <tr role="row">
                    <td role="cell"><span class="cell-label" aria-hidden="true">Stream</span><div class="cv">{esc(label)}<br><code style="font-size:11px;color:var(--muted);">{vid}</code></div></td>
                    <td role="cell"><label class="cell-label ctl" for="md-en-{i}">Enabled<span class="vh"> {vid}</span></label><input type="checkbox" id="md-en-{i}" class="mod-enabled" data-video-id="{vid}" {checked}></td>
                    <td role="cell"><label class="cell-label ctl" for="md-th-{i}">Spam threshold (repeats in a row)<span class="vh"> {vid}</span></label><input type="number" id="md-th-{i}" class="mod-threshold" data-video-id="{vid}" value="{esc(settings.get('spam_threshold', DEFAULT_SPAM_THRESHOLD))}" min="1" style="width:60px;"></td>
                    <td role="cell"><label class="cell-label ctl" for="md-du-{i}">Timeout duration<span class="vh"> {vid}</span></label><input type="number" id="md-du-{i}" class="mod-duration" data-video-id="{vid}" value="{esc(settings.get('timeout_seconds', DEFAULT_TIMEOUT_SECONDS))}" min="1" style="width:80px;"> sec</td>
                    <td role="cell"><span class="cell-label" aria-hidden="true">Actions</span><div class="row btns"><button class="save-btn" onclick="saveStreamSettings('{js_arg(video_id)}')">Save</button></div></td>
                </tr>
                """
            i += 1

        blocklist_category_boxes = ""
        for cat_id, category in config.get("blocklist_categories", {}).items():
            words_text = ", ".join(category.get("words", []))
            blocklist_category_boxes += f"""
                <div class="box" data-category-id="{esc(cat_id)}">
                    <label>Category name</label>
                    <input type="text" class="cat-name" value="{esc(category.get('name', ''))}">
                    <label>Blocked words/phrases (comma-separated)</label>
                    <textarea class="cat-words">{esc(words_text)}</textarea>
                    <label>Timeout duration (seconds)</label>
                    <input type="number" class="cat-duration" value="{esc(category.get('timeout_seconds', DEFAULT_TIMEOUT_SECONDS))}" min="1">
                    <label>Timeout message (use {{userName}} and {{duration}})</label>
                    <textarea class="cat-timeout-msg">{esc(category.get('timeout_message', DEFAULT_BLOCKLIST_TIMEOUT_MESSAGE))}</textarea>
                    <label>Warning message (use {{userName}})</label>
                    <textarea class="cat-warning-msg">{esc(category.get('warning_message', category.get('reminder_message', DEFAULT_BLOCKLIST_WARNING_MESSAGE)))}</textarea>
                    <button class="save-btn" onclick="saveBlocklistCategory('{js_arg(cat_id)}')">Save Category</button>
                    <button class="exc-btn" onclick="openExceptions('{js_arg(cat_id)}')">Exceptions ({len(category.get('exceptions') or [])})</button>
                    <button class="delete-btn" onclick="deleteBlocklistCategory('{js_arg(cat_id)}')">Delete Category</button>
                </div>
                """

        return f"""
<div class="frag frag-mod">
                <div class="container">
                    <h1>🛡️ Moderation Settings</h1><p class="sub">Spam and blocklist settings for the streams the bot is listening to.</p><div class="lockbar" id="lockbar"></div>

                    <div class="box">
                        <h3>🚫 Blocklist Categories (global — applies to all streams)</h3>
                        <p class="note">Each category has its own words, timeout duration, and messages. A message matching any word in any category triggers that category's warning → timeout escalation.</p>
                        <div id="blocklistCategories">
                            {blocklist_category_boxes}
                        </div>
                        <button class="add-btn" onclick="addBlocklistCategory()">+ Add Blocklist</button>
                    </div>

                    <div class="box">
                        <h3>🌐 All Streams (default spam settings)</h3>
                        <p class="note">When enabled, applies to every listening stream that doesn't have its own per-stream override below. The two messages here are used by every stream, including ones with an override.</p>
                        <label>Enabled</label>
                        <input type="checkbox" id="allStreamsEnabled" {"checked" if all_streams_settings.get("enabled") else ""}>
                        <label>Spam threshold (repeats in a row)</label>
                        <input type="number" id="allStreamsThreshold" value="{esc(all_streams_settings.get('spam_threshold', DEFAULT_SPAM_THRESHOLD))}" min="1">
                        <label>Timeout duration (seconds)</label>
                        <input type="number" id="allStreamsDuration" value="{esc(all_streams_settings.get('timeout_seconds', DEFAULT_TIMEOUT_SECONDS))}" min="1">
                        <label>Spam timeout message (use {{userName}} and {{duration}})</label>
                        <textarea id="allStreamsTimeoutMsg">{esc(all_streams_settings.get('timeout_message', DEFAULT_TIMEOUT_MESSAGE))}</textarea>
                        <label>Spam warning message (use {{userName}})</label>
                        <textarea id="allStreamsWarningMsg">{esc(all_streams_settings.get('warning_message', all_streams_settings.get('reminder_message', DEFAULT_WARNING_MESSAGE)))}</textarea>
                        <button class="save-btn" onclick="saveAllStreamsSettings()">Save All-Streams Settings</button>
                        <button class="exc-btn" onclick="openExceptions('all_streams')">Exceptions ({len(all_streams_settings.get('exceptions') or [])})</button>
                    </div>

                    <div class="box">
                        <h3>📺 Per-Stream Spam Overrides</h3>
                        <p class="note">Only currently-listening (🟢) streams are shown. A per-stream override, when enabled, takes priority over "All Streams" for that stream's spam threshold and timeout length. The warning and timeout messages always come from "All Streams" above.</p>
                        <div class="tablewrap"><table class="stk" role="table" aria-label="Per-stream spam settings">
                            <thead role="rowgroup"><tr role="row">
                                <th role="columnheader" scope="col">Stream</th>
                                <th role="columnheader" scope="col">Enabled</th>
                                <th role="columnheader" scope="col">Spam threshold</th>
                                <th role="columnheader" scope="col">Timeout duration</th>
                                <th role="columnheader" scope="col"><span class="vh">Actions</span></th>
                            </tr></thead>
                            <tbody role="rowgroup">{stream_rows or "<tr role='row'><td role='cell' colspan='7'>No currently-listening streams.</td></tr>"}</tbody>
                        </table></div>
                    </div>
                </div>

                <script>
                    function addBlocklistCategory() {{
                        fetch('/api/moderation/blocklist-category', {{
                            method: 'POST',
                            headers: {{'Content-Type': 'application/json'}},
                            body: JSON.stringify({{action: 'create'}})
                        }}).then(r => r.json()).then(data => {{
                            alert(data.message);
                            refreshModeration();
                        }});
                    }}

                    function refreshModeration() {{
                        if (window.__refreshView) window.__refreshView('moderation'); else location.reload();
                    }}

                    function saveBlocklistCategory(catId) {{
                        const box = document.querySelector(`[data-category-id="${{catId}}"]`);
                        const wordsRaw = box.querySelector('.cat-words').value;
                        const words = wordsRaw.split(',').map(w => w.trim()).filter(w => w.length > 0);
                        const body = {{
                            action: 'update',
                            category_id: catId,
                            name: box.querySelector('.cat-name').value,
                            words: words,
                            timeout_seconds: parseInt(box.querySelector('.cat-duration').value) || {DEFAULT_TIMEOUT_SECONDS},
                            timeout_message: box.querySelector('.cat-timeout-msg').value,
                            warning_message: box.querySelector('.cat-warning-msg').value
                        }};
                        fetch('/api/moderation/blocklist-category', {{
                            method: 'POST',
                            headers: {{'Content-Type': 'application/json'}},
                            body: JSON.stringify(body)
                        }}).then(r => r.json()).then(data => alert(data.message));
                    }}

                    function deleteBlocklistCategory(catId) {{
                        if (!confirm('Delete this blocklist category?')) return;
                        fetch('/api/moderation/blocklist-category', {{
                            method: 'POST',
                            headers: {{'Content-Type': 'application/json'}},
                            body: JSON.stringify({{action: 'delete', category_id: catId}})
                        }}).then(r => r.json()).then(data => {{
                            alert(data.message);
                            refreshModeration();
                        }});
                    }}

                    function saveAllStreamsSettings() {{
                        const body = {{
                            enabled: document.getElementById('allStreamsEnabled').checked,
                            spam_threshold: parseInt(document.getElementById('allStreamsThreshold').value) || {DEFAULT_SPAM_THRESHOLD},
                            timeout_seconds: parseInt(document.getElementById('allStreamsDuration').value) || {DEFAULT_TIMEOUT_SECONDS},
                            timeout_message: document.getElementById('allStreamsTimeoutMsg').value,
                            warning_message: document.getElementById('allStreamsWarningMsg').value
                        }};
                        fetch('/api/moderation/all-streams', {{
                            method: 'POST',
                            headers: {{'Content-Type': 'application/json'}},
                            body: JSON.stringify(body)
                        }}).then(r => r.json()).then(data => alert(data.message));
                    }}

                    function saveStreamSettings(videoId) {{
                        const row = document.querySelector(`[data-video-id="${{videoId}}"].mod-enabled`).closest('tr');
                        const body = {{
                            video_id: videoId,
                            enabled: row.querySelector('.mod-enabled').checked,
                            spam_threshold: parseInt(row.querySelector('.mod-threshold').value) || {DEFAULT_SPAM_THRESHOLD},
                            timeout_seconds: parseInt(row.querySelector('.mod-duration').value) || {DEFAULT_TIMEOUT_SECONDS}
                        }};
                        fetch('/api/moderation/stream', {{
                            method: 'POST',
                            headers: {{'Content-Type': 'application/json'}},
                            body: JSON.stringify(body)
                        }}).then(r => r.json()).then(data => alert(data.message));
                    }}
                </script>
                <style>{EXCEPTIONS_UI_CSS}</style>
                <script>window.__EXC__ = {exc_json};</script>
{EXCEPTIONS_UI_HTML}
                <script>{EXCEPTIONS_UI_JS}</script>
</div>
"""

    def _handle_monitor_toggle(self):
        """POST /api/monitor/toggle {id, monitor}. Sudo-guarded twice: default-deny in do_GET plus this explicit check."""
        if not self._is_admin():
            self._send_json(401, {"message": "🔒 Sudo mode required. Tap 'Sudo mode' at the top right and enter the password."})
            return
        try:
            length = min(int(self.headers.get('Content-Length', 0)), 4096)
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            if not isinstance(body, dict):
                raise ValueError("body must be an object")
        except Exception:
            self._send_json(400, {"message": "Bad request."})
            return
        channel_id = str(body.get("id") or "").strip()
        saved = get_saved_channel(channel_id) if thememasterchat_manual_channel_patch.is_valid_channel_id(channel_id) else None
        if saved is None:
            self._send_json(404, {"message": "That channel isn't in the saved list."})
            return
        enabled = body.get("monitor") is True
        set_channel_monitor(channel_id, enabled)
        label = channel_display_name(channel_id, saved)
        add_log(f"📡 Monitor {'ON' if enabled else 'OFF'} for channel '{label}' ({channel_id}).")
        self._send_json(200, {
            "message": f"Monitoring {'enabled' if enabled else 'disabled'} for '{label}'.",
            "status": monitor_status_snapshot(),
        })

    def _handle_monitor_start(self):
        """POST /api/monitor/start {video_id}. Re-arms a broadcast the user removed from the Live tab."""
        if not self._is_admin():
            self._send_json(401, {"message": "🔒 Sudo mode required. Tap 'Sudo mode' at the top right and enter the password."})
            return
        try:
            length = min(int(self.headers.get('Content-Length', 0)), 4096)
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            if not isinstance(body, dict):
                raise ValueError("body must be an object")
        except Exception:
            self._send_json(400, {"message": "Bad request."})
            return

        video_id = str(body.get("video_id") or "").strip()
        if not _VIDEO_ID_RE.match(video_id):
            self._send_json(400, {"message": "That is not a valid video ID."})
            return

        if is_stream_running(video_id):
            with _mon_lock:
                rec = _mon_videos.get(video_id)
                if rec is not None:
                    rec.pop("dismissed", None)
            self._send_json(200, {
                "message": "That broadcast is already listening.",
                "status": monitor_status_snapshot(),
            })
            return

        with _mon_lock:
            rec = _mon_videos.get(video_id)
            missing = rec is None or rec.get("state") != "tracked"
            if not missing:
                title = rec.get("title") or video_id
                rec.pop("dismissed", None)
                rec.pop("manual", None)    # an explicit Start makes it the monitor's broadcast again
                rec["auto_added"] = False  # otherwise _mon_admit() re-dismisses it immediately (no Live-tab entry)
                rec["queued"] = False
                rec["starts"] = []         # an explicit restart shouldn't be blocked by the hourly restart guard
                rec["next_check"] = 0      # verify/start on the next monitor tick

        if missing:
            self._send_json(404, {"message": "The monitor no longer knows this broadcast. Add the video ID on the Live tab instead."})
            return

        _mon_clear_once(f"restart-limit-{video_id}")
        add_log(f"📡 Monitor: manual restart requested for '{title}' ({video_id}).")
        self._send_json(200, {
            "message": f"Starting '{title}' again — it should appear on the Live tab within a few seconds.",
            "status": monitor_status_snapshot(),
        })

    def _channels_fragment(self):
        """The Channels tab. Read-only without sudo (controls disabled in the shell; the server enforces every write)."""
        return CHANNELS_FRAGMENT_HTML.replace("__ADMIN__", "true" if self._is_admin() else "false")

    def do_GET(self):
        route = self.path.split("?")[0]

        # Default-deny: every POST/DELETE (except login/logout) needs a valid sudo cookie.
        if self.command in ("POST", "DELETE") and route not in SUDO_AUTH_ROUTES and not self._is_admin():
            self._send_json(401, {"message": "🔒 Sudo mode required. Tap 'Sudo mode' at the top right and enter the password."})
            return

        if route == "/api/auth/login" and self.command == "POST":
            self._handle_login()

        elif route == "/api/auth/logout" and self.command == "POST":
            self._handle_logout()

        elif route == "/api/logs":
            query = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            status = 200
            if "before" in query:
                # v0.3.5.0: "Load older logs" reads a page of older entries from the log file
                try:
                    before_id = int(query.get("before", ["0"])[0])
                except ValueError:
                    before_id = 0
                try:
                    page = int(query.get("limit", [str(LOG_PAGE_DEFAULT)])[0])
                except ValueError:
                    page = LOG_PAGE_DEFAULT
                try:
                    older, has_more = get_logs_before(before_id, page)
                    payload = {"entries": older, "has_more": has_more}
                except Exception:
                    status = 503
                    payload = {"error": "Could not read the log file.", "entries": [], "has_more": False}
            else:
                try:
                    since_id = int(query.get("since", ["0"])[0])
                except ValueError:
                    since_id = 0
                latest_id, entries = get_logs_since(since_id)
                payload = {"latest": latest_id, "oldest": get_oldest_log_id(), "entries": entries}
            body = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        elif route in ICON_ROUTES and self.command == "GET":
            body, ctype = ICON_ROUTES[route]
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Cache-Control", "public, max-age=86400")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        elif route == "/_view/live" and self.command == "GET":
            self._send_html(200, self._live_fragment())

        elif route == "/_view/moderation" and self.command == "GET":
            self._send_html(200, self._moderation_fragment())

        elif route == "/_view/channels" and self.command == "GET":
            self._send_html(200, self._channels_fragment())

        elif route == "/api/monitor/status" and self.command == "GET":
            self._send_json(200, monitor_status_snapshot())

        elif route == "/api/monitor/toggle" and self.command == "POST":
            self._handle_monitor_toggle()

        elif route == "/api/monitor/start" and self.command == "POST":
            self._handle_monitor_start()

        elif self.path.split("?")[0] == "/api/quota":
            body = json.dumps(quota_snapshot()).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        elif self.path.split("?")[0] == "/api/leaderboard":
            body = json.dumps({"rows": get_leaderboard_rows()}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        elif route == "/api/channels" or route.startswith("/api/channels/"):
            self._handle_channels_api(route)

        elif route in ("/api/streams/delete-selected", "/api/streams/delete-stopped") and self.command == "POST":
            self._handle_bulk_delete(route)

        elif self.path.startswith("/api/streams"):
            if self.command == "GET":
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(load_streams()).encode("utf-8"))

            elif self.command == "POST":
                content_length = int(self.headers.get('Content-Length', 0))
                body = self.rfile.read(content_length)
                data = json.loads(body.decode('utf-8'))

                video_id = data.get('video_id', '').strip()
                # label / channel_id are each optional in the request. A field that
                # is ABSENT is left unchanged; a field that is present but blank
                # clears it. (Editing only the label must not wipe the channel ID,
                # and vice versa.)
                has_label_field = 'label' in data
                has_channel_field = 'channel_id' in data
                channel_id = (data.get('channel_id') or '').strip()

                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()

                if not video_id:
                    self.wfile.write(json.dumps({"message": "Video ID is required!"}).encode("utf-8"))
                    return

                if channel_id and not thememasterchat_manual_channel_patch.is_valid_channel_id(channel_id):
                    self.wfile.write(json.dumps({
                        "message": "That is not a valid channel ID. It should start with UC and be 24 characters long. Nothing was saved."
                    }).encode("utf-8"))
                    return

                with _streams_edit_lock:
                    streams = load_streams()
                    existing = streams.get(video_id)
                    if not isinstance(existing, dict):
                        existing = {}
                    old_channel_id = existing.get('channel_id', '')

                    label = data.get('label', '').strip() if has_label_field else existing.get('label', '')
                    record = dict(existing)  # keep any other saved fields
                    record.pop('auto', None)    # v0.3.2.0: a stream saved/edited by hand here is a manual entry; the monitor never touches it
                    record.pop('source', None)
                    record['label'] = label
                    if has_channel_field:
                        if channel_id:
                            record['channel_id'] = channel_id
                        else:
                            record.pop('channel_id', None)
                    streams[video_id] = record
                    save_streams(streams)
                if has_channel_field and channel_id:
                    ensure_channel_saved(channel_id)  # so it shows up in the Select Channel dropdown

                # Keep the ThemeMasterChat patch's last-resort lookup in sync with what was saved.
                thememasterchat_manual_channel_patch.set_manual_channel_id(video_id, record.get('channel_id'))

                channel_changed = has_channel_field and channel_id != old_channel_id
                old_label = existing.get('label', '')
                label_changed = has_label_field and label != old_label
                if is_stream_running(video_id):
                    # Already listening: never go through start_stream_listener (its "duplicate start" log
                    # is misleading for an edit). Just push the new label to the running thread.
                    started = False
                    if label_changed:
                        set_stream_label(video_id, label or video_id)
                        add_log(f"Renamed '{old_label or video_id}' → '{label or video_id}' ({video_id})")
                else:
                    started = start_stream_listener(video_id, label or video_id)
                if started:
                    self.wfile.write(json.dumps({
                        "message": f"Started listening to '{label or video_id}'! Check /logs to confirm connection."
                    }).encode("utf-8"))
                elif channel_changed and channel_id:
                    # Already running (likely in API-fallback mode) — ask it to retry ThemeMasterChat now
                    # instead of waiting for the next scheduled retry.
                    request_thememasterchat_retry(video_id)
                    self.wfile.write(json.dumps({
                        "message": f"Channel ID saved for '{label or video_id}'. Retrying ThemeMasterChat now — check /logs."
                    }).encode("utf-8"))
                elif channel_changed:
                    self.wfile.write(json.dumps({
                        "message": f"Channel ID removed for '{label or video_id}'."
                    }).encode("utf-8"))
                elif label_changed:
                    self.wfile.write(json.dumps({
                        "message": f"Label updated to '{label or video_id}'."
                    }).encode("utf-8"))
                else:
                    self.wfile.write(json.dumps({
                        "message": "Already listening to this video ID — saved, no duplicate listener started."
                    }).encode("utf-8"))

            elif self.command == "DELETE":
                video_id = self.path.split('/')[-1]

                with _streams_edit_lock:
                    streams = load_streams()
                    if video_id in streams:
                        del streams[video_id]
                        save_streams(streams)

                stop_stream_listener(video_id)
                thememasterchat_manual_channel_patch.set_manual_channel_id(video_id, None)
                _clear_thememasterchat_retry_request(video_id)

                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps({
                    "message": f"Stopped and removed {video_id}."
                }).encode("utf-8"))

        elif self.path == "/api/moderation/blocklist-category" and self.command == "POST":
            content_length = int(self.headers.get('Content-Length', 0))
            body = json.loads(self.rfile.read(content_length).decode('utf-8'))
            action = body.get("action", "")

            config = load_moderation()
            config.setdefault("blocklist_categories", {})

            if action == "create":
                import uuid
                new_id = uuid.uuid4().hex[:8]
                config["blocklist_categories"][new_id] = {
                    "name": "New blocklist",
                    "words": [],
                    "timeout_seconds": DEFAULT_TIMEOUT_SECONDS,
                    "timeout_message": DEFAULT_BLOCKLIST_TIMEOUT_MESSAGE,
                    "warning_message": DEFAULT_BLOCKLIST_WARNING_MESSAGE,
                    "exceptions": [],
                }
                save_moderation(config)
                message = "New blocklist category created."

            elif action == "update":
                category_id = body.get("category_id", "")
                if category_id not in config["blocklist_categories"]:
                    self.send_response(404)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(json.dumps({"message": "Category not found."}).encode("utf-8"))
                    return
                config["blocklist_categories"][category_id] = {
                    "name": body.get("name", "Untitled"),
                    "words": body.get("words", []),
                    "timeout_seconds": int(body.get("timeout_seconds", DEFAULT_TIMEOUT_SECONDS)),
                    "timeout_message": body.get("timeout_message", DEFAULT_BLOCKLIST_TIMEOUT_MESSAGE),
                    "warning_message": body.get("warning_message", body.get("reminder_message", DEFAULT_BLOCKLIST_WARNING_MESSAGE)),
                    # v0.3.3.0: the form never carries the exception list, so keep the saved one.
                    "exceptions": list(config["blocklist_categories"][category_id].get("exceptions") or []),
                }
                save_moderation(config)
                message = f"Blocklist category '{config['blocklist_categories'][category_id]['name']}' saved."

            elif action == "delete":
                category_id = body.get("category_id", "")
                config["blocklist_categories"].pop(category_id, None)
                save_moderation(config)
                message = "Blocklist category deleted."

            else:
                self.send_response(400)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps({"message": "Unknown action."}).encode("utf-8"))
                return

            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"message": message}).encode("utf-8"))

        elif self.path == "/api/moderation/exceptions" and self.command == "POST":
            # v0.3.3.0: creator channels (from the Channels tab) whose streams skip one blocklist
            # category, or the All-Streams spam check. Sudo-guarded by the default-deny in do_GET.
            content_length = min(int(self.headers.get('Content-Length', 0)), 65536)
            body = json.loads(self.rfile.read(content_length).decode('utf-8'))
            scope = str(body.get("scope", ""))
            raw_channels = body.get("channels", [])
            if not isinstance(raw_channels, list):
                self._send_json(400, {"message": "channels must be a list."})
                return
            channel_ids = []
            for raw_id in raw_channels:
                cid = str(raw_id).strip()
                if thememasterchat_manual_channel_patch.is_valid_channel_id(cid) and cid not in channel_ids:
                    channel_ids.append(cid)
            channel_ids = channel_ids[:500]

            config = load_moderation()
            if scope == "all_streams":
                config.setdefault("all_streams", _default_stream_moderation())["exceptions"] = channel_ids
                label = "All-Streams spam"
            elif scope in config.get("blocklist_categories", {}):
                config["blocklist_categories"][scope]["exceptions"] = channel_ids
                label = f"blocklist category '{config['blocklist_categories'][scope].get('name', 'Untitled')}'"
            else:
                self._send_json(404, {"message": "Category not found."})
                return
            save_moderation(config)
            self._send_json(200, {"message": f"Exceptions saved for {label}: {len(channel_ids)} channel(s)."})

        elif self.path == "/api/moderation/all-streams" and self.command == "POST":
            content_length = int(self.headers.get('Content-Length', 0))
            body = json.loads(self.rfile.read(content_length).decode('utf-8'))

            config = load_moderation()
            existing = config.get("all_streams", _default_stream_moderation())
            config["all_streams"] = {
                "exceptions": list(existing.get("exceptions") or []),   # v0.3.3.0: kept across saves
                "enabled": bool(body.get("enabled", False)),
                "spam_threshold": int(body.get("spam_threshold", DEFAULT_SPAM_THRESHOLD)),
                "timeout_seconds": int(body.get("timeout_seconds", DEFAULT_TIMEOUT_SECONDS)),
                "timeout_message": body.get("timeout_message", DEFAULT_TIMEOUT_MESSAGE),
                "warning_message": body.get("warning_message", body.get("reminder_message", DEFAULT_WARNING_MESSAGE)),
            }
            save_moderation(config)

            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({
                "message": "All-streams moderation settings saved."
            }).encode("utf-8"))

        elif self.path == "/api/moderation/stream" and self.command == "POST":
            content_length = int(self.headers.get('Content-Length', 0))
            body = json.loads(self.rfile.read(content_length).decode('utf-8'))

            video_id = body.get("video_id", "").strip()
            if not video_id:
                self.send_response(400)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps({"message": "video_id is required."}).encode("utf-8"))
                return

            config = load_moderation()
            # v0.3.7.1: a per-stream override only changes the threshold and the timeout length.
            # The warning/timeout messages always come from the All-Streams settings.
            config.setdefault("streams", {})[video_id] = {
                "enabled": bool(body.get("enabled", False)),
                "spam_threshold": int(body.get("spam_threshold", DEFAULT_SPAM_THRESHOLD)),
                "timeout_seconds": int(body.get("timeout_seconds", DEFAULT_TIMEOUT_SECONDS)),
            }
            save_moderation(config)

            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({
                "message": f"Moderation settings saved for {video_id}."
            }).encode("utf-8"))

        else:
            self._handle_unmatched(route)

    def do_HEAD(self):
        self.send_response(200)
        self.end_headers()

    def do_POST(self):
        self.do_GET()

    def do_DELETE(self):
        self.do_GET()


def start_health_check_server():
    port = int(os.getenv("SERVER_PORT", 10000))
    server = ThreadingHTTPServer(('0.0.0.0', port), HealthCheckHandler)
    server.daemon_threads = True
    server.serve_forever()

# -----------------------------------------------

# 1. Main Project YouTube Client (Used for sending replies) — required
credentials_main = Authorize('client_secret.json', 'token.json', token_env='TOKEN')
youtube_main = build('youtube', 'v3', credentials=credentials_main)

# 2. Backup 1 Project YouTube Client (First fallback reader) — optional.
# If backup_client_secret.json / backup_token.json / TOKEN_BACKUP are all
# missing, credentials_backup1 is None and youtube_backup1 stays None too —
# the bot runs fine without it, just without this fallback layer.
credentials_backup1 = Authorize('backup_client_secret.json', 'backup_token.json', token_env='TOKEN_BACKUP', optional=True)
youtube_backup1 = build('youtube', 'v3', credentials=credentials_backup1) if credentials_backup1 else None

# 3. Backup 2 Project YouTube Client (Second fallback reader) — optional, same as above.
credentials_backup2 = Authorize('backup2_client_secret.json', 'backup2_token.json', token_env='TOKEN_BACKUP2', optional=True)
youtube_backup2 = build('youtube', 'v3', credentials=credentials_backup2) if credentials_backup2 else None

if not youtube_backup1 and not youtube_backup2:
    add_log("No backup credentials configured. API fallback will use the Main project (shares quota with replies).")
elif not youtube_backup2:
    add_log("Backup 2 not configured. API fallback order: Backup 1 -> Main (last resort).")
elif not youtube_backup1:
    add_log("Backup 1 not configured. API fallback order: Backup 2 -> Main (last resort).")
else:
    add_log("API fallback order: Backup 1 -> Backup 2 -> Main (last resort).")


# --- Quota failover: Main -> Backup 1 -> Backup 2 -> wait for 00:00 PT ---
# YouTube quota is per Google Cloud project (not per stream), so the
# exhausted-state is shared across every stream thread. Once a client hits
# quotaExceeded it is skipped by everyone until the next 00:00 PT reset.
# NOTE: Backup tokens must be authorized with the same bot account
# so replies/timeouts come from the bot's own channel.
class AllQuotasExhausted(Exception):
    """Raised when Main, Backup 1 and Backup 2 have all hit their daily quota."""
    def __init__(self, wait_seconds, utc_offset_label):
        self.wait_seconds = wait_seconds
        self.utc_offset_label = utc_offset_label
        super().__init__(
            f"All API quotas exhausted. Next reset at 00:00 PT ({utc_offset_label} UTC)."
        )


_api_clients = [
    (name, client) for name, client in (
        ("Main", youtube_main),
        ("Backup 1", youtube_backup1),
        ("Backup 2", youtube_backup2),
    ) if client is not None
]
_quota_exhausted_until = {}  # client name -> datetime (PT) when quota resets
_quota_lock = threading.Lock()
_PT_ZONE = ZoneInfo("America/Los_Angeles")


def _next_midnight_pt():
    now_pt = datetime.now(_PT_ZONE)
    return (now_pt + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)


# --- Quota usage ledger (v0.3.6.0) ---------------------------------------
# Counts the units this bot spends per Google Cloud project (Main / Backup 1 / Backup 2)
# so the dashboard can show progress bars. Two buckets per project:
#   "general" = the 10,000-unit daily pool, "search" = the separate search.list allowance.
# Stored in quota_usage.json (LOCAL ONLY: never pushed to GitHub). The counts are
# ESTIMATES made from known per-call costs; Google Cloud Console is always the truth.
# Catch-up: edit the numbers in quota_usage.json while the bot runs; the file is
# re-read within a couple of seconds when its modified time changes (your edit wins over
# increments that were not saved yet). The "day" value is the Pacific Time date; if it is
# not today's PT date the counters reset to 0.
QUOTA_USAGE_FILE = os.getenv("QUOTA_USAGE_FILE", "quota_usage.json")
QUOTA_GENERAL_LIMIT = 10000        # units per project per day (search.list has its own 100-call bucket)
QUOTA_WARN_PERCENT = 80            # bar turns orange ABOVE this
QUOTA_CRITICAL_PERCENT = 95        # bar turns red ABOVE this
QUOTA_FLUSH_SECONDS = 10           # how often changed counters are written to disk
QUOTA_WATCH_SECONDS = 2            # how often the file is checked for a manual edit

# Cost in units of each call the bot makes (search.list is 1 call in its own bucket).
QUOTA_COST_VIDEOS_LIST = 1
QUOTA_COST_CHANNELS_LIST = 1
QUOTA_COST_CHAT_LIST = 5           # liveChatMessages.list
QUOTA_COST_CHAT_INSERT = 20        # liveChatMessages.insert (a bot reply)
QUOTA_COST_BAN_INSERT = 200        # liveChatBans.insert (a timeout)

_quota_usage_lock = threading.Lock()
_quota_usage = {"day": "", "projects": {}}
_quota_dirty = False
_quota_last_write = 0.0
_quota_seen_mtime = None
_quota_alerted = set()
_quota_watch_started = False


def _quota_today():
    return datetime.now(_PT_ZONE).strftime("%Y-%m-%d")


def _quota_limit(bucket):
    return QUOTA_GENERAL_LIMIT if bucket == "general" else SEARCH_DEFAULT_DAILY_CALLS


def _quota_roll_day_locked():
    """Reset every counter when the Pacific Time date changes (00:00 PT). Caller holds the lock."""
    global _quota_dirty
    today = _quota_today()
    if _quota_usage.get("day") != today:
        _quota_usage["day"] = today
        _quota_usage["projects"] = {}
        _quota_alerted.clear()
        _quota_dirty = True


def _quota_project_locked(project):
    _quota_roll_day_locked()
    proj = _quota_usage["projects"].setdefault(project, {"general": 0, "search": 0})
    proj.setdefault("general", 0)
    proj.setdefault("search", 0)
    return proj


def _quota_level(percent):
    if percent > QUOTA_CRITICAL_PERCENT:
        return "crit"
    if percent > QUOTA_WARN_PERCENT:
        return "warn"
    return "ok"


def _quota_alert_locked(project, bucket, used):
    """One log line per day when a bar first turns orange / red. Returns the text or None."""
    level = _quota_level(used * 100.0 / _quota_limit(bucket))
    if level == "ok" or (project, bucket, level) in _quota_alerted:
        return None
    _quota_alerted.add((project, bucket, level))
    label = "search" if bucket == "search" else "general"
    return f"Quota meter: {project} {label} quota is {'above 95%' if level == 'crit' else 'above 80%'} ({used}/{_quota_limit(bucket)})."


def quota_add(project, bucket="general", units=1):
    """Add units to a project's bucket and return its new total for today."""
    global _quota_dirty
    with _quota_usage_lock:
        proj = _quota_project_locked(project)
        proj[bucket] += max(0, int(units))
        count = proj[bucket]
        _quota_dirty = True
        message = _quota_alert_locked(project, bucket, count)
    if message:
        add_log(message)
    return count


def quota_get(project, bucket="general"):
    with _quota_usage_lock:
        return _quota_project_locked(project)[bucket]


def quota_snap_to_limit(project, bucket="general"):
    """Google really answered quotaExceeded: the bucket is full, whatever our estimate said."""
    global _quota_dirty
    with _quota_usage_lock:
        proj = _quota_project_locked(project)
        limit = _quota_limit(bucket)
        if proj[bucket] < limit:
            proj[bucket] = limit
            _quota_dirty = True


def _quota_read_file_locked():
    """Load quota_usage.json into memory. True if a usable file was read. Caller holds the lock."""
    global _quota_seen_mtime
    try:
        mtime = os.stat(QUOTA_USAGE_FILE).st_mtime_ns
    except OSError:
        return False
    _quota_seen_mtime = mtime
    try:
        with open(QUOTA_USAGE_FILE, encoding="utf-8") as f:
            raw = json.load(f)
        projects = {}
        for name, values in (raw.get("projects") or {}).items():
            if not isinstance(values, dict):
                continue
            entry = {}
            for bucket in ("general", "search"):
                try:
                    entry[bucket] = max(0, int(values.get(bucket, 0)))
                except (TypeError, ValueError):
                    entry[bucket] = 0
            projects[str(name)] = entry
        _quota_usage["day"] = str(raw.get("day", ""))
        _quota_usage["projects"] = projects
    except Exception as e:
        add_log(f"Could not read {QUOTA_USAGE_FILE} ({e}); keeping the counts already in memory.")
        return False
    _quota_roll_day_locked()
    return True


def _quota_write_locked():
    global _quota_dirty, _quota_last_write, _quota_seen_mtime
    tmp_path = QUOTA_USAGE_FILE + ".tmp"
    try:
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump({"day": _quota_usage["day"], "projects": _quota_usage["projects"]}, f, indent=2)
        os.replace(tmp_path, QUOTA_USAGE_FILE)     # atomic: a crash can never leave a half-written file
        _quota_seen_mtime = os.stat(QUOTA_USAGE_FILE).st_mtime_ns
        _quota_dirty = False
        _quota_last_write = time.time()
    except Exception as e:
        add_log(f"Error saving {QUOTA_USAGE_FILE}: {e}")   # stays dirty, so the next pass retries


def quota_flush():
    with _quota_usage_lock:
        if _quota_dirty:
            _quota_write_locked()


def _quota_sync_exhausted():
    """A bucket already at its limit (after a restart or a manual edit) is skipped by the failover right away."""
    for name, _ in _api_clients:
        for bucket in ("general", "search"):
            if quota_get(name, bucket) >= _quota_limit(bucket) and _mark_quota_exhausted(name, bucket):
                add_log(f"Quota meter: {name} {bucket} bucket is full for today; skipping it until 00:00 PT.")


def _quota_watch_loop():
    global _quota_dirty
    while True:
        time.sleep(QUOTA_WATCH_SECONDS)
        try:
            reloaded = False
            with _quota_usage_lock:
                try:
                    mtime = os.stat(QUOTA_USAGE_FILE).st_mtime_ns
                except OSError:
                    mtime = None
                if mtime is not None and mtime != _quota_seen_mtime:
                    if _quota_read_file_locked():
                        _quota_dirty = False       # a manual edit wins over unsaved increments
                        reloaded = True
                else:
                    _quota_roll_day_locked()
                    if _quota_dirty and time.time() - _quota_last_write >= QUOTA_FLUSH_SECONDS:
                        _quota_write_locked()
            if reloaded:
                add_log(f"{QUOTA_USAGE_FILE} changed on disk; quota counts reloaded.")
                _quota_sync_exhausted()
        except Exception as e:
            add_log(f"Quota meter watcher error: {e}")


def quota_start():
    """Load today's counts and start the background saver / file watcher (called once from main())."""
    global _quota_watch_started, _quota_dirty
    with _quota_usage_lock:
        loaded = _quota_read_file_locked()
        _quota_roll_day_locked()
        if not loaded:
            _quota_dirty = True
            _quota_write_locked()
    _quota_sync_exhausted()
    if not _quota_watch_started:
        _quota_watch_started = True
        threading.Thread(target=_quota_watch_loop, daemon=True, name="quota-watch").start()
        atexit.register(quota_flush)
    add_log(f"Quota meter ready ({QUOTA_USAGE_FILE}, local only).")


def quota_snapshot():
    """Rows for the dashboard: one general + one search bar per configured project."""
    rows = []
    with _quota_usage_lock:
        _quota_roll_day_locked()
        day = _quota_usage["day"]
        for name, _ in _api_clients:
            proj = _quota_usage["projects"].get(name, {})
            for bucket, title in (("general", "Queries per Day"), ("search", "Search Queries per Day")):
                used = int(proj.get(bucket, 0))
                limit = _quota_limit(bucket)
                percent = used * 100.0 / limit
                rows.append({
                    "project": name, "bucket": bucket, "label": f"{name} {title}",
                    "used": used, "limit": limit,
                    "percent": round(percent, 1), "level": _quota_level(percent),
                })
    reset_pt = _next_midnight_pt()
    return {
        "day": day, "rows": rows,
        "reset_at": int(reset_pt.timestamp()),
        "reset_utc": reset_pt.astimezone(ZoneInfo("UTC")).strftime("%H:%M") + " UTC",
    }


# --- Update check (v0.3.7.0) ----------------------------------------------
# Reads a small version.json from the bot's GitHub repo at startup and about once a day, and
# tells the owner when a newer version exists (one log line + a banner on the dashboard Home
# page). It only INFORMS: nothing is downloaded or run. Turn it off with UPDATE_CHECK=0, or
# point UPDATE_CHECK_URL at your own fork's version.json. The file is treated as untrusted:
# only a plain version number, a short plain-text note and a github.com link are ever used.
UPDATE_CHECK_ENABLED = os.getenv("UPDATE_CHECK", "1").strip().lower() not in ("0", "false", "no", "off")
UPDATE_CHECK_URL = (os.getenv("UPDATE_CHECK_URL") or
                    "https://raw.githubusercontent.com/ThemeMasterOS/YouTube_Livestream_Chatbot/main/version.json").strip()
UPDATE_CHECK_INTERVAL_SECONDS = 24 * 60 * 60
UPDATE_REPO_URL = "https://github.com/ThemeMasterOS/YouTube_Livestream_Chatbot"

_update_lock = threading.Lock()
_update_info = None            # {"version", "released", "notes", "url"} while a newer version exists
_update_logged_version = None
_update_error_logged = False


def _parse_version(text):
    """'0.3.7.0' -> (0, 3, 7, 0). None if it isn't a plain dotted number (2-4 parts)."""
    text = str(text).strip().lstrip("vV")
    if not re.fullmatch(r"\d{1,4}(\.\d{1,4}){1,3}", text):
        return None
    parts = [int(p) for p in text.split(".")]
    return tuple(parts + [0] * (4 - len(parts)))


def _clean_update_text(value, limit):
    text = "".join(ch for ch in str(value or "") if ch.isprintable()).strip()
    return text[:limit]


def check_for_update_once():
    """One check. Never raises: any problem is logged once and the bot carries on."""
    global _update_info, _update_logged_version, _update_error_logged
    try:
        req = urllib.request.Request(UPDATE_CHECK_URL, headers={"User-Agent": "Mozilla/5.0"})
        if not UPDATE_CHECK_URL.lower().startswith("https://"):
            raise ValueError("UPDATE_CHECK_URL must start with https://")
        with urllib.request.urlopen(req, timeout=8) as response:
            if not str(response.geturl()).lower().startswith("https://"):   # a redirect must stay on https too
                raise ValueError("the update address redirected to a non-https page")
            raw = response.read(20000).decode("utf-8", errors="replace")
        data = json.loads(raw)
        latest = _parse_version(data.get("version"))
        current = _parse_version(BOT_VERSION)
        if latest is None or current is None:
            raise ValueError("version.json has no valid \"version\" value")
        _update_error_logged = False
        if latest > current:
            url = str(data.get("url") or "")
            if not url.startswith("https://github.com/"):
                url = UPDATE_REPO_URL
            info = {
                "version": _clean_update_text(data.get("version"), 20).lstrip("vV"),
                "released": _clean_update_text(data.get("released"), 20),
                "notes": _clean_update_text(data.get("notes"), 200),
                "url": url,
            }
            with _update_lock:
                _update_info = info
            if _update_logged_version != info["version"]:
                _update_logged_version = info["version"]
                add_log(f"Update available: v{info['version']} (you are running v{BOT_VERSION}). {url}")
        else:
            with _update_lock:
                _update_info = None
    except Exception as e:
        if not _update_error_logged:
            _update_error_logged = True
            add_log(f"Update check skipped ({e}).")


def _update_check_loop():
    while True:
        check_for_update_once()
        time.sleep(UPDATE_CHECK_INTERVAL_SECONDS)


def update_check_start():
    """Called once from main(). Runs in a background thread so startup is never delayed."""
    if not UPDATE_CHECK_ENABLED:
        add_log("Update check is off (UPDATE_CHECK=0).")
        return
    if not UPDATE_CHECK_URL.lower().startswith("https://"):
        add_log("Update check skipped: UPDATE_CHECK_URL must start with https://")
        return
    threading.Thread(target=_update_check_loop, daemon=True, name="update-check").start()


def update_info_for_boot():
    with _update_lock:
        return dict(_update_info) if _update_info else None


def is_quota_exceeded_error(e):
    return (
        isinstance(e, HttpError)
        and getattr(getattr(e, 'resp', None), 'status', None) == 403
        and "quotaExceeded" in str(e)
    )


def call_with_quota_failover(make_request, purpose="API call", bucket="general", units=1):
    """
    Runs make_request(youtube_client) against Main, then Backup 1, then
    Backup 2, moving on only when a client reports quotaExceeded. Any other
    error is re-raised immediately. If every client is exhausted, raises
    AllQuotasExhausted (carrying the seconds until 00:00 PT).

    v0.3.2.0: bucket="search" is for search.list, which Google counts in its own
    per-project daily bucket (100 calls). Its exhaustion is tracked separately
    ("<name>:search"), so a used-up search bucket never marks the project's
    normal 10,000-unit bucket (videos.list, live chat, replies) as exhausted.
    Every other caller keeps the default bucket="general" and the old behaviour.

    v0.3.6.0: units = what the call costs; it is added to the project that served it
    (the quota meter). units=0 means the caller counts the call itself.
    """
    for name, client in _api_clients:
        key = name if bucket == "general" else f"{name}:{bucket}"
        with _quota_lock:
            reset_at = _quota_exhausted_until.get(key)
            if reset_at is not None and datetime.now(_PT_ZONE) >= reset_at:
                del _quota_exhausted_until[key]
                reset_at = None
                add_log(f"Quota reset reached — {name} API ({bucket} bucket) is available again.")
            if reset_at is not None:
                continue  # Still exhausted, skip to the next client

        try:
            result = make_request(client)
        except HttpError as e:
            if not is_quota_exceeded_error(e):
                if units > 0:
                    quota_add(name, bucket, 1)   # v0.3.6.0: a failed request still costs at least 1 point
                raise
            quota_snap_to_limit(name, bucket)    # Google says it is full, so the meter shows full
            with _quota_lock:
                newly_marked = key not in _quota_exhausted_until
                _quota_exhausted_until[key] = _next_midnight_pt()
            if newly_marked:
                add_log(f"{name} {bucket} quota exceeded during {purpose}. Switching to next available API client...")
            continue
        quota_add(name, bucket, units)           # v0.3.6.0: count the units this call spent
        return result

    wait_seconds, utc_offset_label = seconds_until_next_midnight_pt()
    raise AllQuotasExhausted(wait_seconds, utc_offset_label)


# --- API fallback reader chain: Backup 1 -> Backup 2 -> Main (last resort) ---
# Uses the same shared _quota_exhausted_until table as call_with_quota_failover,
# so a client one listener finds exhausted is skipped by every other listener
# AND by the reply-sending path. Main is always available (it is required at
# startup), so API fallback works even when no backup project is configured.
def reader_chain():
    return [c for c in (youtube_backup1, youtube_backup2, youtube_main) if c is not None]


def _client_name(client):
    for name, c in _api_clients:
        if c is client:
            return name
    return "API"


def _quota_note_reader_error(client, e):
    """v0.3.6.0: meter bookkeeping for a failed direct liveChatMessages.list call."""
    name = _client_name(client)
    if is_quota_exceeded_error(e):
        quota_snap_to_limit(name, "general")
    else:
        quota_add(name, "general", 1)


def _quota_is_exhausted(name):
    with _quota_lock:
        reset_at = _quota_exhausted_until.get(name)
        if reset_at is not None and datetime.now(_PT_ZONE) >= reset_at:
            del _quota_exhausted_until[name]
            add_log(f"Quota reset reached — {name} API is available again.")
            return False
        return reset_at is not None


def _mark_quota_exhausted(name, bucket="general"):
    """Mark a client (or one of its buckets) exhausted until 00:00 PT.

    bucket="search" is tracked as "<name>:search", exactly like
    call_with_quota_failover() does, so marking it never disables the project's
    10,000-unit general bucket. Returns True if newly marked.
    """
    key = name if bucket == "general" else f"{name}:{bucket}"
    with _quota_lock:
        newly_marked = key not in _quota_exhausted_until
        _quota_exhausted_until[key] = _next_midnight_pt()
    return newly_marked


def pick_reader():
    """First client in the reader chain that still has quota, or None if all are exhausted."""
    for client in reader_chain():
        if not _quota_is_exhausted(_client_name(client)):
            return client
    return None


# v0.2.8.2: takes stream_name so the log line says which stream connected.
def getLiveChatId(LIVE_STREAM_ID, stream_name="?", generation=None):
    response = call_with_quota_failover(
        lambda yt: yt.videos().list(
            part="liveStreamingDetails",
            id=LIVE_STREAM_ID,
        ).execute(),
        purpose="getLiveChatId",
    )

    items = response.get('items', [])
    if not items:
        raise Exception(f"Live stream with ID '{LIVE_STREAM_ID}' not found.")

    live_details = items[0].get('liveStreamingDetails', {})
    liveChatId = live_details.get('activeLiveChatId')

    if not liveChatId:
        raise Exception(f"No active live chat found for stream '{LIVE_STREAM_ID}'. Make sure the stream is live!")

    # v0.3.3.2: remember the mapping so Remove can drop the liveChatId-keyed
    # mod-status cache entry. Skip it if this listener was removed meanwhile.
    with _stream_lock:
        if generation is None or _stream_generations.get(LIVE_STREAM_ID) == generation:
            _stream_live_chat_ids[LIVE_STREAM_ID] = liveChatId

    add_log(f"Connected to Live Chat ID in '{stream_name}': {liveChatId}")
    return liveChatId


# --- v0.3.4.1: one-shot live-chat probe -----------------------------------------
# ThemeMasterChat can stop with NoContents (an empty chat stream) or keep dying right
# after a restore even though the chat is still readable. One liveChatMessages.list call
# answers that: success means the chat is live (restore ThemeMasterChat), a "chat is gone"
# error means the stream ended, and anything else is "unknown" and never stops a listener.
PROBE_LIVE = "live"
PROBE_ENDED = "ended"
PROBE_UNKNOWN = "unknown"
PROBE_QUOTA = "quota"


def probe_live_chat_once(live_chat_id):
    """
    v0.3.4.1: ONE liveChatMessages.list call (5 quota units, no page token, no
    polling) asking YouTube whether the live chat can still be read.

    Clients are tried in the API-fallback order (Backup 1 -> Backup 2 -> Main) and
    clients that are out of quota are skipped. maxResults is deliberately not set:
    YouTube only accepts 200-2000 there, and the quota cost is the same.

    Returns (status, detail):
      * PROBE_LIVE    - the call succeeded (detail = client name).
      * PROBE_ENDED   - YouTube says the chat is gone: liveChatEnded, liveChatDisabled
                        or liveChatNotFound (detail = readable reason).
      * PROBE_QUOTA   - every API client is out of quota.
      * PROBE_UNKNOWN - anything else (5xx, network error, other 404, malformed response).
    Only PROBE_ENDED may ever stop a listener.
    """
    for client in reader_chain():
        name = _client_name(client)
        if _quota_is_exhausted(name):
            continue
        try:
            response = client.liveChatMessages().list(
                liveChatId=live_chat_id,
                part="snippet",
            ).execute()
            quota_add(name, "general", QUOTA_COST_CHAT_LIST)
        except HttpError as e:
            _quota_note_reader_error(client, e)
            if is_quota_exceeded_error(e):
                if _mark_quota_exhausted(name):
                    add_log(f"{name} quota exceeded during the live chat probe. Trying the next API client...")
                continue
            gone = chat_gone_description(e)
            if gone:
                return PROBE_ENDED, gone
            return PROBE_UNKNOWN, f"{name}: {e}"
        except Exception as e:
            return PROBE_UNKNOWN, f"{name}: {e}"
        if not isinstance(response, dict):
            return PROBE_UNKNOWN, f"{name}: malformed response"
        return PROBE_LIVE, name
    return PROBE_QUOTA, "all API clients are out of quota"


def sendReplyToLiveChat(liveChatId, message, stream_name="?"):
    """
    Sends a live chat message (20 units). Uses the Main project first and fails over
    to Backup 1 / Backup 2 when a project's quota runs out (all three are the same
    bot account, so the message always comes from the bot's own channel). YouTube's
    response to this insert() call includes authorDetails for the bot's
    own post — including isChatModerator/isChatOwner — so every successful
    send doubles as a free, always-current mod-status check. This avoids
    liveChatModerators().list(), which requires the calling account to BE
    the channel owner and always 403s for a separate bot account, even
    when that bot genuinely has moderator status.
    """
    try:
        reply = call_with_quota_failover(
            lambda yt: yt.liveChatMessages().insert(
                part="snippet,authorDetails",
                body={
                    "snippet": {
                        "liveChatId": liveChatId,
                        "type": "textMessageEvent",
                        "textMessageDetails": {
                            "messageText": message,
                        }
                    }
                }
            ).execute(),
            purpose="sendReply",
            units=QUOTA_COST_CHAT_INSERT,
        )
        add_log(f"Bot replied in '{stream_name}': {message}")

        author_details = reply.get("authorDetails", {})
        is_mod = bool(author_details.get("isChatModerator") or author_details.get("isChatOwner"))
        with _mod_status_cache_lock:
            _mod_status_cache[liveChatId] = is_mod
        return True
    except AllQuotasExhausted as e:
        add_log(f"All API quotas exhausted — dropped reply in '{stream_name}' (resets 00:00 PT, {e.utc_offset_label} UTC): {message}")
        return False
    except Exception as e:
        add_log(f"Failed to send message in '{stream_name}': {e}")
        return False


# --- Moderation: bot identity + moderator-status cache ---
# liveChatId -> bool. Populated as a side effect of sendReplyToLiveChat()
# reading its own message's authorDetails — NOT via a separate API call,
# since liveChatModerators().list() requires the caller to be the channel
# owner and will 403 for a bot account regardless of its real mod status.
_mod_status_cache = {}
_mod_status_cache_lock = threading.Lock()


def is_bot_moderator(liveChatId):
    """
    Returns True/False if we already know (from a prior sendReplyToLiveChat
    call on this liveChatId), or None if unknown yet — e.g. the bot hasn't
    sent anything here yet this session. Callers should treat None as
    "attempt the action and let its own success/failure decide", not as
    "assume not a mod".
    """
    with _mod_status_cache_lock:
        return _mod_status_cache.get(liveChatId)


_NON_PERMISSION_403_REASONS = {
    "ratelimitexceeded", "userratelimitexceeded", "quotaexceeded", "dailylimitexceeded",
    "livechatended", "livechatdisabled", "livechatnotfound",
}


def _http_error_reasons(e):
    """v0.3.6.0: lower-cased error reasons from a googleapiclient HttpError (empty set if none can be read)."""
    reasons = set()
    try:
        details = getattr(e, "error_details", None)
        if isinstance(details, list):
            for d in details:
                if isinstance(d, dict) and d.get("reason"):
                    reasons.add(str(d["reason"]).lower())
        if not reasons:
            body = json.loads(e.content.decode("utf-8", errors="replace"))
            for d in body.get("error", {}).get("errors", []):
                if d.get("reason"):
                    reasons.add(str(d["reason"]).lower())
    except Exception:
        pass
    return reasons


def timeoutUser(liveChatId, userChannelId, duration_seconds, stream_name="?"):
    """
    Times out a user from live chat for duration_seconds using
    liveChatBans().insert(). Returns (success: bool, permission_denied: bool).
    permission_denied is True specifically when the failure looks like the
    bot lacking moderator status (HTTP 403 insufficientPermissions/forbidden)
    — as opposed to some other failure (network error, invalid channel ID,
    etc.) — so callers can tell "not a mod" apart from "something else broke".
    """
    try:
        call_with_quota_failover(
            lambda yt: yt.liveChatBans().insert(
                part="snippet",
                body={
                    "snippet": {
                        "liveChatId": liveChatId,
                        "type": "temporary",
                        "banDurationSeconds": duration_seconds,
                        "bannedUserDetails": {
                            "channelId": userChannelId
                        }
                    }
                }
            ).execute(),
            purpose="timeoutUser",
            units=QUOTA_COST_BAN_INSERT,
        )
        add_log(f"Timed out user (channel {userChannelId}) in '{stream_name}' for {duration_seconds}s.")
        with _mod_status_cache_lock:
            _mod_status_cache[liveChatId] = True  # A successful ban proves mod status
        return True, False
    except HttpError as e:
        status = getattr(getattr(e, 'resp', None), 'status', None)
        try:
            reason = e.error_details if hasattr(e, 'error_details') else e.content.decode('utf-8', errors='replace')
        except Exception:
            reason = str(e) or repr(e)
        add_log(f"Failed to time out user in '{stream_name}': HTTP {status} — {reason}")

        # v0.3.6.0: only a real permission error means "not a moderator". A 403 can also be a
        # rate limit or an ended/disabled chat, which must not poison the mod-status cache.
        permission_denied = status == 403 and not (_http_error_reasons(e) & _NON_PERMISSION_403_REASONS)
        if permission_denied:
            with _mod_status_cache_lock:
                _mod_status_cache[liveChatId] = False
        return False, permission_denied
    except AllQuotasExhausted as e:
        add_log(f"All API quotas exhausted — could not time out user in '{stream_name}' (resets 00:00 PT, {e.utc_offset_label} UTC).")
        return False, False
    except Exception as e:
        add_log(f"Failed to time out user in '{stream_name}': {e}")
        return False, False


def format_duration(seconds):
    """Human-readable duration for use in {duration} message placeholders."""
    if seconds < 60:
        return f"{seconds} second(s)"
    minutes = seconds // 60
    remaining = seconds % 60
    if remaining == 0:
        return f"{minutes} minute(s)"
    return f"{minutes} minute(s) {remaining} second(s)"


# --- Moderation: per-stream, per-user tracking state ---
# _recent_messages[video_id][userChannelId] -> (last_message_text, repeat_count, streak_start_time)
# _offense_counts[video_id][userChannelId]  -> number of prior offenses (for escalation)
# _last_mod_request_time[video_id]  -> timestamp of the last "add me as mod"
#     message sent on this stream (per-stream cooldown, not once-ever).
# _last_mod_owner_warning_time[video_id] -> timestamp of the last warning
#     sent to a moderator/owner on this stream (per-stream cooldown).
# _recently_timed_out[video_id][userChannelId] -> timestamp of the last
#     successful timeout for this user on this stream. Messages that were
#     already queued up in the same sync_items()/API poll batch as the one
#     that triggered a timeout still get handed to run_moderation_check()
#     afterward — YouTube's ban hasn't silenced them yet from the bot's
#     point of view, just from the perspective of NEW messages arriving.
#     This buffer makes the bot itself skip anything from that user for a
#     short window right after a timeout, so a burst of messages sent all
#     at once can't cycle through warning->timeout->reset several times
#     in a single batch and fire multiple real liveChatBans() calls for
#     what was really only ever one spam burst.
_recent_messages = {}
_offense_counts = {}
_last_mod_request_time = {}
_last_mod_owner_warning_time = {}
_recently_timed_out = {}
_moderation_state_lock = threading.Lock()

MOD_MESSAGE_COOLDOWN_SECONDS = 10
POST_TIMEOUT_SKIP_SECONDS = 20  # Short buffer, not the real ban duration —
                                 # see _recently_timed_out note above for why.
MODERATION_PRUNE_EVERY_PASSES = 10       # main()'s keep-alive loop sleeps 60 s: sweep every 10th pass (10 minutes)
MODERATION_IDLE_GRACE_SECONDS = 60 * 60  # delete a video's moderation state after 60 minutes with no active listener

_moderation_idle_since = {}  # video_id -> first time the sweep saw it with no active listener


def prune_moderation_state(now=None):
    """
    Delete moderation state for video IDs that have had no active listener for
    MODERATION_IDLE_GRACE_SECONDS, so a long-running bot doesn't keep per-video
    tables forever.

    _moderation_state_lock is a plain (non-reentrant) Lock, so it is taken
    exactly once here and nothing called while it is held takes it again.
    No other code path holds it while taking active_streams_lock, so the two
    can be taken in this order safely: a listener that (re)starts while the
    sweep is running either was already counted as active or starts after the
    sweep finishes, and its offense counters are never reset. Returns the
    number of video IDs pruned.
    """
    if now is None:
        now = time.time()
    tables = (_recent_messages, _offense_counts, _recently_timed_out,
              _last_mod_owner_warning_time, _last_mod_request_time)
    pruned = 0
    with active_streams_lock:
        active = set(active_stream_ids)
        with _moderation_state_lock:
            video_ids = set()
            for table in tables:
                video_ids.update(table.keys())
            for video_id in active:
                _moderation_idle_since.pop(video_id, None)   # active again: restart the idle clock
            for video_id in video_ids:
                if video_id in active:
                    continue
                first_idle = _moderation_idle_since.get(video_id)
                if first_idle is None:
                    _moderation_idle_since[video_id] = now
                elif now - first_idle >= MODERATION_IDLE_GRACE_SECONDS:
                    for table in tables:
                        table.pop(video_id, None)
                    _moderation_idle_since.pop(video_id, None)
                    pruned += 1
    return pruned


def _clear_quiz_state(video_id):
    """Cancel and drop a stream's quiz state (safe when no quiz exists)."""
    with _quiz_lock:
        quiz = _active_quizzes.pop(video_id, None)
        if quiz is not None:
            try:
                quiz["timer"].cancel()   # no timeout reply into a chat nobody listens to
            except Exception:
                pass
        _quiz_last_answer.pop(video_id, None)
        _quiz_last_wrong_reply.pop(video_id, None)


def clear_stream_state(video_id):
    """
    v0.3.3.2: immediate cleanup when a stream is explicitly removed (Remove
    button, bulk delete, monitor delete). Natural stream ends intentionally
    keep their moderation tables for the 60-minute grace window handled by
    prune_moderation_state().
    """
    _forget_live_chat_id(video_id)
    with _moderation_state_lock:
        for table in (_recent_messages, _offense_counts, _recently_timed_out,
                      _last_mod_owner_warning_time, _last_mod_request_time):
            table.pop(video_id, None)
        _moderation_idle_since.pop(video_id, None)
    _clear_quiz_state(video_id)


def _send_mod_request(video_id, liveChatId, stream_name):
    """
    Sends MOD_REQUEST_MESSAGE, but at most once per MOD_MESSAGE_COOLDOWN_SECONDS
    per stream — so repeated violations while the bot still isn't a mod
    don't flood the chat, while still re-reminding periodically rather
    than staying silent forever after the first send.
    """
    now = time.time()
    with _moderation_state_lock:
        last_sent = _last_mod_request_time.get(video_id, 0)
        on_cooldown = (now - last_sent) < MOD_MESSAGE_COOLDOWN_SECONDS
        if not on_cooldown:
            _last_mod_request_time[video_id] = now

    if not on_cooldown:
        sendReplyToLiveChat(liveChatId, MOD_REQUEST_MESSAGE, stream_name=stream_name)


def _send_mod_owner_warning(video_id, liveChatId, stream_name, warning_msg):
    """
    Sends a warning to a moderator/owner who triggered a violation, at
    most once per MOD_MESSAGE_COOLDOWN_SECONDS per stream — same cooldown
    treatment as the mod-request message, so repeated mod/owner violations
    (or several different mods in quick succession) don't flood the chat.
    """
    now = time.time()
    with _moderation_state_lock:
        last_sent = _last_mod_owner_warning_time.get(video_id, 0)
        on_cooldown = (now - last_sent) < MOD_MESSAGE_COOLDOWN_SECONDS
        if not on_cooldown:
            _last_mod_owner_warning_time[video_id] = now

    if not on_cooldown:
        sendReplyToLiveChat(liveChatId, warning_msg, stream_name=stream_name)


def run_moderation_check(video_id, stream_name, liveChatId, userName, userChannelId, message_text, is_moderator, is_owner, recent_messages_unused=None):
    """
    Checks a single chat message against active moderation settings for
    this stream: spam-repeat (per-stream settings) and blocklist categories
    (global, independent of the per-stream enabled toggle). Applies the
    warning/timeout escalation using whichever violation type's own
    duration and message templates apply. Called on every chat message,
    not just bot commands.
    """
    # A batch of sync_items()/API-poll results can contain several messages
    # a user sent within the same second or two — all handed to this
    # function one after another, with no gap for YouTube's actual ban to
    # have taken effect yet. Without this check, that whole backlog could
    # cycle through warning -> timeout -> reset multiple times per batch,
    # firing several real liveChatBans() calls for one spam burst. Skip
    # anyone timed out in roughly the last POST_TIMEOUT_SKIP_SECONDS —
    # YouTube's own ban already silences them for the real duration; this
    # buffer only needs to cover the batch-processing gap, not the full ban.
    with _moderation_state_lock:
        last_timeout_at = _recently_timed_out.get(video_id, {}).get(userChannelId)
    if last_timeout_at is not None and (time.time() - last_timeout_at) < POST_TIMEOUT_SKIP_SECONDS:
        return

    config = load_moderation()
    lower_msg = message_text.strip().lower()

    # v0.3.3.0: the creator channel hosting this stream may be an exception.
    creator_channel_id = stream_channel_id(video_id)

    # --- Check blocklist categories first (global, always active) ---
    matched_category = check_blocklist_categories(config, lower_msg, creator_channel_id)

    # --- Check spam-repeat (only if this stream has spam detection enabled) ---
    spam_settings = get_stream_moderation_settings(config, video_id)
    if (spam_settings is not None and spam_settings is config.get("all_streams")
            and creator_channel_id and creator_channel_id in (spam_settings.get("exceptions") or ())):
        spam_settings = None   # exception list of the All-Streams settings: no spam detection for this creator channel
    is_spam = False
    if spam_settings is not None:
        # Messages starting with "!" are bot commands (!gamble, !coins, ...)
        # and are never treated as spam — people legitimately repeat them,
        # and the bot's own reply cooldown already rate-limits them. They
        # still go through the blocklist check above. Sending one also
        # breaks the user's repeat streak, since it's a different message
        # from whatever they sent before it.
        is_command_message = lower_msg.startswith("!")

        # v0.3.7.1: a streak only counts while ALL its repeats fall inside SPAM_WINDOW_SECONDS, measured
        # from its first message. An old "hi" no longer makes a "hi" an hour later the third in a row.
        now_ts = time.time()
        with _moderation_state_lock:
            stream_recent = _recent_messages.setdefault(video_id, {})
            last_text, repeat_count, streak_start = stream_recent.get(userChannelId, (None, 0, 0.0))

            if is_command_message:
                repeat_count = 0
                stream_recent[userChannelId] = (None, 0, now_ts)
            else:
                if lower_msg == last_text and now_ts - streak_start <= SPAM_WINDOW_SECONDS:
                    repeat_count += 1
                else:
                    repeat_count = 1
                    streak_start = now_ts
                stream_recent[userChannelId] = (lower_msg, repeat_count, streak_start)

        if not is_command_message:
            spam_threshold = spam_settings.get("spam_threshold", DEFAULT_SPAM_THRESHOLD)
            if repeat_count >= spam_threshold:
                is_spam = True

    if matched_category is None and not is_spam:
        return  # No violation of any kind

    # A blocklist hit takes priority over spam if both somehow matched at
    # once (e.g. someone spams a banned word) — its message/duration apply.
    if matched_category is not None:
        duration_seconds = matched_category.get("timeout_seconds", DEFAULT_TIMEOUT_SECONDS)
        timeout_template = matched_category.get("timeout_message", DEFAULT_BLOCKLIST_TIMEOUT_MESSAGE)
        warning_template = matched_category.get("warning_message", matched_category.get("reminder_message", DEFAULT_BLOCKLIST_WARNING_MESSAGE))
    else:
        duration_seconds = spam_settings.get("timeout_seconds", DEFAULT_TIMEOUT_SECONDS)
        # v0.3.7.1: the spam messages always come from the All-Streams settings (an override only changes
        # the threshold and timeout length). Old files that still say "reminder_message" are read too.
        all_cfg = config.get("all_streams") or {}
        timeout_template = all_cfg.get("timeout_message", DEFAULT_TIMEOUT_MESSAGE)
        warning_template = all_cfg.get("warning_message", all_cfg.get("reminder_message", DEFAULT_WARNING_MESSAGE))

    # --- Moderator/owner: warning only (cooldown-limited), never escalates to a real timeout ---
    if is_moderator or is_owner:
        warning_msg = warning_template.format(userName=userName)
        _send_mod_owner_warning(video_id, liveChatId, stream_name, warning_msg)
        return

    # --- Regular viewer: 1st offense = warning, 2nd offense = real timeout ---
    with _moderation_state_lock:
        stream_offenses = _offense_counts.setdefault(video_id, {})
        offense_count = stream_offenses.get(userChannelId, 0) + 1
        stream_offenses[userChannelId] = offense_count

    if offense_count == 1:
        warning_msg = warning_template.format(userName=userName)
        sendReplyToLiveChat(liveChatId, warning_msg, stream_name=stream_name)
        return

    # 2nd (or later) offense — attempt an actual timeout.
    # is_bot_moderator() returns True/False only if we already know from a
    # prior send/ban on this liveChatId; None means unknown, in which case
    # we still attempt the timeout and let its own result tell us — this
    # avoids the owner-only liveChatModerators().list() endpoint entirely.
    known_mod_status = is_bot_moderator(liveChatId)

    if known_mod_status is False:
        _send_mod_request(video_id, liveChatId, stream_name)
        return

    success, permission_denied = timeoutUser(liveChatId, userChannelId, duration_seconds, stream_name=stream_name)

    if not success and permission_denied:
        _send_mod_request(video_id, liveChatId, stream_name)
        return

    if success:
        timeout_msg = timeout_template.format(
            userName=userName, duration=format_duration(duration_seconds)
        )
        sendReplyToLiveChat(liveChatId, timeout_msg, stream_name=stream_name)
        # Reset offense count after a successful timeout so it doesn't
        # immediately re-trigger the moment they're allowed back, and
        # record when this happened so any remaining messages from this
        # user still left in the current batch get skipped instead of
        # re-triggering another full warning->timeout cycle.
        with _moderation_state_lock:
            _offense_counts.setdefault(video_id, {})[userChannelId] = 0
            _recently_timed_out.setdefault(video_id, {})[userChannelId] = time.time()


# --- Quiz: !quiz / !ans ---
#
# !quiz posts a random tech question with A-D choices and starts a
# QUIZ_DURATION_SECONDS timer for that stream. !ans <letter> answers it:
# the FIRST correct answer wins QUIZ_REWARD NeilCoins and ends the quiz;
# wrong answers cost nothing and can be retried. If nobody gets it before
# the timer runs out, a timeout message (with the answer) is posted.
#
# Quiz state is per stream and in memory only (a redeploy simply drops any
# running quiz). Everything touching that state happens under _quiz_lock so
# two correct answers at the same instant, or an answer landing exactly as
# the timer fires, can never both win or double-pay.
#
# Cost notes: every bot message is 50 quota units. There are no periodic
# countdown posts for that reason. To stop a spammer from burning quota via
# wrong answers, each user is limited to one !ans per
# QUIZ_ANSWER_THROTTLE_SECONDS and the stream posts at most one ❌ reply per
# QUIZ_WRONG_REPLY_MIN_GAP_SECONDS (the answer still counts either way).
QUIZ_DURATION_SECONDS = 180
QUIZ_REWARD = 67
QUIZ_ANSWER_THROTTLE_SECONDS = 2
QUIZ_WRONG_REPLY_MIN_GAP_SECONDS = 5

# (question, [four options], index of the correct option). Options are
# shuffled each time a quiz starts. The whole chat message (question + all
# four options + prefix/suffix) must stay within YouTube's 200-character
# limit — a test checks every entry.
QUIZ_QUESTIONS = [
    ("What does CPU stand for?", ["Central Processing Unit", "Computer Personal Unit", "Core Power Unit", "Central Program Utility"], 0),
    ("Which one is a markup language?", ["Python", "Java", "HTML", "C"], 2),
    ("What does HTTP stand for?", ["HyperText Transfer Protocol", "High Transfer Text Process", "HyperText Transmission Program", "Host Transfer Type Protocol"], 0),
    ("Which port does HTTPS use by default?", ["80", "21", "443", "25"], 2),
    ("What does SQL stand for?", ["Structured Query Language", "Simple Question Logic", "Sequential Query List", "System Quick Language"], 0),
    ("Which data structure uses FIFO order?", ["Stack", "Queue", "Tree", "Heap"], 1),
    ("Which data structure uses LIFO order?", ["Queue", "Array", "Stack", "Graph"], 2),
    ("What does RAM stand for?", ["Random Access Memory", "Read Access Memory", "Rapid Active Module", "Run All Memory"], 0),
    ("Who created the Linux kernel?", ["Bill Gates", "Linus Torvalds", "Steve Jobs", "Dennis Ritchie"], 1),
    ("What does GPU stand for?", ["General Power Unit", "Graphics Processing Unit", "Game Program Utility", "Graphical Pixel Unit"], 1),
    ("Which one is a version control system?", ["Git", "Docker", "Nginx", "Redis"], 0),
    ("What is decimal 5 in binary?", ["101", "110", "011", "111"], 0),
    ("How many bits are in a byte?", ["4", "8", "16", "32"], 1),
    ("Which symbol starts a comment in Python?", ["//", "#", "--", "/*"], 1),
    ("What does DNS do?", ["Encrypts files", "Turns domain names into IPs", "Blocks viruses", "Compresses images"], 1),
    ("Which one is a relational database?", ["MongoDB", "PostgreSQL", "Redis", "Neo4j"], 1),
    ("What does URL stand for?", ["Uniform Resource Locator", "Universal Reference Link", "Unified Resource Loader", "User Request Line"], 0),
    ("Which keyword defines a function in Python?", ["func", "define", "def", "function"], 2),
    ("What does USB stand for?", ["Universal Serial Bus", "United System Board", "Unified Storage Block", "Universal Signal Base"], 0),
    ("Which one is an open source OS?", ["Windows", "macOS", "Linux", "iOS"], 2),
    ("What does CSS control on a web page?", ["Database queries", "Styling and layout", "Server routing", "Encryption"], 1),
    ("Which protocol is used to send email?", ["FTP", "SMTP", "SSH", "DHCP"], 1),
    ("Which one runs JavaScript on servers?", ["Node.js", "Django", "Flask", "Laravel"], 0),
    ("What does IP stand for in IP address?", ["Internet Protocol", "Internal Program", "Interface Port", "Input Process"], 0),
    ("What does git commit do?", ["Deletes the repo", "Saves changes to history", "Downloads code", "Merges branches"], 1),
    ("Which logic gate outputs 1 only if both inputs are 1?", ["OR", "XOR", "AND", "NOT"], 2),
    ("What does SSD stand for?", ["Solid State Drive", "Super Speed Disk", "Static System Data", "Secure Storage Device"], 0),
    ("Which part executes program instructions?", ["Monitor", "CPU", "Keyboard", "Router"], 1),
    ("What does API stand for?", ["Application Programming Interface", "Applied Program Integration", "Automated Process Input", "Application Protocol Index"], 0),
    ("Which HTTP status code means Not Found?", ["200", "301", "404", "500"], 2),
    ("What is a bug in software?", ["A feature", "An error or flaw", "A virus scan", "A backup"], 1),
    ("What is the main job of a firewall?", ["Cool the CPU", "Filter network traffic", "Store passwords", "Speed up Wi-Fi"], 1),
    ("Which language is named after a comedy group?", ["Python", "Ruby", "Swift", "Perl"], 0),
    ("What does HTML stand for?", ["HyperText Markup Language", "High Tech Modern Language", "HyperTransfer Markup Logic", "Home Tool Markup Language"], 0),
    ("In Python, what does len('hi') return?", ["1", "2", "3", "Error"], 1),
    ("What is the smallest unit of data?", ["Byte", "Bit", "Kilobyte", "Word"], 1),
    ("Which company develops the Chrome browser?", ["Microsoft", "Mozilla", "Google", "Apple"], 2),
    ("Which tool is used to containerize apps?", ["Docker", "Excel", "Photoshop", "Notepad"], 0),
    ("What does WWW stand for?", ["World Wide Web", "Wide Web Window", "World Web Wire", "Wireless Wide Web"], 0),
    ("What does OS stand for?", ["Open Software", "Operating System", "Online Service", "Output Stream"], 1),
    ("Which number system uses only 0 and 1?", ["Decimal", "Octal", "Binary", "Hex"], 2),
    ("Which Linux command lists files?", ["ls", "cd", "rm", "mv"], 0),
    ("What does RGB stand for?", ["Red Green Blue", "Run Graphics Boot", "Raw Gray Black", "Real Green Beam"], 0),
    ("Which port does SSH use by default?", ["21", "22", "23", "80"], 1),
    ("What does LAN stand for?", ["Local Area Network", "Long Access Node", "Linked Array Net", "Large Area Network"], 0),
]

_active_quizzes = {}           # stream_key -> quiz dict (see start_quiz)
_quiz_last_answer = {}         # stream_key -> {user_key: timestamp of their last counted !ans}
_quiz_last_wrong_reply = {}    # stream_key -> timestamp of the last ❌ reply posted
_quiz_question_bag = []        # shuffled indices; refilled once every question has been used
_quiz_next_id = 0
_quiz_lock = threading.Lock()


def _quiz_stream_key(video_id, liveChatId):
    return video_id if video_id is not None else liveChatId


def _is_quiz_answer_command(lower_msg):
    parts = lower_msg.split()
    return bool(parts) and parts[0] == "!ans"


def _next_quiz_question():
    """Random question, no repeats until all have been used. Caller holds _quiz_lock."""
    global _quiz_question_bag
    if not _quiz_question_bag:
        _quiz_question_bag = list(range(len(QUIZ_QUESTIONS)))
        random.shuffle(_quiz_question_bag)
    return QUIZ_QUESTIONS[_quiz_question_bag.pop()]


def format_quiz_message(question_text, options):
    choices = "  ".join(f"{letter}) {text}" for letter, text in zip("ABCD", options))
    return f"🧠 QUIZ ({QUIZ_DURATION_SECONDS // 60} min): {question_text} {choices} — reply !ans a/b/c/d"


def _cancel_quiz(stream_key, quiz_id):
    with _quiz_lock:
        quiz = _active_quizzes.get(stream_key)
        if quiz is not None and quiz["id"] == quiz_id:
            quiz["timer"].cancel()
            del _active_quizzes[stream_key]
            _quiz_last_answer.pop(stream_key, None)


def _quiz_expire(stream_key, quiz_id):
    """Timer callback: the time limit was reached with no correct answer."""
    with _quiz_lock:
        quiz = _active_quizzes.get(stream_key)
        if quiz is None or quiz["id"] != quiz_id:
            return  # already won or cancelled
        del _active_quizzes[stream_key]
        _quiz_last_answer.pop(stream_key, None)

    minutes = QUIZ_DURATION_SECONDS // 60
    sendReplyToLiveChat(
        quiz["liveChatId"],
        f"⏰ {minutes} minute timeout has been reached! Nobody answered correctly — "
        f"the answer was {quiz['correct_letter']}) {quiz['correct_text']}.",
        stream_name=quiz["stream_name"],
    )


def start_quiz(stream_key, liveChatId, stream_name):
    """
    Starts a quiz on this stream. Returns "started", "already_running", or
    "failed" (the question message couldn't be posted, so the quiz was cancelled).
    """
    global _quiz_next_id
    with _quiz_lock:
        if stream_key in _active_quizzes:
            return "already_running"

        question_text, options, correct_index = _next_quiz_question()
        correct_text = options[correct_index]
        shuffled = list(options)
        random.shuffle(shuffled)
        correct_letter = "ABCD"[shuffled.index(correct_text)]

        _quiz_next_id += 1
        quiz_id = _quiz_next_id
        timer = threading.Timer(QUIZ_DURATION_SECONDS, _quiz_expire, args=(stream_key, quiz_id))
        timer.daemon = True
        _active_quizzes[stream_key] = {
            "id": quiz_id,
            "timer": timer,
            "correct_letter": correct_letter,
            "correct_text": correct_text,
            "liveChatId": liveChatId,
            "stream_name": stream_name,
        }
        _quiz_last_answer.pop(stream_key, None)
        timer.start()

    posted = sendReplyToLiveChat(liveChatId, format_quiz_message(question_text, shuffled), stream_name=stream_name)
    if not posted:
        _cancel_quiz(stream_key, quiz_id)
        return "failed"
    add_log(f"Quiz started in '{stream_name}' ({QUIZ_DURATION_SECONDS}s, answer {correct_letter}).")
    return "started"


def _award_quiz_coins(userName, userChannelId):
    with _coins_transaction():   # v0.3.6.0: atomic load -> change -> save
        coins = load_coins()
        user_key = make_user_key(userName, userChannelId)
        record = get_user_record(coins, user_key, display_name=userName)
        _change_balance(record, QUIZ_REWARD)
        save_coins(coins)
        return _show_balance(record)


def handle_quiz_answer(userName, userChannelId, lower_msg, liveChatId, last_reply_time, COOLDOWN_SECONDS, stream_name, video_id):
    """
    Handles "!ans <letter>". Deliberately called BEFORE the shared reply
    cooldown check in process_command: that check drops a command outright,
    which would silently lose answers from two people answering close
    together. Evaluation always happens here; only the *replies* that aren't
    a win (no-quiz / usage hints) still respect the normal cooldown, and
    ❌ replies have their own spacing — see the cost notes above.
    Returns the new last_reply_time.
    """
    now = time.time()
    stream_key = _quiz_stream_key(video_id, liveChatId)
    user_key = make_user_key(userName, userChannelId)
    cooldown_active = (now - last_reply_time) < COOLDOWN_SECONDS

    parts = lower_msg.split()
    letter = parts[1].strip("().,:!") if len(parts) > 1 else ""
    valid_letter = len(letter) == 1 and letter in "abcd"

    outcome = None
    winning_quiz = None
    send_wrong_reply = False
    with _quiz_lock:
        quiz = _active_quizzes.get(stream_key)
        if quiz is None:
            outcome = "no_quiz"
        elif not valid_letter:
            outcome = "bad_usage"
        else:
            per_user = _quiz_last_answer.setdefault(stream_key, {})
            if now - per_user.get(user_key, 0) < QUIZ_ANSWER_THROTTLE_SECONDS:
                outcome = "throttled"
            else:
                per_user[user_key] = now
                if letter.upper() == quiz["correct_letter"]:
                    quiz["timer"].cancel()
                    del _active_quizzes[stream_key]
                    _quiz_last_answer.pop(stream_key, None)
                    winning_quiz = quiz
                    outcome = "correct"
                else:
                    outcome = "wrong"
                    if now - _quiz_last_wrong_reply.get(stream_key, 0) >= QUIZ_WRONG_REPLY_MIN_GAP_SECONDS:
                        _quiz_last_wrong_reply[stream_key] = now
                        send_wrong_reply = True

    if outcome == "correct":
        new_balance = _award_quiz_coins(userName, userChannelId)
        add_log(f"Quiz won in '{stream_name}' by {userName} (+{QUIZ_REWARD} NeilCoins).")
        sendReplyToLiveChat(
            liveChatId,
            f"🎉 {userName} got it right! The answer was {winning_quiz['correct_letter']}) "
            f"{winning_quiz['correct_text']}. +{QUIZ_REWARD} NeilCoins — new balance: {new_balance}.",
            stream_name=stream_name,
        )
        return time.time()

    if outcome == "wrong":
        if send_wrong_reply:
            sendReplyToLiveChat(liveChatId, f"❌ {userName} — not quite, try again!", stream_name=stream_name)
        return last_reply_time  # don't extend the shared cooldown for wrong answers

    if outcome == "no_quiz" and not cooldown_active:
        sendReplyToLiveChat(liveChatId, f"{userName} No quiz is running — start one with !quiz", stream_name=stream_name)
        return time.time()

    if outcome == "bad_usage" and not cooldown_active:
        sendReplyToLiveChat(liveChatId, f"{userName} Answer with !ans a, !ans b, !ans c or !ans d", stream_name=stream_name)
        return time.time()

    return last_reply_time  # throttled, or a hint suppressed by the cooldown


_chatmbr_attempt_logged = False


def chatmbr_startup_notice():
    """v0.3.7.0: one log line at startup when ChatMBR is not set up."""
    if CHATMBR_ENABLED:
        return
    if _chatmbr_raw_url:
        add_log("CHATMBR_API_URL must start with http:// or https:// - ChatMBR stays disabled until it does.")
    add_log(f"ChatMBR is not set up: !ai and !chatmbr are disabled. Get started in ChatMBR today: {CHATMBR_REPO_URL}")


def chat_link_startup_notice():
    """v0.3.7.0: one log line at startup when !commands / !leaderboard have no page to link to."""
    if CHAT_LINK_BASE_URL:
        return
    if _chat_link_raw:
        add_log("CHAT_LINK_BASE_URL must start with http:// or https:// - !commands and !leaderboard stay off until it does.")
    add_log("CHAT_LINK_BASE_URL is not set: !commands and !leaderboard have no page to link to. Set it to your dashboard's address in .env.")


def _chatmbr_note_first_attempt():
    global _chatmbr_attempt_logged
    if not _chatmbr_attempt_logged:
        _chatmbr_attempt_logged = True
        add_log("A viewer tried !ai but ChatMBR is not set up (see the startup log for how to enable it).")


def dashboard_commands_for_boot():
    """The /commands list; the ChatMBR row is hidden while ChatMBR is not set up."""
    if CHATMBR_ENABLED:
        return DASHBOARD_COMMANDS
    return [c for c in DASHBOARD_COMMANDS if "chatmbr" not in c[0].lower()]


def process_command(userName, userChannelId, message_text, liveChatId, last_reply_time, BLOCKED_BOTS, COOLDOWN_SECONDS, stream_name="?", video_id=None, is_moderator=False, is_owner=False, recent_messages=None):
    """Processes commands coming from either ThemeMasterChat or backup API."""
    clean_name = userName.lower().replace('@', '')
    clean_handle = str(userChannelId).lower().replace('@', '')

    if any(bot in clean_name or bot in clean_handle for bot in BLOCKED_BOTS):
        add_log(f"Ignored message from blocked bot: {userName}")
        return last_reply_time

    message_text = message_text.strip()
    add_log(f"New chat message in '{stream_name}' from {userName}: {message_text}")

    if video_id is not None:
        run_moderation_check(
            video_id, stream_name, liveChatId, userName, userChannelId,
            message_text, is_moderator, is_owner, recent_messages
        )

    lower_msg = message_text.lower()
    # v0.3.6.0: commands with arguments match on the FIRST WORD only, so "!airhorn" no longer triggers "!ai".
    cmd_word = lower_msg.split(maxsplit=1)[0] if lower_msg else ""
    is_command = (
        lower_msg in ["hello", "hi", "hey", "!revertical", "!random", "!rand", "!commands", "!help", "e",
                      "!coins", "!resetcoins", "!leaderboard", "!quiz", "!angryrevertical"]
        or cmd_word in ("!chatmbr", "!ai", "!gamble", "!giftcoins", "!giftpoint")
        or lower_msg == "!say" or lower_msg.startswith("!say ")
        or _is_quiz_answer_command(lower_msg)
    )

    if not is_command:
        return last_reply_time

    # !ans is handled BEFORE the shared reply cooldown on purpose: that check
    # drops a command entirely, which would silently lose an answer whenever
    # two people answered within a few seconds of each other (or right after
    # any other bot reply). handle_quiz_answer applies its own throttling.
    if _is_quiz_answer_command(lower_msg):
        return handle_quiz_answer(
            userName, userChannelId, lower_msg, liveChatId, last_reply_time,
            COOLDOWN_SECONDS, stream_name, video_id
        )

    current_time = time.time()
    if current_time - last_reply_time < COOLDOWN_SECONDS:
        # Round UP (ceiling), not truncate — truncating a value like 0.87s
        # down to 0 makes the log claim "0s remaining" while the cooldown
        # is, in fact, still active. Ceiling guarantees the displayed
        # number is only ever 0 once there's truly nothing left to wait.
        time_left = math.ceil(COOLDOWN_SECONDS - (current_time - last_reply_time))
        add_log(f"Skipped reply to {userName}: Cooldown active ({time_left}s remaining)")
        return last_reply_time

    if lower_msg in ["hello", "hi", "hey"]:
        sendReplyToLiveChat(liveChatId, f"Hey {userName}! Welcome to the stream!", stream_name=stream_name)
        return time.time()

    elif lower_msg in ["!revertical"]:
        sendReplyToLiveChat(liveChatId, "dawg WHO said “revertical” 😭✌️", stream_name=stream_name)
        return time.time()

    elif lower_msg in ["!random", "!rand"]:
        jokes = [
            # Classic Dad Jokes
            "Why do fathers take an extra pair of socks when they go golfing? In case they get a hole in one!",
            "Dear Math, grow up and solve your own problems.",
            "What has more letters than the alphabet? The post office!",
            "Why are elevator jokes so classic and good? They work on so many levels!",
            "What do you call a fake noodle? An impasta!",
            "What do you call a belt made out of watches? A waist of time!",
            "Why did the scarecrow win an award? Because he was outstanding in his field!",
            "Why don't skeletons ever go trick or treating? Because they have no body to go with!",
            "What's brown and sticky? A stick!",
            # Tech & Developer Jokes
            "There are 10 types of people in the world: those who understand binary, and those who don't.",
            "Why do programmers prefer dark mode? Because light attracts bugs!",
            "A SQL query walks into a bar, walks up to two tables and asks: 'Can I join you?'",
            "Why do Java programmers have to wear glasses? Because they don't C#!",
            "How many programmers does it take to change a lightbulb? None, that's a hardware problem!",
            "Real programmers count from 0.",
            "Software developers: turning caffeine into code since forever.",
            "Why was the computer cold? It left its Windows open!",
            "There's no place like 127.0.0.1"
        ]
        joke = random.choice(jokes)
        sendReplyToLiveChat(liveChatId, joke, stream_name=stream_name)
        return time.time()

    elif lower_msg in ["!commands", "!help"]:
        if not CHAT_LINK_BASE_URL:
            sendReplyToLiveChat(liveChatId, f"{userName} The commands page isn't set up yet. Ask the owner of this bot!", stream_name=stream_name)
            return time.time()
        cmd_url = f"{CHAT_LINK_BASE_URL}/commands"
        sendReplyToLiveChat(liveChatId, f"{userName} -> The bot commands are available at {cmd_url}", stream_name=stream_name)
        return time.time()

    elif lower_msg in ["e"]:
        sendReplyToLiveChat(liveChatId, "E", stream_name=stream_name)
        return time.time()

    # --- !say command (v0.2.8.1) ---
    elif lower_msg == "!say" or lower_msg.startswith("!say "):
        parts = message_text.split(maxsplit=1)   # keep the original casing
        say_text = parts[1].strip() if len(parts) > 1 else ""

        if not say_text:
            sendReplyToLiveChat(liveChatId, f"{userName} Usage: !say <text>", stream_name=stream_name)
            return time.time()

        # Don't let the bot repeat anything on the global blocklist.
        if check_blocklist_categories(load_moderation(), say_text.lower()) is not None:
            add_log(f"!say from {userName} skipped in '{stream_name}': text matches the blocklist.")
            return time.time()

        if len(say_text) > 197:
            say_text = say_text[:197] + "..."

        sendReplyToLiveChat(liveChatId, say_text, stream_name=stream_name)
        return time.time()

    elif cmd_word in ("!chatmbr", "!ai"):
        if not CHATMBR_ENABLED:
            # v0.3.7.0: ChatMBR isn't configured. Tell the viewer; log once per run (no username).
            _chatmbr_note_first_attempt()
            sendReplyToLiveChat(liveChatId, f"{userName} The owner of this bot hasn't set up ChatMBR yet.", stream_name=stream_name)
            return time.time()
        _ai_parts = message_text.split(maxsplit=1)
        query = _ai_parts[1].strip() if len(_ai_parts) > 1 else ""

        if not query:
            sendReplyToLiveChat(liveChatId, f"{userName} Please provide a query! Usage: !chatmbr <question> or !ai <question>", stream_name=stream_name)
            return time.time()
        else:
            try:
                encoded_query = urllib.parse.quote(query)
                encoded_user = urllib.parse.quote(userName)
                api_url = f"{CHATMBR_API_URL}?platform=YouTube&user={encoded_user}&limit=200&query={encoded_query}"
                # Stream context: the Live-tab label (the video title for auto-added streams).
                if stream_name and stream_name != "?":
                    api_url += "&title=" + urllib.parse.quote(str(stream_name)[:80])
                personality = os.getenv("CHATMBR_PERSONALITY", "friendly").strip().lower()
                if personality in CHATMBR_PERSONALITIES and personality != "friendly":
                    api_url += "&personality=" + personality
                req = urllib.request.Request(api_url, headers={"User-Agent": "Mozilla/5.0"})
                with urllib.request.urlopen(req, timeout=12) as api_response:
                    api_reply = api_response.read().decode("utf-8").strip()

                if len(api_reply) > 200:
                    api_reply = api_reply[:197] + "..."

                sendReplyToLiveChat(liveChatId, api_reply, stream_name=stream_name)
                return time.time()
            except Exception as e:
                add_log(f"Error fetching from ChatMBR API: {e}")
                sendReplyToLiveChat(liveChatId, f"{userName} Unable to reach ChatMBR right now.", stream_name=stream_name)
                return time.time()

    elif lower_msg == "!coins":
        with _coins_transaction():
            coins = load_coins()
            user_key = make_user_key(userName, userChannelId)
            record = get_user_record(coins, user_key, display_name=userName)
            save_coins(coins)  # Persist in case this created a brand-new user record
            balance = _show_balance(record)
        sendReplyToLiveChat(liveChatId, f"{userName} has {balance} NeilCoins.", stream_name=stream_name)
        return time.time()

    elif cmd_word == "!gamble":
        parts = message_text.split(maxsplit=1)
        if len(parts) < 2 or not parts[1].strip().lstrip('-').isdigit():
            sendReplyToLiveChat(liveChatId, f"{userName} Usage: !gamble <number> (e.g. !gamble 50)", stream_name=stream_name)
            return time.time()

        bet = int(parts[1].strip())
        if bet <= 0:
            sendReplyToLiveChat(liveChatId, f"{userName} Bet must be a positive number!", stream_name=stream_name)
            return time.time()

        # v0.3.6.0: the whole load -> change -> save runs under one lock so two streams
        # can't overwrite each other's balance. The chat reply is sent AFTER the lock is
        # released, so a slow YouTube call never blocks other coin commands.
        with _coins_transaction():
            coins = load_coins()
            user_key = make_user_key(userName, userChannelId)
            record = get_user_record(coins, user_key, display_name=userName)

            if _balance(record) == 0:
                if record.get('resetcoins_uses', 0) < RESETCOINS_MAX_USES:
                    reply = f"{userName}, you have 0 NeilCoins — use !resetcoins to get some back, or try !quiz to earn more."
                else:
                    reply = f"{userName}, you have 0 NeilCoins and no !resetcoins left — wait for someone to !giftcoins you, or try !quiz to earn some."
            elif bet > _balance(record):
                reply = f"{userName} You only have {_show_balance(record)} NeilCoins — can't bet {bet}!"
            elif random.choice([True, False]):
                _change_balance(record, bet)
                reply = f"🎉 {userName} gambled {bet} and WON! New balance: {_show_balance(record)} NeilCoins."
            else:
                _change_balance(record, -bet)
                reply = f"💀 {userName} gambled {bet} and LOST! New balance: {_show_balance(record)} NeilCoins."
            save_coins(coins)

        sendReplyToLiveChat(liveChatId, reply, stream_name=stream_name)
        return time.time()

    elif cmd_word in ("!giftcoins", "!giftpoint"):   # v0.3.6.0: !giftcoins is the main name, !giftpoint stays as an alias
        parts = message_text.split(maxsplit=2)
        if len(parts) < 3 or not parts[2].strip().isdigit():
            sendReplyToLiveChat(liveChatId, f"{userName} Usage: !giftcoins @Username <coins>", stream_name=stream_name)
            return time.time()

        target_raw = parts[1].strip()
        gift_amount = int(parts[2].strip())

        if gift_amount <= 0:
            sendReplyToLiveChat(liveChatId, f"{userName} Gift amount must be a positive number!", stream_name=stream_name)
            return time.time()

        # Clean `@` from both target and sender for a clean string check
        clean_target = target_raw.lstrip('@').strip().lower()
        clean_sender = userName.lstrip('@').strip().lower()

        if clean_target == clean_sender:
            sendReplyToLiveChat(liveChatId, f"{userName} You can't gift coins to yourself!", stream_name=stream_name)
            return time.time()

        with _coins_transaction():
            coins = load_coins()
            sender_key = make_user_key(userName, userChannelId)
            sender_record = get_user_record(coins, sender_key, display_name=userName)

            # Only gift to users who already have a real account (i.e. they've
            # chatted at least once, tied to an actual channel ID). This closes
            # an exploit where !giftcoins could conjure a brand-new coin account
            # for any typed name — including names nobody could ever claim —
            # effectively creating coins out of thin air.
            target_key = None
            for key, rec in coins.items():
                stored_name_clean = rec.get('name', '').lstrip('@').strip().lower()
                if stored_name_clean == clean_target:
                    target_key = key
                    break

            if _balance(sender_record) == 0:
                if sender_record.get('resetcoins_uses', 0) < RESETCOINS_MAX_USES:
                    reply = f"{userName}, you have 0 NeilCoins — use !resetcoins to get some back, or try !quiz to earn more."
                else:
                    reply = f"{userName}, you have 0 NeilCoins and no !resetcoins left — wait for someone to !giftcoins you, or try !quiz to earn some."
                save_coins(coins)
            elif gift_amount > _balance(sender_record):
                reply = f"{userName} You only have {_show_balance(sender_record)} NeilCoins — can't gift {gift_amount}!"
                save_coins(coins)
            elif target_key is None:
                reply = f"{userName} Couldn't find a user named '{target_raw}'. They must send !gamble or !coins first!"
                save_coins(coins)
            else:
                target_record = coins[target_key]
                _change_balance(sender_record, -gift_amount)   # both sides change in one atomic step
                _change_balance(target_record, gift_amount)
                save_coins(coins)
                reply = f"🎁 {userName} gifted {gift_amount} NeilCoins to {target_record['name']}!"

        sendReplyToLiveChat(liveChatId, reply, stream_name=stream_name)
        return time.time()

    elif lower_msg == "!resetcoins":
        with _coins_transaction():
            coins = load_coins()
            user_key = make_user_key(userName, userChannelId)
            record = get_user_record(coins, user_key)

            if _balance(record) != 0:
                reply = f"{userName} !resetcoins only works when your balance is exactly 0 (you have {_show_balance(record)})."
            elif record.get('resetcoins_uses', 0) >= RESETCOINS_MAX_USES:
                reply = f"{userName} You've already used !resetcoins {RESETCOINS_MAX_USES} times — no more resets for you!"
            else:
                _change_balance(record, RESETCOINS_GRANT)
                record['resetcoins_uses'] = record.get('resetcoins_uses', 0) + 1
                uses_left = RESETCOINS_MAX_USES - record['resetcoins_uses']
                reply = f"{userName} got +{RESETCOINS_GRANT} NeilCoins! Balance: {_show_balance(record)} ({uses_left} reset(s) left)."
            save_coins(coins)

        sendReplyToLiveChat(liveChatId, reply, stream_name=stream_name)
        return time.time()

    elif lower_msg == "!angryrevertical":
        with _coins_transaction():
            coins = load_coins()
            user_key = make_user_key(userName, userChannelId)
            record = get_user_record(coins, user_key, display_name=userName)

            if _balance(record) > ANGRYREVERTICAL_PENALTY:
                _change_balance(record, -ANGRYREVERTICAL_PENALTY)
                reply = (
                    f"dawg WHO said “angryrevertical” 😭✌️🥀 was it {userName}!? "
                    f"That's it, imma lose {ANGRYREVERTICAL_PENALTY:,} NeilCoins. "
                    f"New balance: {_show_balance(record)}"
                )
            else:
                reply = (
                    f"dawg WHO said “angryrevertical” 😭✌️🥀 was it {userName}!? "
                    f"Wait, u have {_show_balance(record)} NeilCoins???? "
                    f"Ohhh, I won't lose {ANGRYREVERTICAL_PENALTY:,} NeilCoins for now"
                )
            save_coins(coins)   # also persists a brand-new user record

        sendReplyToLiveChat(liveChatId, reply, stream_name=stream_name)
        return time.time()

    elif lower_msg == "!leaderboard":
        if not CHAT_LINK_BASE_URL:
            sendReplyToLiveChat(liveChatId, f"{userName} The leaderboard page isn't set up yet. Ask the owner of this bot!", stream_name=stream_name)
            return time.time()
        leaderboard_url = f"{CHAT_LINK_BASE_URL}/leaderboard"
        sendReplyToLiveChat(liveChatId, f"{userName} -> The leaderboard is available at {leaderboard_url}", stream_name=stream_name)
        return time.time()

    elif lower_msg == "!quiz":
        result = start_quiz(_quiz_stream_key(video_id, liveChatId), liveChatId, stream_name)
        if result == "already_running":
            sendReplyToLiveChat(liveChatId, f"{userName} A quiz is already running — answer with !ans a, b, c or d", stream_name=stream_name)
            return time.time()
        if result == "started":
            return time.time()
        return last_reply_time  # "failed": the question never posted (already logged)

    return last_reply_time


def listen_to_stream(stream_id, stream_name, stop_flag, generation):
    """
    v0.3.3.2: thread entry point. Runs the listener, then guarantees per-stream
    cleanup on every exit path (break, early return, exception) instead of
    leaving it to each branch.
    """
    try:
        _listen_to_stream_impl(stream_id, stream_name, stop_flag, generation)
    finally:
        # Dispose this thread's own ThemeMasterChat object first (generation-guarded,
        # so it can never touch a listener that was re-added after Remove).
        _release_chat(stream_id, generation)
        # Self-stop cleanup (no-op if this listener was explicitly removed).
        _finish_self_stopped(stream_id, generation)


def _mon_note_listener_ended(video_id):
    """
    v0.3.4.1: a listener that removes its own auto-managed record tells the channel
    monitor the broadcast ended. Otherwise the monitor would see an auto-added stream
    missing from the Live list and misreport it as a manual removal from the Live tab.
    Does not log and does not touch the Live list (the listener already did).
    """
    with _mon_lock:
        rec = _mon_videos.get(video_id)
        if rec is not None and rec.get("state") == "tracked":
            rec["state"] = "ended"
            rec["ended_at"] = time.time()
            rec.pop("next_check", None)


def _handle_confirmed_stream_end(video_id, stream_name, reason):
    """
    v0.3.4.1: YouTube says the live chat is gone (liveChatEnded, liveChatDisabled,
    liveChatNotFound), so the broadcast is treated as ended. `reason` is the text
    that goes into the log.

    Auto-managed entries (streams_config.json "auto": true) are removed from the
    Live list. Manual entries are kept there, with only their listener stopped.
    Called from the listener thread, so the record is removed without calling
    stop_stream_listener(): this thread's finally-cleanup stops it.
    """
    streams = load_streams()
    entry = streams.get(video_id)
    label = (entry.get("label") if isinstance(entry, dict) else "") or stream_name
    if isinstance(entry, dict) and entry.get("auto"):
        _mon_note_listener_ended(video_id)  # first, so the monitor never sees a "removed" tracked stream
        with _streams_edit_lock:            # v0.3.5.1: reload fresh, so a simultaneous removal can't be undone
            streams = load_streams()
            if video_id in streams:
                _remove_stream_record(streams, video_id, stop_listener=False)
                save_streams(streams)
        add_log(f"🔴 '{label}' ({video_id}) has ended ({reason}). Listener stopped and removed from the Live list.")
    elif isinstance(entry, dict):
        add_log(f"🔴 '{label}' ({video_id}) has ended ({reason}). Listener stopped; kept in the Live list.")
    else:
        add_log(f"🔴 '{label}' ({video_id}) has ended ({reason}). Listener stopped; no saved Live-list entry to update.")


def _probe_and_restore(stream_id, stream_name, live_chat_id, stop_flag, cycles_so_far=0):
    """
    v0.3.4.1: probe the live chat once (liveChatMessages.list), then restore
    ThemeMasterChat if the chat is still live. Bounded: it never loops forever.

    Returns (outcome, chat, cycles, detail):
      * "restored"  - chat is a live ThemeMasterChat object.
      * "ended"     - YouTube says the chat is gone (detail = reason).
      * "quota"     - every API client is out of quota.
      * "exhausted" - THEMEMASTERCHAT_MAX_PROBE_CYCLES failed cycles in a row.
      * "cancelled" - the stream was removed while waiting or queued.
    `cycles` is the running count of failed cycles (0..MAX_PROBE_CYCLES). A failed
    cycle is a probe that could not confirm the chat, or a restore that failed.
    The wait before each re-probe grows (THEMEMASTERCHAT_PROBE_RETRY_DELAYS).
    """
    cycles = max(0, cycles_so_far)
    while cycles < THEMEMASTERCHAT_MAX_PROBE_CYCLES:
        if stop_flag.is_set():
            return "cancelled", None, cycles, None
        if cycles > 0:
            delay = THEMEMASTERCHAT_PROBE_RETRY_DELAYS[min(cycles - 1, len(THEMEMASTERCHAT_PROBE_RETRY_DELAYS) - 1)]
            add_log(f"Waiting {delay}s before probing '{stream_name}' again (cycle {cycles + 1}/{THEMEMASTERCHAT_MAX_PROBE_CYCLES})...")
            if _stop_wait(stop_flag, delay):
                return "cancelled", None, cycles, None

        add_log(f"🔎 Probing '{stream_name}' ({stream_id}) with one liveChatMessages.list call...")
        status, detail = probe_live_chat_once(live_chat_id)

        if status == PROBE_ENDED:
            return "ended", None, cycles, detail
        if status == PROBE_QUOTA:
            return "quota", None, cycles, detail
        if status == PROBE_UNKNOWN:
            cycles += 1
            add_log(f"The live chat probe for '{stream_name}' could not confirm the chat ({detail}) — failed cycle {cycles}/{THEMEMASTERCHAT_MAX_PROBE_CYCLES}.")
            continue

        add_log(f"🟢 '{stream_name}' live chat is still active (probe OK via {detail}) — restoring ThemeMasterChat.")
        try:
            test_chat = safe_thememasterchat_create(stream_id)
            if test_chat.is_alive():
                return "restored", test_chat, cycles, None
            reason = describe_thememasterchat_stop(test_chat)
            _dispose_chat(test_chat)
            add_log(f"ThemeMasterChat restore failed for '{stream_name}': replacement chat not alive ({reason})")
        except ConnectionQueueCancelled:
            return "cancelled", None, cycles, None
        except Exception as e:
            add_log(f"ThemeMasterChat restore failed for '{stream_name}': {e}")
        cycles += 1
        add_log(f"Failed probe cycle {cycles}/{THEMEMASTERCHAT_MAX_PROBE_CYCLES} for '{stream_name}'.")
    return "exhausted", None, cycles, None


def _listen_to_stream_impl(stream_id, stream_name, stop_flag, generation):
    """
    Listen to a single stream in its own thread. Retries getLiveChatId in a
    loop (not recursion) since chat may not be active yet (e.g. a premiere
    that hasn't started playing). Checks stop_flag regularly so the /live
    dashboard's Remove button can cleanly shut this thread down.

    Each stream gets its own independent ThemeMasterChat -> Backup 1 API -> Backup 2
    API fallback chain, same as the original single-stream design.

    v0.3.4.1: when ThemeMasterChat raises NoContents or dies 3 times right after
    a restore, ONE liveChatMessages.list call probes the chat. Success restores
    ThemeMasterChat, a "chat is gone" error stops the listener, and after
    THEMEMASTERCHAT_MAX_PROBE_CYCLES failed cycles the listener escalates to the
    classic API polling fallback.
    """
    _clear_thememasterchat_retry_request(stream_id)  # a brand-new listener tries ThemeMasterChat first anyway

    # API fallback reader: Backup 1 -> Backup 2 -> Main (last resort). Never None,
    # because Main is always configured. default_youtube_reader is where we
    # return to after the 00:00 PT quota reset.
    default_youtube_reader = reader_chain()[0]
    active_youtube_backup = pick_reader() or default_youtube_reader

    if stop_flag.is_set():
        add_log(f"'{stream_name}' ({stream_id}) stopped before chat became available.")
        return

    # Only these two messages (raised by getLiveChatId itself) genuinely mean
    # "this stream doesn't exist / has no active chat" — safe to stop
    # immediately on. Any other exception (network blips, malformed API
    # responses, etc.) is treated as transient and gets up to 2 retries
    # (3 attempts total) with growing delays before giving up, so a
    # startup hiccup doesn't falsely kill a real stream.
    KNOWN_UNAVAILABLE_MARKERS = ("not found.", "No active live chat found")
    RETRY_DELAYS_SECONDS = [15, 30, 60, 60]  # Delay before attempt 2, then before attempt 3

    liveChatId = None
    attempt_number = 1
    while liveChatId is None:
        if stop_flag.is_set():
            add_log(f"'{stream_name}' ({stream_id}) stopped before chat became available.")
            return
        try:
            with CONNECTION_GATE.slot(stream_id):
                liveChatId = getLiveChatId(stream_id, stream_name, generation=generation)
            add_log(f"Started listening to '{stream_name}' ({stream_id})")
        except ConnectionQueueCancelled:
            add_log(f"'{stream_name}' ({stream_id}) stopped while waiting in the connection queue.")
            return
        except AllQuotasExhausted as qe:
            add_log(f"All API quotas exhausted while connecting '{stream_name}' ({stream_id}). Waiting until 00:00 PT ({qe.utc_offset_label} UTC) to retry...")
            if _stop_wait(stop_flag, qe.wait_seconds + 5):  # small buffer past the reset
                add_log(f"'{stream_name}' ({stream_id}) stopped while waiting for quota reset.")
                return
            add_log(f"Quota reset time reached for '{stream_name}'. Retrying live chat ID fetch...")
            continue  # Doesn't count against the retry attempts
        except Exception as e:
            error_text = str(e)
            is_known_unavailable = any(marker in error_text for marker in KNOWN_UNAVAILABLE_MARKERS)

            add_log(f"Error connecting to '{stream_name}' ({stream_id}): {e}")

            if is_known_unavailable:
                add_log(f"🔴 '{stream_name}' ({stream_id}) — no active live chat. Stopping listener.")
                add_log(f"'{stream_name}' ({stream_id}) listener stopped (never went live / already ended). /live now shows it as ⚪ Stopped.")
                return

            if attempt_number > len(RETRY_DELAYS_SECONDS):
                add_log(f"🔴 '{stream_name}' ({stream_id}) — unexpected error persisted after {attempt_number} attempts. Stopping listener.")
                add_log(f"'{stream_name}' ({stream_id}) listener stopped (connection error). /live now shows it as ⚪ Stopped.")
                return

            delay = RETRY_DELAYS_SECONDS[attempt_number - 1]
            attempt_number += 1
            add_log(f"Unexpected error for '{stream_name}' — retrying (attempt {attempt_number}/{len(RETRY_DELAYS_SECONDS) + 1}) in {delay} seconds...")
            if _stop_wait(stop_flag, delay):
                return

    BLOCKED_BOTS = set(BLOCKED_BOTS_DEFAULT) | set(BLOCKED_BOTS_EXTRA)   # v0.3.7.0
    COOLDOWN_SECONDS = 10
    last_reply_time = 0

    use_api_fallback = False
    next_page_token = None
    chat = None

    last_thememasterchat_retry = 0
    chat_started_at = time.time()   # when the current ThemeMasterChat object was created
    rapid_thememasterchat_deaths = 0        # consecutive deaths shortly after a restore
    THEMEMASTERCHAT_RETRY_INTERVAL = 120

    # v0.3.4.1: live-chat probe state (per stream, never global).
    probe_cycles = 0                        # consecutive failed probe -> restore cycles
    recovered_after_probe = False           # the current chat was restored after a successful probe
    ended_confirmed = False                 # YouTube said the chat is gone (stream ended)

    # Stream-end detection: count consecutive API failures
    # If we get 3+ in a row, the stream has likely ended
    consecutive_api_failures = 0
    MAX_CONSECUTIVE_FAILURES = 3

    add_log(f"Connecting ThemeMasterChat listener for '{stream_name}' (0 quota cost)...")
    try:
        chat = _register_chat(stream_id, safe_thememasterchat_create(stream_id), generation)
        chat_started_at = time.time()
        if not chat.is_alive():
            raise Exception(f"ThemeMasterChat stream initialization failed ({describe_thememasterchat_stop(chat)}).")
        add_log(f"Listening to '{stream_name}' via ThemeMasterChat...")
    except ConnectionQueueCancelled:
        add_log(f"'{stream_name}' ({stream_id}) stopped while waiting in the connection queue.")
        return
    except Exception as e:
        if active_youtube_backup is None:
            add_log(f"ThemeMasterChat failed for '{stream_name}' ({e}). No backup API configured — stopping listener.")
            return
        add_log(f"ThemeMasterChat failed for '{stream_name}' ({e}). Switching to Backup API!")
        use_api_fallback = True

    while not stop_flag.is_set():
        stream_name = get_stream_label(stream_id, stream_name)  # v0.3.0.3: pick up renames from /live

        # v0.3.4.1: failed probe cycles only reset once ThemeMasterChat survives the
        # rapid-death window, so a create/die loop can never run forever. Not done in
        # API fallback mode, where chat_started_at belongs to a dead chat object.
        # (also when probe_cycles is already 0: a first-try restore must clear recovered_after_probe too,
        # otherwise a death hours later is wrongly counted as a failed cycle)
        if ((probe_cycles or recovered_after_probe)
                and not use_api_fallback
                and chat is not None
                and time.time() - chat_started_at >= THEMEMASTERCHAT_RAPID_DEATH_WINDOW
                and chat.is_alive()):
            if probe_cycles:
                add_log(f"ThemeMasterChat for '{stream_name}' is stable — failed-cycle counter reset.")
            probe_cycles = 0
            recovered_after_probe = False

        try:
            current_time = time.time()

            # Always consume a pending "retry now" request (set when a channel ID is
            # saved on /live), even if we're not in fallback mode — otherwise a request
            # made while ThemeMasterChat was healthy would linger and trigger a pointless
            # retry the next time the stream falls back.
            retry_requested = _consume_thememasterchat_retry_request(stream_id)

            if use_api_fallback and (
                current_time - last_thememasterchat_retry > THEMEMASTERCHAT_RETRY_INTERVAL
                or retry_requested
            ):
                add_log(f"Attempting to restore ThemeMasterChat for '{stream_name}'...")
                last_thememasterchat_retry = current_time
                try:
                    test_chat = safe_thememasterchat_create(stream_id)
                    if test_chat.is_alive():
                        chat = _register_chat(stream_id, test_chat, generation)
                        chat_started_at = time.time()
                        use_api_fallback = False
                        next_page_token = None
                        recovered_after_probe = False
                        add_log(f"ThemeMasterChat restored for '{stream_name}'!")
                        continue
                    reason = describe_thememasterchat_stop(test_chat)
                    _dispose_chat(test_chat)
                    add_log(f"ThemeMasterChat restore failed for '{stream_name}': replacement chat not alive ({reason})")
                except Exception as e:
                    add_log(f"ThemeMasterChat restore failed for '{stream_name}': {e}")

            if not use_api_fallback:
                if not chat or not chat.is_alive():
                    # 1) Log WHY the old chat stopped before it gets replaced
                    stop_reason = describe_thememasterchat_stop(chat)

                    # Rapid-death counter: did this chat die right after being (re)created?
                    if time.time() - chat_started_at < THEMEMASTERCHAT_RAPID_DEATH_WINDOW:
                        rapid_thememasterchat_deaths += 1
                    else:
                        rapid_thememasterchat_deaths = 0  # it lived a while, so this is an isolated death

                    # v0.3.4.1: a chat restored after a successful probe that dies again
                    # right away is a failed cycle, not a fresh start.
                    if recovered_after_probe:
                        recovered_after_probe = False
                        lived = int(time.time() - chat_started_at)
                        if lived < THEMEMASTERCHAT_RAPID_DEATH_WINDOW:
                            probe_cycles += 1
                            add_log(
                                f"ThemeMasterChat restored after a live chat probe but died after "
                                f"{lived}s ({stop_reason}) — "
                                f"failed cycle {probe_cycles}/{THEMEMASTERCHAT_MAX_PROBE_CYCLES}."
                            )
                        else:
                            probe_cycles = 0   # it ran long enough: not a failed cycle, start again from 0

                    # v0.3.4.1: NoContents (and the other "ended" hints) and the 3-rapid-death
                    # guard make ONE liveChatMessages.list probe instead of polling.
                    if thememasterchat_stop_means_ended(chat) or (
                        rapid_thememasterchat_deaths >= THEMEMASTERCHAT_MAX_RAPID_DEATHS
                    ):
                        if rapid_thememasterchat_deaths >= THEMEMASTERCHAT_MAX_RAPID_DEATHS:
                            add_log(f"ThemeMasterChat keeps dying right after restore ({rapid_thememasterchat_deaths}x in a row) for '{stream_name}': {stop_reason}.")
                        else:
                            add_log(f"ThemeMasterChat stopped for '{stream_name}': {stop_reason}.")
                        rapid_thememasterchat_deaths = 0

                        if probe_cycles >= THEMEMASTERCHAT_MAX_PROBE_CYCLES:
                            # Already failed too many cycles and no stable chat since: go
                            # straight to polling instead of spending more quota on probes.
                            add_log(f"ThemeMasterChat keeps failing for '{stream_name}' ({probe_cycles} failed cycles) — switching to API polling fallback.")
                            use_api_fallback = True
                            next_page_token = None
                            last_thememasterchat_retry = time.time()
                            continue

                        outcome, probed_chat, probe_cycles, probe_detail = _probe_and_restore(
                            stream_id, stream_name, liveChatId, stop_flag, probe_cycles,
                        )
                        if outcome == "cancelled":
                            break
                        if outcome == "ended":
                            _handle_confirmed_stream_end(
                                stream_id, stream_name,
                                f"confirmed by liveChatMessages.list: {probe_detail}",
                            )
                            ended_confirmed = True
                            break
                        if outcome == "restored":
                            chat = _register_chat(stream_id, probed_chat, generation)
                            chat_started_at = time.time()
                            use_api_fallback = False
                            next_page_token = None
                            recovered_after_probe = True
                            add_log(f"ThemeMasterChat restored for '{stream_name}' after a successful live chat probe!")
                            continue
                        if outcome == "quota":
                            add_log(f"All API clients are out of quota for '{stream_name}' — switching to API fallback, which handles the quota-reset wait.")
                        else:
                            add_log(f"ThemeMasterChat keeps failing for '{stream_name}' and the live chat probes could not confirm the chat ({probe_cycles} failed cycles) — switching to API polling fallback.")
                        use_api_fallback = True
                        next_page_token = None
                        last_thememasterchat_retry = time.time()
                        continue

                    add_log(f"ThemeMasterChat stopped for '{stream_name}': {stop_reason}. Attempting to restore ThemeMasterChat...")
                    restore_error = None
                    # 2) One restore attempt
                    try:
                        test_chat = safe_thememasterchat_create(stream_id)
                        if test_chat.is_alive():
                            chat = _register_chat(stream_id, test_chat, generation)
                            chat_started_at = time.time()
                            use_api_fallback = False
                            next_page_token = None
                            recovered_after_probe = False
                            add_log(f"ThemeMasterChat restored for '{stream_name}'!")
                            continue
                        restore_error = f"replacement chat not alive ({describe_thememasterchat_stop(test_chat)})"
                        _dispose_chat(test_chat)
                    except Exception as theme_master:
                        restore_error = str(theme_master)

                    # 3) Restore failed (exception OR not alive) -> fallback mode
                    if active_youtube_backup is None:
                        add_log(f"ThemeMasterChat failed for '{stream_name}': {restore_error}. No backup API configured — stopping listener.")
                        return
                    add_log(f"ThemeMasterChat restore failed for '{stream_name}': {restore_error}. Switching to API fallback...")
                    use_api_fallback = True
                    next_page_token = None
                    last_thememasterchat_retry = time.time()
                    continue  # Route to the API-fallback branch next pass, not the dead ThemeMasterChat object below

                for msg_item in chat.get().sync_items():
                    userName = msg_item.author.name
                    userChannelId = getattr(msg_item.author, 'channelId', '')
                    message_text = msg_item.message
                    is_moderator = getattr(msg_item.author, 'isChatModerator', False)
                    is_owner = getattr(msg_item.author, 'isChatOwner', False)

                    last_reply_time = process_command(
                        userName, userChannelId, message_text, liveChatId,
                        last_reply_time, BLOCKED_BOTS, COOLDOWN_SECONDS, stream_name=stream_name,
                        video_id=stream_id, is_moderator=is_moderator, is_owner=is_owner
                    )
                _stop_wait(stop_flag, 1)

            else:
                if not next_page_token:
                    response = active_youtube_backup.liveChatMessages().list(
                        liveChatId=liveChatId,
                        part="snippet"
                    ).execute()
                    quota_add(_client_name(active_youtube_backup), "general", QUOTA_COST_CHAT_LIST)
                    next_page_token = response.get('nextPageToken')
                    add_log(f"Anchored '{stream_name}' to API live edge.")
                    _stop_wait(stop_flag, 5)
                    continue

                request_args = {
                    "liveChatId": liveChatId,
                    "part": "snippet,authorDetails",
                    "pageToken": next_page_token
                }

                response = active_youtube_backup.liveChatMessages().list(**request_args).execute()
                quota_add(_client_name(active_youtube_backup), "general", QUOTA_COST_CHAT_LIST)
                next_page_token = response.get('nextPageToken')
                polling_millis = response.get('pollingIntervalMillis', 5000)
                consecutive_api_failures = 0  # Reset on successful poll

                for item in response.get('items', []):
                    userName = item['authorDetails']['displayName']
                    userChannelId = item['authorDetails']['channelId']
                    message_text = item['snippet']['displayMessage']
                    is_moderator = item['authorDetails'].get('isChatModerator', False)
                    is_owner = item['authorDetails'].get('isChatOwner', False)

                    last_reply_time = process_command(
                        userName, userChannelId, message_text, liveChatId,
                        last_reply_time, BLOCKED_BOTS, COOLDOWN_SECONDS, stream_name=stream_name,
                        video_id=stream_id, is_moderator=is_moderator, is_owner=is_owner
                    )

                _stop_wait(stop_flag, max(polling_millis / 1000.0, 10.0))

        except HttpError as e:
            _quota_note_reader_error(active_youtube_backup, e)
            if stop_flag.is_set():
                break
            gone_reason = chat_gone_description(e)
            if e.resp.status == 403 and "quotaExceeded" in str(e):
                exhausted_name = _client_name(active_youtube_backup)
                if _mark_quota_exhausted(exhausted_name):
                    add_log(f"{exhausted_name} quota exceeded for '{stream_name}'.")
                next_reader = pick_reader()
                if next_reader is not None:
                    add_log(f"Switching '{stream_name}' to {_client_name(next_reader)} for API fallback...")
                    active_youtube_backup = next_reader
                    next_page_token = None
                else:
                    add_log(f"All API clients are out of quota for '{stream_name}'. Pausing 15 seconds before restoring ThemeMasterChat one last time...")
                    if _stop_wait(stop_flag, 15):
                        break

                    try:
                        test_chat = safe_thememasterchat_create(stream_id)
                        if test_chat.is_alive():
                            chat = _register_chat(stream_id, test_chat, generation)
                            chat_started_at = time.time()
                            use_api_fallback = False
                            next_page_token = None
                            add_log(f"ThemeMasterChat restored for '{stream_name}'! Resuming without waiting for quota reset.")
                            consecutive_api_failures = 0
                            continue
                        else:
                            reason = describe_thememasterchat_stop(test_chat)
                            _dispose_chat(test_chat)
                            raise Exception(f"ThemeMasterChat stream initialization failed ({reason}).")
                    except ConnectionQueueCancelled:
                        break  # removed while queued; the code after the loop logs the stop
                    except Exception as thememasterchat_error:
                        wait_seconds, utc_offset_label = seconds_until_next_midnight_pt()
                        add_log(f"ThemeMasterChat restore failed for '{stream_name}': {thememasterchat_error}. Pausing until 00:00 PT ({utc_offset_label} UTC).")
                        if _stop_wait(stop_flag, wait_seconds):
                            break
                        active_youtube_backup = pick_reader() or default_youtube_reader
                        next_page_token = None
                        use_api_fallback = False  # Try ThemeMasterChat first on resume
                        last_thememasterchat_retry = time.time()
                        add_log(f"Quota reset time reached for '{stream_name}'. Retrying ThemeMasterChat first...")
                consecutive_api_failures = 0  # Quota errors don't mean the stream ended
            elif gone_reason:
                # YouTube explicitly says the chat is gone -> no need for 3 strikes
                _handle_confirmed_stream_end(stream_id, stream_name, f"confirmed by the YouTube API: {gone_reason}")
                ended_confirmed = True
                break  # Exit the while loop
            elif e.resp.status == 404:
                # Any other 404 → stream may have ended (3-strike check)
                consecutive_api_failures += 1
                add_log(f"YouTube API 404 for '{stream_name}' (attempt {consecutive_api_failures}/{MAX_CONSECUTIVE_FAILURES}) — stream may have ended.")
                if consecutive_api_failures >= MAX_CONSECUTIVE_FAILURES:
                    add_log(f"🔴 Stream '{stream_name}' ({stream_id}) has ended (3 consecutive 404s). Stopping listener.")
                    break  # Exit the while loop
                _stop_wait(stop_flag, 10)
            else:
                # Other API errors (5xx, rate limit, etc.) — don't immediately assume stream ended
                consecutive_api_failures += 1
                add_log(f"YouTube API Error for '{stream_name}': {e} (failure {consecutive_api_failures}/{MAX_CONSECUTIVE_FAILURES})")
                if consecutive_api_failures >= MAX_CONSECUTIVE_FAILURES:
                    add_log(f"🔴 Stream '{stream_name}' ({stream_id}) — too many API errors, stopping listener.")
                    break  # Exit the while loop
                _stop_wait(stop_flag, 10)
        except Exception as e:
            if stop_flag.is_set():
                break
            add_log(f"Error in '{stream_name}' chat loop: {e}")
            if _stop_wait(stop_flag, 3):  # Small pause first, in case it's a transient blip
                break

            try:
                test_chat = safe_thememasterchat_create(stream_id)
                if test_chat.is_alive():
                    chat = _register_chat(stream_id, test_chat, generation)
                    chat_started_at = time.time()
                    use_api_fallback = False
                    next_page_token = None
                    recovered_after_probe = False
                    add_log(f"ThemeMasterChat restored for '{stream_name}' after chat loop error!")
                    continue
                else:
                    reason = describe_thememasterchat_stop(test_chat)
                    _dispose_chat(test_chat)
                    raise Exception(f"ThemeMasterChat stream initialization failed ({reason}).")
            except Exception as restore_error:
                add_log(f"ThemeMasterChat restore failed after chat loop error for '{stream_name}': {restore_error}. Switching to API Fallback...")
                use_api_fallback = True
                next_page_token = None
                last_thememasterchat_retry = time.time()

    if stop_flag.is_set():
        # Loop exited because /live's Remove button was clicked —
        # stop_stream_listener() already cleaned up all per-stream state.
        add_log(f"'{stream_name}' ({stream_id}) listener stopped (removed via /live dashboard).")
    elif ended_confirmed:
        # YouTube said the chat is gone. Auto-managed entries were already
        # removed; manual entries stay in the Live list as ⚪ Stopped.
        add_log(f"'{stream_name}' ({stream_id}) listener stopped (stream ended — confirmed by the YouTube API).")
    else:
        # Loop exited on its own (break — stream ended / too many API
        # errors). The wrapper below clears active_stream_ids so /live shows
        # ⚪ Stopped instead of a dead listener stuck on 🟢 Listening.
        add_log(f"'{stream_name}' ({stream_id}) listener stopped (stream ended). /live now shows it as ⚪ Stopped.")


# ===========================================================================
# v0.3.2.0  Channel monitor: automatic livestream discovery
#
# For every saved channel whose Monitor switch is ON (default OFF):
#   * InnerTube browse (WEB), every 2 minutes (no API quota): reads the
#     channel's Live/Streams tab and turns its video IDs into candidates.
#     The tab's browse params are cached, so a normal check is one request.
#   * InnerTube Videos tab, every 6 hours per channel (no API quota): finds
#     scheduled premieres, which YouTube publishes there instead of the Live
#     tab. Only the newest IDs are added as candidates; videos.list still
#     decides whether each one is a premiere, a livestream or a plain upload.
#   * search.list fallback, one request every 5 minutes shared by every
#     channel currently on fallback (oldest check first): finds scheduled and
#     already-live broadcasts. search.list has its OWN daily bucket per Google
#     Cloud project (100 calls, 1 per call), tracked separately by
#     call_with_quota_failover(bucket="search"). Requests are rotated across
#     Main -> Backup 1 -> Backup 2 exactly like every other API call.
#   * videos.list (snippet + liveStreamingDetails, batched 50 IDs per call,
#     1 unit): verifies candidates and re-checks known broadcasts every 5
#     minutes (upcoming -> live -> ended). Unchanged.
# If InnerTube fails, that channel switches to the API fallback and retries
# InnerTube every 5 minutes. Three consecutive primary failures trip a global
# breaker so all channels stop hammering a blocked endpoint; it probes once per
# backoff window (5 -> 30 minutes) and switches channels back gradually.
# Verified upcoming/live broadcasts go through the SAME Live-tab machinery as a
# manual entry (streams_config.json + start_stream_listener), tagged "auto".
# Upcoming broadcasts connect to chat as soon as YouTube reports a chat ID
# (ThemeMasterChat works before the stream starts). Only auto-added UPCOMING listeners
# count toward MAX_PRESTART_LISTENERS; live broadcasts are never capped and are
# served first; manual Live-tab entries are never counted or touched.
# Discovery state is kept in memory only (no GitHub commits every few minutes).
# InnerTube discovery says nothing about chat collection: a successful browse
# only adds candidate IDs, and only videos.list decides chat/status.
# ===========================================================================
MAX_PRESTART_LISTENERS = _env_number("MAX_PRESTART_LISTENERS", 25, int, 0)
MONITOR_DISCOVERY_INTERVAL = 120            # seconds between primary InnerTube checks
MONITOR_DISCOVERY_PER_TICK = 10             # primary checks per 2-second monitor tick
MONITOR_INNERTUBE_RETRY_INTERVAL = 300      # seconds between InnerTube retries while on fallback
MONITOR_INNERTUBE_FAILURE_THRESHOLD = 3     # consecutive primary failures before the breaker trips
MONITOR_INNERTUBE_BACKOFF_START = 300       # first breaker window (one probe per window)
MONITOR_INNERTUBE_BACKOFF_MAX = 30 * 60     # cap for repeated breaker failures
MONITOR_INNERTUBE_RECOVERY_WINDOW = 15 * 60 # gradual switch-back ramp after recovery
MONITOR_INNERTUBE_RECOVERY_PER_TICK = 2     # InnerTube probes per tick while recovering
MONITOR_TAB_CACHE_SECONDS = 6 * 60 * 60     # re-read a channel's tab list this often
MONITOR_PREMIERE_SCAN_INTERVAL = 2 * 60 * 60 # scan a channel's Videos tab this often
MONITOR_PREMIERE_SCAN_LIMIT = 30            # newest Videos-tab IDs handed to videos.list
MONITOR_SEARCH_INTERVAL = 300               # one fallback search.list request per 5 minutes
MONITOR_CHANNEL_CHECK_INTERVAL = 6 * 3600   # v0.3.5.1: a fallback channel is re-verified with channels.list this often
MONITOR_CHANNEL_UNKNOWN_RETRY = 900         # retry sooner after an inconclusive check (error / quota)
MONITOR_CHANNEL_GONE_CONFIRM_GAP = 600      # the 2nd "no such channel" answer must come at least this long after the 1st
MONITOR_RECHECK_INTERVAL = 300              # seconds, tracked broadcasts
MONITOR_TICK_SECONDS = 2
MONITOR_VERIFY_BATCH = 50
MONITOR_VERIFY_BATCHES_PER_TICK = 4
MONITOR_CANDIDATE_RETRY_DELAYS = [120, 300, 900, 1800, 3600]
MONITOR_CANDIDATE_MAX_ATTEMPTS = 6
MONITOR_CANDIDATE_COOLDOWN = 24 * 60 * 60
MONITOR_CANDIDATE_MAX_CYCLES = 3
MONITOR_ORDINARY_CONFIRM_DELAY = 600        # an upload/Short must look ordinary on two checks, this far apart
MONITOR_CHAT_WAIT_DELAYS = [300, 900, 1800, 3600]
MONITOR_STARTS_PER_TICK = 3
MONITOR_RESTART_LIMIT = 3                   # listener (re)starts per broadcast per hour
MONITOR_MAX_REMEMBERED = 5000
SEARCH_DEFAULT_DAILY_CALLS = 100            # Google's default search.list allowance per project
INNERTUBE_ENABLED = os.getenv("INNERTUBE_ENABLED", "1").strip().lower() not in ("0", "false", "no", "off")

_mon_lock = threading.RLock()
_mon_videos = {}          # video_id -> record (state: candidate | tracked | ordinary | ended)
_mon_channels = {}        # channel_id -> provider schedule + status info
_mon_search_block_until = 0.0
_mon_next_search_at = 0.0
_mon_logged_once = set()
_mon_thread_started = False
_mon_innertube_client_obj = None
_mon_innertube_client_lock = threading.Lock()
_mon_innertube_tabs = {}          # channel_id -> {"tab": ..., "videos": ..., "at": ts, "premiere_at": ts}
_mon_innertube_primary_fails = 0  # consecutive primary-check failures (breaker input)
_mon_innertube_tripped = False
_mon_innertube_block_until = 0.0  # no InnerTube calls before this time
_mon_innertube_probe_at = 0.0     # next allowed breaker probe
_mon_innertube_backoff = MONITOR_INNERTUBE_BACKOFF_START
_mon_innertube_recovering_until = 0.0
_mon_innertube_recovery_fails = 0
_VIDEO_ID_RE = re.compile(r"^[A-Za-z0-9_-]{11}$")


def _mon_log_once(key, message):
    with _mon_lock:
        if key in _mon_logged_once:
            return
        _mon_logged_once.add(key)
    add_log(message)


def _mon_clear_once(key):
    with _mon_lock:
        _mon_logged_once.discard(key)


def _mon_parse_time(text):
    try:
        return datetime.fromisoformat(str(text).replace("Z", "+00:00")).timestamp()
    except Exception:
        return None


def _mon_short_delay(seconds):
    seconds = int(round(seconds))
    return f"{seconds}s" if seconds < 60 else f"{seconds // 60}m {seconds % 60}s"


def _mon_error_text(exc):
    """Short, log-friendly description of a discovery failure."""
    text = f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
    return text[:160]


_MON_MALLOC_TRIM = None
_MON_MALLOC_TRIM_READY = False


def _mon_malloc_trim():
    """Best-effort glibc malloc_trim(0). No-op on platforms without it."""
    global _MON_MALLOC_TRIM, _MON_MALLOC_TRIM_READY
    if not _MON_MALLOC_TRIM_READY:
        _MON_MALLOC_TRIM_READY = True
        try:
            import ctypes
            trim = ctypes.CDLL(None).malloc_trim
            trim.argtypes = [ctypes.c_size_t]
            trim.restype = ctypes.c_int
            _MON_MALLOC_TRIM = trim
        except Exception:
            _MON_MALLOC_TRIM = None
    if _MON_MALLOC_TRIM is not None:
        try:
            _MON_MALLOC_TRIM(0)
        except Exception:
            pass


def _mon_release_memory():
    """Return the transient JSON/HTTP heap from one browse to the OS.

    Python frees the parsed response immediately, but glibc keeps the freed
    pages in its arenas. tracemalloc then reports almost no live memory while
    RSS stays tens of MiB higher, growing again for every new response shape.
    This is called only after the response object has been deleted, so it can
    trim that free heap without touching live monitor state.
    """
    gc.collect()
    _mon_malloc_trim()


# --- InnerTube (primary discovery) -----------------------------------------
def _mon_innertube_client():
    """Shared innertube client. Creating it is local work: the WEB context is bundled."""
    global _mon_innertube_client_obj
    if innertube is None or not INNERTUBE_ENABLED:
        return None
    with _mon_innertube_client_lock:
        if _mon_innertube_client_obj is None:
            _mon_innertube_client_obj = innertube.InnerTube("WEB")
    return _mon_innertube_client_obj


def _mon_innertube_drop_client():
    """Forget the client (and its visitor data) after a breaker trip."""
    global _mon_innertube_client_obj
    with _mon_innertube_client_lock:
        _mon_innertube_client_obj = None


def _mon_walk(node):
    """Yield every dict in a YouTube JSON response."""
    if isinstance(node, dict):
        yield node
        for value in node.values():
            yield from _mon_walk(value)
    elif isinstance(node, list):
        for value in node:
            yield from _mon_walk(value)


def _mon_valid_video_id(value):
    return isinstance(value, str) and bool(_VIDEO_ID_RE.fullmatch(value))


def _mon_lockup_video_ids(lockup):
    """Modern lockupViewModel: contentId first, then its rendererContext watch link.

    contentId is trusted only for LOCKUP_CONTENT_TYPE_VIDEO. The nested
    watchEndpoint path is the narrow, exact fallback requested for future
    response changes; arbitrary watchEndpoint commands elsewhere are ignored.
    """
    if lockup.get("contentType") == "LOCKUP_CONTENT_TYPE_VIDEO":
        content_id = lockup.get("contentId")
        if _mon_valid_video_id(content_id):
            return [content_id]
    renderer_context = lockup.get("rendererContext")
    if isinstance(renderer_context, dict):
        command_context = renderer_context.get("commandContext")
        if isinstance(command_context, dict):
            on_tap = command_context.get("onTap")
            if isinstance(on_tap, dict):
                innertube_command = on_tap.get("innertubeCommand")
                if isinstance(innertube_command, dict):
                    watch_endpoint = innertube_command.get("watchEndpoint")
                    if isinstance(watch_endpoint, dict):
                        video_id = watch_endpoint.get("videoId")
                        if _mon_valid_video_id(video_id):
                            return [video_id]
    return []


def _mon_plain_video_id(renderer):
    """Legacy renderers: videoRenderer / gridVideoRenderer / compactVideoRenderer."""
    video_id = renderer.get("videoId")
    return [video_id] if _mon_valid_video_id(video_id) else []


# Ordered extractors: modern renderers first, legacy renderers second. Adding a
# future YouTube renderer only needs one new tuple here; the monitor and the
# candidate pipeline stay untouched.
_MON_ID_EXTRACTORS = (
    ("lockupViewModel", _mon_lockup_video_ids),
    ("videoRenderer", _mon_plain_video_id),
    ("gridVideoRenderer", _mon_plain_video_id),
    ("compactVideoRenderer", _mon_plain_video_id),
)


def _mon_collect_video_ids(data):
    """Every video ID in a browse response, deduped, modern renderers first.

    One tree walk feeds per-renderer buckets, then the buckets are concatenated
    in extractor order. The old version walked the whole response once per
    renderer type (four full walks of a multi-MiB channel tab).
    """
    buckets = {key: [] for key, _ in _MON_ID_EXTRACTORS}
    for node in _mon_walk(data):
        for key, extract in _MON_ID_EXTRACTORS:
            renderer = node.get(key)
            if isinstance(renderer, dict):
                buckets[key].extend(extract(renderer))
    ids = []
    seen = set()
    for key, _ in _MON_ID_EXTRACTORS:
        for video_id in buckets[key]:
            if video_id not in seen:
                seen.add(video_id)
                ids.append(video_id)
    return ids


def _mon_tab_endpoint_url(tab):
    """The webCommandMetadata URL of one tabRenderer, or ''."""
    endpoint = tab.get("endpoint")
    if not isinstance(endpoint, dict):
        return ""
    metadata = endpoint.get("commandMetadata")
    if isinstance(metadata, dict):
        web = metadata.get("webCommandMetadata")
        if isinstance(web, dict):
            return web.get("url") or ""
    return ""


def _mon_tab_endpoint_info(tab):
    """The browse request for one tabRenderer, or None."""
    endpoint = tab.get("endpoint")
    if not isinstance(endpoint, dict):
        return None
    browse = endpoint.get("browseEndpoint")
    if not isinstance(browse, dict):
        return None
    return {"browseId": browse.get("browseId") or "", "params": browse.get("params") or ""}


def _mon_tab_endpoints(data):
    """The Live/Streams and Videos tab endpoints from one root walk."""
    streams = None
    videos = None
    for node in _mon_walk(data):
        tab = node.get("tabRenderer")
        if not isinstance(tab, dict):
            continue
        url = _mon_tab_endpoint_url(tab)
        if streams is None and any(url.endswith(suffix) for suffix in ("/streams", "/live")):
            streams = _mon_tab_endpoint_info(tab)
        elif videos is None and url.endswith("/videos"):
            videos = _mon_tab_endpoint_info(tab)
        if streams is not None and videos is not None:
            break
    return streams, videos


def _mon_innertube_browse(channel_id, tab):
    """One browse request through the interface tested in inerlive.py."""
    client = _mon_innertube_client()
    if client is None:
        raise RuntimeError("innertube package is not available")
    body = {"browseId": tab.get("browseId") or channel_id}
    if tab.get("params"):
        body["params"] = tab["params"]
    data = client("browse", body=body)
    if not isinstance(data, dict) or "contents" not in data:
        raise ValueError("unexpected InnerTube response (no contents)")
    return data


def _mon_cache_tabs(channel_id, root, now):
    """Cache a channel's tab endpoints from one root response."""
    tab, videos = _mon_tab_endpoints(root)
    with _mon_lock:
        previous = _mon_innertube_tabs.get(channel_id) or {}
        _mon_innertube_tabs[channel_id] = {
            "tab": tab,
            "videos": videos,
            "at": now,
            "premiere_at": previous.get("premiere_at", 0.0),
        }


def _mon_read_root_tabs(channel_id, now):
    """Read a channel root, cache its two tab endpoints, then release it.

    The root response must not stay alive while the Live tab is parsed: that
    alone puts two multi-MiB JSON trees in memory at the same time.
    """
    root = _mon_innertube_browse(channel_id, {"browseId": channel_id})
    try:
        _mon_cache_tabs(channel_id, root, now)
    finally:
        del root
        _mon_release_memory()


def _mon_innertube_discover(channel_id):
    """Video IDs from a channel's Live/Streams tab.

    No Live tab, an empty tab, or zero videos is success with no IDs. Timeouts,
    exceptions and malformed responses raise: the caller switches the channel
    to the API fallback, and the saved channel itself is never touched.
    """
    now = time.time()
    with _mon_lock:
        cached = _mon_innertube_tabs.get(channel_id)
    if cached is None or now - cached.get("at", 0) >= MONITOR_TAB_CACHE_SECONDS:
        _mon_read_root_tabs(channel_id, now)
        with _mon_lock:
            tab = (_mon_innertube_tabs.get(channel_id) or {}).get("tab")
    else:
        tab = cached.get("tab")
    if tab is None:
        return []
    try:
        data = _mon_innertube_browse(channel_id, tab)
    except Exception:
        # Cached tab params can go stale; re-read the channel root once.
        with _mon_lock:
            _mon_innertube_tabs.pop(channel_id, None)
        _mon_read_root_tabs(channel_id, time.time())
        with _mon_lock:
            tab = (_mon_innertube_tabs.get(channel_id) or {}).get("tab")
        if tab is None:
            return []
        data = _mon_innertube_browse(channel_id, tab)
    try:
        return _mon_collect_video_ids(data)
    finally:
        del data
        _mon_release_memory()


def _mon_premiere_discover(channel_id):
    """Newest IDs from the channel's Videos tab, or [] when a scan isn't due.

    Scheduled premieres are published as ordinary entries in the Videos tab,
    not in the Live tab, so they need their own low-frequency scan. No text is
    matched here: these are only candidates, and videos.list decides whether
    each one is an upcoming premiere, a livestream or a plain upload.
    """
    now = time.time()
    with _mon_lock:
        cached = dict(_mon_innertube_tabs.get(channel_id) or {})
    videos = cached.get("videos")
    if not videos:
        return []
    if now - (cached.get("premiere_at") or 0.0) < MONITOR_PREMIERE_SCAN_INTERVAL:
        return []
    with _mon_lock:
        entry = _mon_innertube_tabs.get(channel_id)
        if entry is None:
            return []
        entry["premiere_at"] = now          # claim before the request
    try:
        data = _mon_innertube_browse(channel_id, videos)
    except Exception:
        with _mon_lock:
            entry = _mon_innertube_tabs.get(channel_id)
            if entry is not None:
                entry["premiere_at"] = time.time() + 3600   # retry in an hour, not every check
        raise
    try:
        return _mon_collect_video_ids(data)[:MONITOR_PREMIERE_SCAN_LIMIT]
    finally:
        del data
        _mon_release_memory()


def _mon_premiere_scan(channel_id):
    """Add the Videos tab's newest IDs as candidates.

    A failed scan is not an InnerTube discovery failure: the Live tab still
    works, so it never switches the channel to the API fallback and never trips
    the global breaker. It is retried an hour later.
    """
    try:
        ids = _mon_premiere_discover(channel_id)
    except Exception as e:
        _mon_log_once(f"premiere-scan-{channel_id}",
                      f"Monitor: Videos-tab premiere scan failed for channel "
                      f"{_short_channel_id(channel_id)} ({_mon_error_text(e)}); retrying later.")
        return
    _mon_clear_once(f"premiere-scan-{channel_id}")
    added = 0
    for vid in ids:
        if _mon_add_candidate(vid, channel_id, "premiere"):
            added += 1
    if added:
        add_log(f"Monitor: premiere scan for channel {_short_channel_id(channel_id)} "
                f"added {added} new candidate(s).")


def _mon_note_search_call(project):
    """Count one search.list request that was actually sent to Google.

    Called only from the request closure, immediately before execute(), so a
    project skipped because it is already capped never increments anything.
    At 100 sent requests the project is capped locally until 00:00 PT and the
    failover moves on; a real 403 quotaExceeded remains authoritative.
    """
    count = quota_add(project, "search", 1)   # v0.3.6.0: the persistent quota ledger replaces the old in-memory counter
    if count >= SEARCH_DEFAULT_DAILY_CALLS and _mark_quota_exhausted(project, "search"):
        add_log(f"Monitor: {project} has sent {count} search.list requests today "
                f"(limit {SEARCH_DEFAULT_DAILY_CALLS}); using the next project until 00:00 PT.")


def _mon_search_discover(channel_id, event_type):
    """One search.list request (first page only) for a fallback channel.

    Returns (ids, project): project is the API project that actually sent the
    request, and every request is counted exactly once by the closure. When all
    projects are already capped, call_with_quota_failover raises
    AllQuotasExhausted before request() runs, so nothing is counted.
    """
    sent = {"project": None}

    def request(yt):
        project = _client_name(yt)
        sent["project"] = project
        _mon_note_search_call(project)
        return yt.search().list(
            part="id", channelId=channel_id, eventType=event_type,
            type="video", maxResults=50
        ).execute()

    resp = call_with_quota_failover(request, "livestream fallback search", bucket="search", units=0)   # counted in request()
    ids = []
    for item in resp.get("items", []):
        ident = item.get("id")
        vid = ident.get("videoId") if isinstance(ident, dict) else None
        if _mon_valid_video_id(vid) and vid not in ids:
            ids.append(vid)
    return ids, sent["project"]


def _mon_channel_exists(channel_id):
    """
    v0.3.5.1: channels.list (1 unit, normal bucket). A terminated or deleted channel makes
    search.list return nothing instead of an error, so this is how a dead channel is told apart.
    True = found, False = YouTube answered with no such channel,
    None = couldn't tell (error, quota, odd response): never judge a channel on a failed call.
    """
    try:
        resp = call_with_quota_failover(
            lambda yt: yt.channels().list(part="id", id=channel_id).execute(),
            "channel existence check",
        )
    except Exception:          # includes AllQuotasExhausted
        return None
    if not isinstance(resp, dict):
        return None
    items = resp.get("items")
    if isinstance(items, list) and items:
        return True
    page_info = resp.get("pageInfo")
    if isinstance(items, list) or (isinstance(page_info, dict) and page_info.get("totalResults") == 0):
        return False           # items == [] or "0 results" (the API leaves "items" out when empty)
    return None


def _mon_verify_channel(cid, ch, now):
    """
    v0.3.5.1: existence check for one API-fallback channel. Needs two "no such channel" answers
    at least MONITOR_CHANNEL_GONE_CONFIRM_GAP apart. Returns True only when the channel was just
    confirmed gone and Monitor was turned off (the saved channel itself is kept).
    """
    exists = _mon_channel_exists(cid)
    if exists is None:
        with _mon_lock:
            ch["last_exists_check"] = now - MONITOR_CHANNEL_CHECK_INTERVAL + MONITOR_CHANNEL_UNKNOWN_RETRY
        return False
    if exists:
        with _mon_lock:
            ch["last_exists_check"] = now
            ch.pop("missing_since", None)
        return False
    with _mon_lock:
        first_seen = ch.get("missing_since")
        if first_seen is None:
            ch["missing_since"] = now
            ch["last_exists_check"] = now - MONITOR_CHANNEL_CHECK_INTERVAL + MONITOR_CHANNEL_GONE_CONFIRM_GAP
            return False
        if now - first_seen < MONITOR_CHANNEL_GONE_CONFIRM_GAP:
            ch["last_exists_check"] = first_seen + MONITOR_CHANNEL_GONE_CONFIRM_GAP - MONITOR_CHANNEL_CHECK_INTERVAL
            return False
    saved = get_saved_channel(cid)
    name = channel_display_name(cid, saved) if saved else cid
    turn_off_channel_monitor(cid, "Channel not found: YouTube no longer returns this channel (terminated or deleted). Monitoring was turned off automatically.")
    _mon_sync_channels()
    add_log(f"📡 Monitor: channel '{name}' ({cid}) no longer exists (channels.list found nothing twice) — Monitor turned off on the Channels tab.")
    return True


def _mon_prune_locked():
    if len(_mon_videos) <= MONITOR_MAX_REMEMBERED:
        return
    old = sorted(
        (v for v, r in _mon_videos.items() if r.get("state") in ("ordinary", "ended")),
        key=lambda v: _mon_videos[v].get("ended_at") or _mon_videos[v].get("first_seen") or 0,
    )
    for v in old[: len(_mon_videos) - MONITOR_MAX_REMEMBERED]:
        del _mon_videos[v]


def _mon_add_candidate(video_id, channel_id, source):
    now = time.time()
    with _mon_lock:
        if video_id in _mon_videos:
            return False
        _mon_videos[video_id] = {
            "state": "candidate", "channel_id": channel_id, "source": source,
            "attempts": 0, "cycles": 0, "strikes": 0, "errors": 0,
            "first_seen": now, "next_check": now,
        }
        _mon_prune_locked()
        return True


def _mon_sync_channels():
    ids = set(monitored_channel_ids())
    now = time.time()
    innertube_ok = innertube is not None and INNERTUBE_ENABLED
    with _mon_lock:
        breaker = _mon_innertube_tripped
        new_ids = [cid for cid in sorted(ids) if cid not in _mon_channels]
        total = max(len(ids), 1)
        gap = min(1.0, MONITOR_DISCOVERY_INTERVAL / total)
        for i, cid in enumerate(new_ids):
            source = "innertube" if innertube_ok and not breaker else "api"
            _mon_channels[cid] = {
                "active": True,
                "source": source,
                "next_check": now + i * gap if source == "innertube" else None,
                "next_retry": (now + random.uniform(5, MONITOR_INNERTUBE_RETRY_INTERVAL)) if source == "api" else None,
                "last_check": None,
                "last_error": "",
                "innertube_fails": 0,
                "last_probe_at": 0.0,
                "next_search_event": "upcoming",
                "last_search": None,
                "search_fails": 0,
                "search_note": "",
                "last_found": None,
            }
        for cid, ch in _mon_channels.items():
            was = ch.get("active")
            ch["active"] = cid in ids
            if ch["active"] and not was and cid not in new_ids:
                # Switched back on: check InnerTube right away (or fall back soon).
                ch["source"] = "innertube" if innertube_ok and not breaker else "api"
                ch["next_check"] = now if ch["source"] == "innertube" else None
                ch["next_retry"] = (now + random.uniform(5, 30)) if ch["source"] == "api" else None
                ch["search_note"] = ""
        # Each channel has exactly one live timer: next_check in InnerTube mode,
        # next_retry in API-fallback mode. Never both.
        for ch in _mon_channels.values():
            if ch.get("source") == "innertube":
                ch["next_retry"] = None
            else:
                ch["next_check"] = None
    if not innertube_ok and ids:
        _mon_log_once(
            "innertube-unavailable",
            "Monitor: InnerTube is not available — livestream discovery uses the search.list fallback. "
            "Install innertube==2.1.19 and leave INNERTUBE_ENABLED unset (or 1) to restore it.")


def _mon_claim_discovery(now):
    """Pick and claim due primary checks and fallback probes before any network call.

    Claiming advances the channel's one pending timestamp first, so a channel can
    never be probed twice in a tick or after an exception.
    """
    with _mon_lock:
        primary_due = []
        for cid, ch in _mon_channels.items():
            if not ch.get("active") or ch.get("source") != "innertube":
                continue
            next_check = ch.get("next_check")
            if next_check is not None and next_check <= now:
                primary_due.append(cid)
        primary_due.sort(key=lambda c: (_mon_channels[c].get("next_check") or 0, c))
        primary = primary_due[:MONITOR_DISCOVERY_PER_TICK]
        for cid in primary:
            _mon_channels[cid]["next_check"] = now + MONITOR_DISCOVERY_INTERVAL + random.uniform(0, 5)

        recovering = now < _mon_innertube_recovering_until
        probe_limit = MONITOR_INNERTUBE_RECOVERY_PER_TICK if recovering else MONITOR_DISCOVERY_PER_TICK
        probe_due = []
        for cid, ch in _mon_channels.items():
            if not ch.get("active") or ch.get("source") != "api":
                continue
            retry = ch.get("next_retry")
            if retry is None or retry > now:
                continue
            if now < (ch.get("last_probe_at") or 0) + MONITOR_INNERTUBE_RETRY_INTERVAL:
                continue
            probe_due.append(cid)
        probe_due.sort(key=lambda c: (_mon_channels[c].get("next_retry") or 0, c))
        probes = probe_due[:probe_limit]
        for cid in probes:
            ch = _mon_channels[cid]
            ch["next_retry"] = now + MONITOR_INNERTUBE_RETRY_INTERVAL + random.uniform(0, 30)
            ch["last_probe_at"] = now
    return primary, probes


def _mon_innertube_trip(now, reason):
    """Global breaker: stop InnerTube traffic and move every channel to the fallback."""
    global _mon_innertube_tripped, _mon_innertube_block_until, _mon_innertube_probe_at
    global _mon_innertube_recovering_until
    with _mon_lock:
        _mon_innertube_tripped = True
        _mon_innertube_block_until = now + _mon_innertube_backoff
        _mon_innertube_probe_at = _mon_innertube_block_until + random.uniform(0, 20)
        _mon_innertube_recovering_until = 0.0
        for ch in _mon_channels.values():
            if ch.get("active") and ch.get("source") == "innertube":
                ch["source"] = "api"
                ch["next_check"] = None
                ch["next_retry"] = _mon_innertube_probe_at + random.uniform(0, 30)
    _mon_innertube_drop_client()
    _mon_log_once("innertube-down",
                  f"Monitor: InnerTube unavailable ({reason}); channels use the search.list fallback. "
                  f"Next InnerTube probe in {_mon_short_delay(_mon_innertube_backoff)}.")


def _mon_innertube_recover(probed_cid, ids, now):
    """A probe succeeded: clear the breaker and stagger the switch-back."""
    global _mon_innertube_tripped, _mon_innertube_block_until, _mon_innertube_probe_at
    global _mon_innertube_backoff, _mon_innertube_primary_fails, _mon_innertube_recovery_fails
    global _mon_innertube_recovering_until
    with _mon_lock:
        _mon_innertube_tripped = False
        _mon_innertube_block_until = 0.0
        _mon_innertube_probe_at = 0.0
        _mon_innertube_backoff = MONITOR_INNERTUBE_BACKOFF_START
        _mon_innertube_primary_fails = 0
        _mon_innertube_recovery_fails = 0
        _mon_innertube_recovering_until = now + MONITOR_INNERTUBE_RECOVERY_WINDOW
        for cid, ch in _mon_channels.items():
            if not ch.get("active"):
                continue
            if cid == probed_cid:
                ch.update(source="innertube", next_check=now + MONITOR_DISCOVERY_INTERVAL,
                          next_retry=None, last_check=now, last_error="", innertube_fails=0)
            elif ch.get("source") == "api":
                # Recovery only rewrites the existing next_retry; it never adds a
                # second timer, and max() keeps the normal 300 s spacing.
                floor = (ch.get("last_probe_at") or 0) + MONITOR_INNERTUBE_RETRY_INTERVAL
                ch["next_retry"] = max(now + random.uniform(30, 300), floor)
    _mon_clear_once("innertube-down")
    _mon_clear_once("innertube-probe-fail")
    add_log("Monitor: InnerTube is responding again — channels switch back gradually over the next few minutes.")
    for vid in ids:
        _mon_add_candidate(vid, probed_cid, "innertube")


def _mon_innertube_primary_check(cid, now):
    global _mon_innertube_primary_fails
    try:
        ids = _mon_innertube_discover(cid)
    except Exception as e:
        error = _mon_error_text(e)
        with _mon_lock:
            ch = _mon_channels.get(cid)
            if ch is None or not ch.get("active"):
                return
            ch["source"] = "api"
            ch["next_check"] = None
            ch["innertube_fails"] = ch.get("innertube_fails", 0) + 1
            ch["last_error"] = error
            floor = (ch.get("last_probe_at") or 0) + MONITOR_INNERTUBE_RETRY_INTERVAL
            ch["next_retry"] = max(now + MONITOR_INNERTUBE_RETRY_INTERVAL + random.uniform(0, 30), floor)
            _mon_innertube_primary_fails += 1
            fails = _mon_innertube_primary_fails
        _mon_log_once(f"innertube-fallback-{cid}",
                      f"Monitor: InnerTube check failed for channel {_short_channel_id(cid)} ({error}); "
                      f"using the search.list fallback and retrying InnerTube in "
                      f"{_mon_short_delay(MONITOR_INNERTUBE_RETRY_INTERVAL)}.")
        if fails >= MONITOR_INNERTUBE_FAILURE_THRESHOLD:
            _mon_innertube_trip(now, f"{fails} consecutive channel checks failed")
        return
    with _mon_lock:
        ch = _mon_channels.get(cid)
        if ch is None or not ch.get("active"):
            return
        ch.update(source="innertube", next_check=time.time() + MONITOR_DISCOVERY_INTERVAL,
                  next_retry=None, last_check=time.time(), last_error="", innertube_fails=0)
        _mon_innertube_primary_fails = 0
    _mon_clear_once(f"innertube-fallback-{cid}")
    for vid in ids:
        _mon_add_candidate(vid, cid, "innertube")
    _mon_premiere_scan(cid)


def _mon_innertube_probe(cid, now):
    global _mon_innertube_primary_fails, _mon_innertube_recovery_fails, _mon_innertube_backoff
    try:
        ids = _mon_innertube_discover(cid)
    except Exception as e:
        error = _mon_error_text(e)
        with _mon_lock:
            ch = _mon_channels.get(cid)
            if ch is not None and ch.get("active"):
                ch["innertube_fails"] = ch.get("innertube_fails", 0) + 1
                ch["last_error"] = error
            recovering = now < _mon_innertube_recovering_until
            if recovering:
                _mon_innertube_recovery_fails += 1
                recovery_fails = _mon_innertube_recovery_fails
            else:
                recovery_fails = 0
        if recovering and recovery_fails >= MONITOR_INNERTUBE_FAILURE_THRESHOLD:
            with _mon_lock:
                _mon_innertube_backoff = min(_mon_innertube_backoff * 2, MONITOR_INNERTUBE_BACKOFF_MAX)
            _mon_innertube_trip(now, "the gradual recovery probes are failing")
        return
    with _mon_lock:
        ch = _mon_channels.get(cid)
        if ch is None or not ch.get("active"):
            return
        fails = ch.get("innertube_fails", 0)
        ch.update(source="innertube", next_check=time.time() + MONITOR_DISCOVERY_INTERVAL,
                  next_retry=None, last_check=time.time(), last_error="", innertube_fails=0)
        _mon_innertube_primary_fails = 0
        _mon_innertube_recovery_fails = 0
    _mon_clear_once(f"innertube-fallback-{cid}")
    add_log(f"Monitor: InnerTube is working again for channel {_short_channel_id(cid)}"
            + (f" after {fails} failure(s)." if fails else "."))
    for vid in ids:
        _mon_add_candidate(vid, cid, "innertube")
    _mon_premiere_scan(cid)


def _mon_innertube_breaker_tick(now):
    """While the breaker is tripped, allow exactly one probe per backoff window."""
    global _mon_innertube_block_until, _mon_innertube_probe_at, _mon_innertube_backoff
    if now < _mon_innertube_block_until or now < _mon_innertube_probe_at:
        return
    with _mon_lock:
        due = [cid for cid, ch in _mon_channels.items()
               if ch.get("active") and ch.get("source") == "api"]
        if not due:
            return
        due.sort(key=lambda c: (_mon_channels[c].get("last_check") or 0, c))
        cid = due[0]
        ch = _mon_channels[cid]
        ch["next_retry"] = now + MONITOR_INNERTUBE_RETRY_INTERVAL + random.uniform(0, 30)
        ch["last_probe_at"] = now
    try:
        ids = _mon_innertube_discover(cid)
    except Exception as e:
        error = _mon_error_text(e)
        with _mon_lock:
            ch = _mon_channels.get(cid)
            if ch is not None:
                ch["last_error"] = error
            _mon_innertube_backoff = min(_mon_innertube_backoff * 2, MONITOR_INNERTUBE_BACKOFF_MAX)
            _mon_innertube_block_until = time.time() + _mon_innertube_backoff
            _mon_innertube_probe_at = _mon_innertube_block_until + random.uniform(0, 20)
        _mon_log_once("innertube-probe-fail",
                      f"Monitor: InnerTube is still failing ({error}); "
                      f"next probe in {_mon_short_delay(_mon_innertube_backoff)}.")
        return
    _mon_innertube_recover(cid, ids, time.time())


def _mon_run_discovery():
    """Primary InnerTube checks and fallback probes (single scheduling authority)."""
    now = time.time()
    if _mon_innertube_client() is None:
        return
    if _mon_innertube_tripped:
        _mon_innertube_breaker_tick(now)
        return
    primary, probes = _mon_claim_discovery(now)
    for cid in primary:
        if _mon_innertube_tripped:
            return          # a failure tripped the breaker: stop this tick's remaining calls
        _mon_innertube_primary_check(cid, now)
    for cid in probes:
        if _mon_innertube_tripped:
            return
        _mon_innertube_probe(cid, now)


def _mon_run_search():
    global _mon_search_block_until, _mon_next_search_at
    now = time.time()
    if now < _mon_search_block_until or now < _mon_next_search_at:
        return
    with _mon_lock:
        due = [cid for cid, ch in _mon_channels.items()
               if ch.get("active") and ch.get("source") == "api"]
        if not due:
            return
        due.sort(key=lambda c: (_mon_channels[c].get("last_search") or 0, c))
        cid = due[0]
        ch = _mon_channels[cid]
        event_type = ch.get("next_search_event") or "upcoming"
    # v0.3.5.1: before spending a search on this channel, make sure it still exists
    now2 = time.time()
    if now2 - (ch.get("last_exists_check") or 0) >= MONITOR_CHANNEL_CHECK_INTERVAL:
        if _mon_verify_channel(cid, ch, now2):
            return
    if ch.get("missing_since"):
        # YouTube said "no such channel" once: wait for the confirming check instead of searching; rotate to the next channel
        with _mon_lock:
            ch["last_search"] = now2
        return
    attempted = time.time()
    try:
        ids, project = _mon_search_discover(cid, event_type)
    except AllQuotasExhausted as qe:
        with _mon_lock:
            ch["search_note"] = "search quota used up until reset"
        _mon_search_block_until = time.time() + qe.wait_seconds + 5
        _mon_log_once("search-exhausted",
                      f"Monitor: every project's search.list allowance is used up. InnerTube retries continue; "
                      f"the API fallback resumes after 00:00 PT ({qe.utc_offset_label} UTC).")
        return
    except Exception as e:
        with _mon_lock:
            ch["search_fails"] = ch.get("search_fails", 0) + 1
            ch["search_note"] = f"error: {str(e)[:100]}"
            ch["last_search"] = attempted          # the pump rotates away from failing channels
        _mon_next_search_at = time.time() + MONITOR_SEARCH_INTERVAL + random.uniform(0, 15)
        add_log(f"Monitor: search.list failed for channel {_short_channel_id(cid)} ({e}). Will retry later.")
        return
    if project is None:
        # No request was sent (all projects capped locally); don't consume a turn.
        return
    with _mon_lock:
        ch.update(last_search=attempted, search_fails=0,
                  next_search_event="live" if event_type == "upcoming" else "upcoming",
                  search_note=f"{len(ids)} {event_type} found")
    _mon_next_search_at = time.time() + MONITOR_SEARCH_INTERVAL + random.uniform(0, 15)
    _mon_clear_once("search-exhausted")
    for vid in ids:
        _mon_add_candidate(vid, cid, "search")


# --- verification ---------------------------------------------------------
def _mon_uncertain(vid, rec, now):
    """Details missing/unclear: retry with growing delays; never discard permanently."""
    rec["attempts"] = rec.get("attempts", 0) + 1
    if rec["attempts"] >= MONITOR_CANDIDATE_MAX_ATTEMPTS:
        rec["cycles"] = rec.get("cycles", 0) + 1
        rec["attempts"] = 0
        if rec["cycles"] >= MONITOR_CANDIDATE_MAX_CYCLES:
            with _mon_lock:
                _mon_videos.pop(vid, None)    # forgotten, so a later InnerTube/search hit can start fresh
            return
        rec["next_check"] = now + MONITOR_CANDIDATE_COOLDOWN
        return
    rec["next_check"] = now + MONITOR_CANDIDATE_RETRY_DELAYS[min(rec["attempts"] - 1, len(MONITOR_CANDIDATE_RETRY_DELAYS) - 1)]


def _mon_stop_auto_stream(vid, reason):
    """Remove an auto-added stream (stops its listener). Manual Live-tab entries are never touched."""
    label = None
    with _streams_edit_lock:   # v0.3.5.1: load -> remove -> save without another thread's stale copy undoing it
        streams = load_streams()
        entry = streams.get(vid)
        if isinstance(entry, dict) and entry.get("auto"):
            label = entry.get("label") or vid
            _remove_stream_record(streams, vid)
            save_streams(streams)
    if label is not None:
        add_log(f"📡 Monitor: '{label}' ({vid}) {reason}. Listener stopped and removed from the Live list.")


def _mon_mark_ended(vid, rec, reason="ended"):
    with _mon_lock:
        was_tracked = rec.get("state") == "tracked"
        rec["state"] = "ended"
        rec["ended_at"] = time.time()
        rec.pop("next_check", None)
    if was_tracked or rec.get("auto_added"):
        _mon_stop_auto_stream(vid, reason)


def _mon_next_tracked_delay(rec, now):
    if rec.get("status") == "live" or rec.get("chat"):
        rec["chat_waits"] = 0
        return MONITOR_RECHECK_INTERVAL
    waits = rec.get("chat_waits", 0)
    rec["chat_waits"] = waits + 1
    sched = rec.get("scheduled_ts")
    if sched is not None and sched - now <= 3600:
        return MONITOR_RECHECK_INTERVAL        # starting within the hour (or overdue): watch closely
    top = 3 if (sched is not None and sched - now > 86400) else 2
    return MONITOR_CHAT_WAIT_DELAYS[min(waits, top)]


def _mon_apply(vid, rec, item):
    now = time.time()
    rec["errors"] = 0
    tracked = rec.get("state") == "tracked"
    if item is None:
        if tracked:
            rec["missing"] = rec.get("missing", 0) + 1
            if rec["missing"] >= 2:
                _mon_mark_ended(vid, rec, "is no longer available")
            else:
                rec["next_check"] = now + 60
        else:
            _mon_uncertain(vid, rec, now)
        return
    rec["missing"] = 0
    snippet = item.get("snippet") or {}
    lsd = item.get("liveStreamingDetails")
    lbc = snippet.get("liveBroadcastContent")
    title = (snippet.get("title") or "")[:100]
    cid = snippet.get("channelId") or rec.get("channel_id") or ""
    if lsd and (lsd.get("actualEndTime") or (lbc == "none" and lsd.get("actualStartTime"))):
        _mon_mark_ended(vid, rec, "has ended")
        return
    if lbc in ("live", "upcoming") and lsd:
        newly = not tracked
        sched = _mon_parse_time(lsd.get("scheduledStartTime"))
        rec.update(state="tracked", status=lbc, title=title or rec.get("title", ""), channel_id=cid,
                   scheduled_ts=sched, chat=bool(lsd.get("activeLiveChatId")), verified_at=now)
        rec["next_check"] = now + _mon_next_tracked_delay(rec, now)
        if newly:
            with _mon_lock:
                ch = _mon_channels.get(cid)
                if ch is not None:
                    ch["last_found"] = {"id": vid, "title": rec["title"], "at": now, "status": lbc}
            add_log(f"📡 Monitor: found {lbc} broadcast '{rec['title']}' ({vid}) via {rec.get('source', 'restore')}"
                    + ("" if rec["chat"] else " — waiting for its chat to open."))
        return
    if tracked and lbc in ("live", "upcoming"):
        rec["next_check"] = now + 60            # livestream details briefly missing: look again soon, don't end it
        return
    if tracked:
        _mon_mark_ended(vid, rec, "is no longer live or scheduled")
        return
    if lbc == "none" and not lsd:
        rec["strikes"] = rec.get("strikes", 0) + 1
        if rec["strikes"] >= 2:
            rec["state"] = "ordinary"          # confirmed upload/Short: never checked again
            rec.pop("next_check", None)
        else:
            rec["next_check"] = now + MONITOR_ORDINARY_CONFIRM_DELAY
        return
    _mon_uncertain(vid, rec, now)


def _mon_verify_due():
    now = time.time()
    with _mon_lock:
        due = [v for v, r in _mon_videos.items() if r.get("state") in ("candidate", "tracked") and r.get("next_check", 0) <= now]
        due.sort(key=lambda v: (0 if _mon_videos[v]["state"] == "tracked" else 1, _mon_videos[v].get("first_seen", 0)))
    fetched = False
    for i in range(0, min(len(due), MONITOR_VERIFY_BATCH * MONITOR_VERIFY_BATCHES_PER_TICK), MONITOR_VERIFY_BATCH):
        batch = due[i:i + MONITOR_VERIFY_BATCH]
        try:
            resp = call_with_quota_failover(
                lambda yt: yt.videos().list(part="snippet,liveStreamingDetails", id=",".join(batch)).execute(),
                "livestream status check",
            )
        except AllQuotasExhausted as qe:
            delay = min(qe.wait_seconds + 5, 3600)
            for vid in batch:
                if vid in _mon_videos:
                    _mon_videos[vid]["next_check"] = time.time() + delay
            _mon_log_once("general-exhausted", "Monitor: all API quotas are used up. Livestream checks pause until the 00:00 PT reset.")
            continue
        except Exception as e:
            for vid in batch:
                rec = _mon_videos.get(vid)
                if rec is not None:
                    rec["errors"] = rec.get("errors", 0) + 1
                    rec["next_check"] = time.time() + min(60 * (2 ** rec["errors"]), 1800)
            add_log(f"Monitor: livestream status check failed ({e}). Backing off and retrying.")
            continue
        fetched = True
        _mon_clear_once("general-exhausted")
        items = {it.get("id"): it for it in resp.get("items", []) if it.get("id")}
        for vid in batch:
            rec = _mon_videos.get(vid)
            if rec is not None:
                try:
                    _mon_apply(vid, rec, items.get(vid))
                except Exception as e:
                    add_log(f"Monitor: error handling video {vid}: {e}")
    if fetched:
        # Once per tick, after every batch: free the last response and its item
        # data, then trim the heap left behind by the JSON parsing.
        del resp
        del items
        _mon_release_memory()


# --- admission: cap, priority, duplicate protection -------------------------
def _mon_admit():
    now = time.time()
    with _mon_lock:
        # v0.3.6.1: dismissed records are included here too, so a stream removed from the Live tab and
        # then re-added BY HAND is recognised as manual (it used to stay "Listening" and count toward the cap).
        cands = [(v, r) for v, r in _mon_videos.items()
                 if r.get("state") == "tracked" and r.get("verified_at") and not r.get("manual")]
    if not cands:
        return
    streams = load_streams()
    for vid, rec in cands:
        entry = streams.get(vid)
        if isinstance(entry, dict) and not entry.get("auto"):
            rec["manual"] = True                  # added/edited by hand on the Live tab: the monitor never touches it
            rec.pop("dismissed", None)
        elif rec.get("auto_added") and entry is None and not rec.get("dismissed"):
            rec["dismissed"] = True               # removed from the Live tab: don't re-add until Start listener is tapped
            add_log(f"📡 Monitor: '{rec.get('title') or vid}' ({vid}) was removed from the Live tab — it will not be re-added unless you tap Start listener on the Channels tab.")
    cands = [(v, r) for v, r in cands if not r.get("manual") and not r.get("dismissed")]

    def running_upcoming():
        return sum(1 for v, r in cands if r.get("status") == "upcoming" and is_stream_running(v))

    cands.sort(key=lambda c: (0 if c[1].get("status") == "live" else 1, c[1].get("scheduled_ts") or 1e18, c[0]))
    upcoming_running = running_upcoming()
    started = 0
    for vid, rec in cands:
        rec["queued"] = False
        if not rec.get("chat") or is_stream_running(vid):
            continue
        if started >= MONITOR_STARTS_PER_TICK:
            break
        if rec.get("status") == "upcoming" and upcoming_running >= MAX_PRESTART_LISTENERS:
            rec["queued"] = True                  # waits for a free pre-start slot; live broadcasts never wait
            continue
        starts = rec.setdefault("starts", [])
        starts[:] = [t for t in starts if now - t < 3600]
        if len(starts) >= MONITOR_RESTART_LIMIT:
            _mon_log_once(f"restart-limit-{vid}", f"Monitor: '{rec.get('title') or vid}' ({vid}) keeps disconnecting; pausing restarts for now.")
            continue
        entry = streams.get(vid)
        if entry is None:
            label = (rec.get("title") or vid)[:60]
            new_entry = {"label": label, "channel_id": rec.get("channel_id", ""), "auto": True, "source": "monitor"}
            if not new_entry["channel_id"]:
                new_entry.pop("channel_id")
            with _streams_edit_lock:   # v0.3.5.1: add to a fresh copy so a removal that landed meanwhile isn't undone
                fresh = load_streams()
                if vid not in fresh:
                    fresh[vid] = new_entry
                    save_streams(fresh)
                streams = fresh
        else:
            label = entry.get("label") or rec.get("title") or vid
        cid = rec.get("channel_id")
        if cid and thememasterchat_manual_channel_patch.is_valid_channel_id(cid):
            thememasterchat_manual_channel_patch.set_manual_channel_id(vid, cid)
        if start_stream_listener(vid, label):
            rec["auto_added"] = True
            starts.append(now)
            started += 1
            if rec.get("status") == "upcoming":
                upcoming_running += 1
            _mon_clear_once(f"restart-limit-{vid}")
            add_log(f"📡 Monitor: listening to {rec.get('status')} broadcast '{label}' ({vid}).")


def _mon_bootstrap(streams):
    """Auto-added streams saved before a restart are handed back to the monitor (re-verified, then re-admitted under the cap)."""
    now = time.time()
    restored = 0
    with _mon_lock:
        for vid, data in (streams or {}).items():
            if isinstance(data, dict) and data.get("auto") and vid not in _mon_videos:
                _mon_videos[vid] = {
                    "state": "tracked", "status": "upcoming", "channel_id": data.get("channel_id", ""),
                    "title": data.get("label", ""), "chat": False, "auto_added": True,
                    "first_seen": now, "next_check": now, "errors": 0,
                }
                restored += 1
    if restored:
        add_log(f"Monitor: {restored} auto-added stream(s) from before the restart will be re-verified before reconnecting.")


def monitor_loop():
    add_log(f"📡 Channel monitor started (InnerTube {MONITOR_DISCOVERY_INTERVAL // 60} min primary, "
            f"search.list fallback every {MONITOR_SEARCH_INTERVAL // 60} min, "
            f"status re-check {MONITOR_RECHECK_INTERVAL // 60} min, pre-start listener cap {MAX_PRESTART_LISTENERS}).")
    while True:
        for step in (_mon_sync_channels, _mon_run_discovery, _mon_run_search, _mon_verify_due, _mon_admit):
            try:
                step()
            except Exception as e:
                add_log(f"Monitor error in {step.__name__}: {e}")
        time.sleep(MONITOR_TICK_SECONDS)


def start_channel_monitor(streams):
    global _mon_thread_started
    if _mon_thread_started:
        return
    _mon_thread_started = True
    _mon_bootstrap(streams)
    threading.Thread(target=monitor_loop, daemon=True).start()


def monitor_status_snapshot():
    """Everything the Channels tab shows, as plain JSON-able data."""
    now = time.time()
    saved = list_saved_channels()
    with _mon_lock:
        by_channel = {}
        upcoming_running = 0
        for vid, rec in _mon_videos.items():
            if rec.get("state") != "tracked":
                continue
            running = is_stream_running(vid)
            if rec.get("manual"):
                phase = "manual"
            elif running:
                phase = "listening"
            elif rec.get("dismissed"):
                phase = "dismissed"
            elif not rec.get("verified_at"):
                phase = "checking"
            elif not rec.get("chat"):
                phase = "waiting_chat"
            elif rec.get("queued"):
                phase = "queued"
            else:
                phase = "starting"
            if running and rec.get("status") == "upcoming" and not rec.get("manual"):
                upcoming_running += 1
            by_channel.setdefault(rec.get("channel_id", ""), []).append({
                "id": vid, "title": rec.get("title") or vid, "status": rec.get("status"),
                "scheduled": rec.get("scheduled_ts"), "phase": phase,
            })
        channels = []
        fallback_count = 0
        innertube_count = 0
        for c in saved:
            ch = _mon_channels.get(c["id"]) or {}
            source = ch.get("source", "innertube")
            if c["monitor"]:
                if source == "api":
                    fallback_count += 1
                else:
                    innertube_count += 1
            casts = sorted(by_channel.get(c["id"], []), key=lambda b: (0 if b["status"] == "live" else 1, b["scheduled"] or 1e18))
            channels.append({
                "id": c["id"], "name": c["name"], "handle": c["handle"], "monitor": c["monitor"],
                "monitor_note": c.get("monitor_note", ""),
                "source": source,
                "last_check": ch.get("last_check"),
                "next_check": ch.get("next_check") if c["monitor"] and source == "innertube" else None,
                "next_retry": ch.get("next_retry") if c["monitor"] and source == "api" else None,
                "last_error": ch.get("last_error", ""),
                "last_search": ch.get("last_search"),
                "search_event": ch.get("next_search_event", "upcoming"),
                "search_note": ch.get("search_note", ""),
                "last_found": ch.get("last_found"), "broadcasts": casts,
            })
        search_today = {name: quota_get(name, "search") for name, _ in _api_clients}
        search_next = _mon_next_search_at if _mon_next_search_at > now else None
        down_until = _mon_innertube_probe_at if _mon_innertube_tripped else None
        recovering = bool(_mon_innertube_recovering_until and now < _mon_innertube_recovering_until)
    with _quota_lock:
        exhausted = {k: True for k in _quota_exhausted_until}
    return {
        "now": now, "cap": MAX_PRESTART_LISTENERS, "prestart_running": upcoming_running,
        "search_today": search_today, "search_limit": SEARCH_DEFAULT_DAILY_CALLS,
        "search_exhausted": [n for n, _ in _api_clients if exhausted.get(f"{n}:search")],
        "search_next": search_next,
        "innertube_down_until": down_until,
        "innertube_recovering": recovering,
        "fallback_count": fallback_count,
        "innertube_count": innertube_count,
        "channels": channels,
    }


def _remove_running_marker():
    try:
        os.remove(RUNNING_MARKER_FILE)
    except OSError:
        pass


def startup_crash_report():
    """v0.3.7.1: say in the Logs tab how the previous run ended, then mark this run as running."""
    if PREVIOUS_RUN_CRASHED:
        add_log(f"⚠️ The previous run ended in a crash. Details are saved in {CRASH_FILE}.")
    elif PREVIOUS_RUN_UNCLEAN:
        add_log("⚠️ The previous run did not exit cleanly (it may have been killed or lost power).")
    if _crash_file_handle is None:
        add_log(f"Crash diagnostics could not start, so crashes will not be written to {CRASH_FILE}.")
    try:
        with open(RUNNING_MARKER_FILE, "w", encoding="utf-8") as f:
            f.write(f"pid {os.getpid()} started {int(time.time())}\n")
        atexit.register(_remove_running_marker)
    except OSError as e:
        add_log(f"Could not write {RUNNING_MARKER_FILE}: {e}")


def _handle_sigterm(signum, frame):
    # Handled like Ctrl+C / the panel's Stop button, so the normal shutdown path and every atexit hook
    # (quota counts, GitHub backups, logs) run before the process ends.
    raise KeyboardInterrupt


def install_sigterm_handler():
    try:
        signal.signal(signal.SIGTERM, _handle_sigterm)
    except (ValueError, OSError):
        pass   # not the main thread, or the platform has no SIGTERM


def main():
    """Load saved streams on startup and start a listener for each."""
    add_log("=" * 60)
    add_log("🤖 YouTube Bot Starting...")
    add_log("=" * 60)

    install_sigterm_handler()   # v0.3.7.1
    startup_crash_report()      # v0.3.7.1
    if not ADMIN_PASSWORD:      # v0.3.7.1: was a console-only print, which a cleared console loses
        add_log("⚠️ ADMIN_PASSWORD is not set: sudo mode is OFF, so /channels + /live + /moderation are OPEN to anyone who can reach the dashboard. Set ADMIN_PASSWORD to require a password.")

    quota_start()   # v0.3.6.0: load today's quota counts and start the saver / file watcher
    chatmbr_startup_notice()   # v0.3.7.0
    chat_link_startup_notice() # v0.3.7.0
    update_check_start()       # v0.3.7.0: background check for a newer version.json

    # Log whenever ThemeMasterChat has to fall back to a channel ID entered on /live
    # (i.e. ThemeMasterChat's automatic lookups failed for that video).
    thememasterchat_manual_channel_patch.set_manual_used_callback(
        lambda vid, cid: add_log(f"Automatic channel ID lookup failed for '{vid}' — using the manual channel ID instead.")
    )

    streams = load_streams()

    imported = import_stream_channels_once(streams)
    if imported:
        add_log(f"Imported {imported} channel ID(s) from saved streams into the Select Channel list.")

    if not streams:
        add_log("⚠️  No streams configured yet.")
        add_log("👉 Go to: localhost:10000/live")
        add_log("📝 Add a video ID there to start listening!")
    else:
        add_log(f"✅ Found {len(streams)} saved stream(s). Starting listeners...")

        # Register saved manual channel IDs BEFORE any listener starts, so ThemeMasterChat's
        # last-resort lookup can use them on the very first connection attempt.
        manual_count = 0
        for video_id, data in streams.items():
            manual_id = data.get('channel_id') if isinstance(data, dict) else None
            if manual_id and thememasterchat_manual_channel_patch.is_valid_channel_id(manual_id):
                thememasterchat_manual_channel_patch.set_manual_channel_id(video_id, manual_id)
                manual_count += 1
        if manual_count:
            add_log(f"Registered {manual_count} manual channel ID(s) from saved streams.")

        for video_id, data in streams.items():
            if isinstance(data, dict) and data.get('auto'):
                continue   # v0.3.2.0: auto-added streams are re-verified and reconnected by the channel monitor (respects the pre-start cap)
            label = data.get('label') or video_id
            start_stream_listener(video_id, label)

    start_channel_monitor(streams)

    # Keep the main thread alive; the HTTP server and stream listener
    # threads are all daemon threads doing the real work in the background.
    try:
        keepalive_passes = 0
        while True:
            time.sleep(60)
            keepalive_passes += 1
            if keepalive_passes % MODERATION_PRUNE_EVERY_PASSES == 0:
                try:
                    prune_moderation_state()
                except Exception as e:
                    add_log(f"Moderation state prune failed: {e}")
    except KeyboardInterrupt:   # Ctrl+C / the panel's Stop button: log one line and exit (keep this fast)
        add_log("🛑 Shutting down...")


# v0.3.3.2: start the HTTP server only after every module-level definition
# exists, so an early request can never reach a not-yet-defined helper.
threading.Thread(target=start_health_check_server, daemon=True).start()


if __name__ == "__main__":
    main()
