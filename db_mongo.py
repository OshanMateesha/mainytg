"""
db_mongo.py - the shared MongoDB layer (replaces processed.db / SQLite).

Collections
  messages : one document per channel message   (_id = Telegram msg_id)
  settings : small shared values (web app URL, global pause flag)
  links    : one document per TeraBox code (_id = code, never duplicated)
             -> msg_id (link message), media_msg_id (img / video / gif message)
  searches : workers asking server 1 to search the source channel

Status flow
  PENDING -> PROCESSING (worker=serverN) -> SUCCESS
                                         -> ERROR... / SKIPPED_TOO_BIG / SKIPPED_DUPLICATE ...

Every public function is async (the blocking pymongo call runs in a thread),
so the bot's event loop is never blocked by the network.
"""
import asyncio
import functools
import re
import threading
import time

from pymongo import MongoClient, ASCENDING, DESCENDING, ReturnDocument

from config import MONGO_URI, MONGO_DB

TERA_RE = re.compile(r"https?://(?:[\w-]+\.)*[\w-]*tera[\w-]*\.\w+/s/([\w-]+)", re.I)

# A link whose code has one of these statuses is never downloaded again
DONE_STATUSES = ("INDEXED", "SUCCESS", "SKIPPED_DUPLICATE", "PENDING", "PROCESSING", "SKIPPED_TOO_BIG")
FAILED_STATUSES = ("FAILED_EXTRACT", "INVALID_LINK", "CANCELLED")


def extract_code(link):
    if not link:
        return None
    match = TERA_RE.search(link)
    if match:
        return match.group(1)
    return None


def _is_failed(status):
    s = status or ""
    return s.startswith("ERROR") or s in FAILED_STATUSES


def _failed_filter():
    return {"$or": [{"status": {"$regex": "^ERROR"}}, {"status": {"$in": list(FAILED_STATUSES)}}]}


# --- connection ---
_client = None
_lock = threading.Lock()


def _db():
    global _client
    if _client is None:
        with _lock:
            if _client is None:
                _client = MongoClient(
                    MONGO_URI,
                    serverSelectionTimeoutMS=20000,
                    connectTimeoutMS=20000,
                    retryWrites=True,
                )
    return _client[MONGO_DB]


def col():
    return _db()["messages"]


def settings():
    return _db()["settings"]


def links():
    return _db()["links"]


def searches():
    return _db()["searches"]


def _aio(fn):
    """Run a blocking DB function in a thread. `wrapper.sync` is the plain version (for scripts)."""
    @functools.wraps(fn)
    async def wrapper(*args, **kwargs):
        return await asyncio.to_thread(fn, *args, **kwargs)
    wrapper.sync = fn
    return wrapper


def _now():
    return time.time()


# --- setup ---
@_aio
def init_db():
    c = col()
    c.create_index([("code", ASCENDING)])
    c.create_index([("status", ASCENDING), ("priority", DESCENDING), ("_id", ASCENDING)])
    c.create_index([("status", ASCENDING), ("heartbeat_at", ASCENDING)])
    links().create_index([("msg_id", ASCENDING)])
    return c.estimated_document_count()


# --- write helpers ---
@_aio
def mark_processed(msg_id, link, status="SUCCESS", file_id="", uploader="",
                   from_li=None, has_media=None, priority=None):
    """Create or update a row (only the given fields change; flags are kept if not given)."""
    now = _now()
    sets = {
        "link": link or "",
        "code": extract_code(link),
        "status": status,
        "target_file_id": file_id or "",
        "uploader": uploader or "",
        "updated_at": now,
    }
    if from_li is not None:
        sets["from_li"] = bool(from_li)
    if has_media is not None:
        sets["has_media"] = bool(has_media)
    if priority is not None:
        sets["priority"] = int(priority)
    update = {"$set": sets}
    if status == "PENDING":
        update["$unset"] = {"worker": "", "heartbeat_at": ""}
    col().update_one({"_id": msg_id}, update, upsert=True)


@_aio
def mark_if_absent(msg_id, link, status, from_li=False, has_media=False, priority=0):
    """Insert only if the row does not exist yet (atomic). Returns True if this call inserted it."""
    now = _now()
    res = col().update_one(
        {"_id": msg_id},
        {"$setOnInsert": {
            "link": link or "",
            "code": extract_code(link),
            "status": status,
            "target_file_id": "",
            "uploader": "",
            "from_li": bool(from_li),
            "has_media": bool(has_media),
            "priority": int(priority),
            "updated_at": now,
        }},
        upsert=True,
    )
    return res.upserted_id is not None


@_aio
def set_status(msg_id, status):
    col().update_one(
        {"_id": msg_id},
        {"$set": {"status": status, "updated_at": _now()},
         "$setOnInsert": {"link": "", "code": None, "target_file_id": "", "uploader": "", "priority": 0}},
        upsert=True,
    )


# --- read helpers ---
@_aio
def get_message_status(msg_id):
    d = col().find_one({"_id": msg_id}, {"status": 1})
    return d.get("status") if d else None


@_aio
def is_link_already_processed(link):
    code = extract_code(link)
    if not code:
        return False
    return col().find_one({"code": code, "status": {"$in": list(DONE_STATUSES)}}, {"_id": 1}) is not None


@_aio
def get_existing_file_ids(code):
    d = col().find_one(
        {"code": code,
         "status": {"$in": ["SUCCESS", "SKIPPED_DUPLICATE"]},
         "target_file_id": {"$nin": [None, ""]}},
        {"target_file_id": 1},
    )
    return d.get("target_file_id") if d else None


@_aio
def get_file_ids_by_msg(msg_id, legacy=False):
    """file_ids of a message as a list. legacy=False -> uploaded by the new bot; legacy=True -> by the old bot."""
    d = col().find_one({"_id": msg_id}, {"target_file_id": 1, "uploader": 1})
    if not d:
        return []
    is_new = (d.get("uploader") or "") == "new"
    if is_new == legacy:
        return []
    return [x for x in (d.get("target_file_id") or "").split(",") if x]


@_aio
def get_failed_messages():
    return [(d["_id"], d.get("status", "")) for d in col().find(_failed_filter(), {"status": 1}).sort("_id", ASCENDING)]


@_aio
def get_max_processed_msg_id():
    d = col().find_one({}, {"_id": 1}, sort=[("_id", DESCENDING)])
    return d["_id"] if d else 0


@_aio
def get_stats():
    counts = {"success": 0, "pending": 0, "processing": 0, "failed": 0}
    for row in col().aggregate([{"$group": {"_id": "$status", "n": {"$sum": 1}}}]):
        status, n = row["_id"], row["n"]
        if status in ("SUCCESS", "SKIPPED_DUPLICATE"):
            counts["success"] += n
        elif status == "PENDING":
            counts["pending"] += n
        elif status == "PROCESSING":
            counts["processing"] += n
        elif _is_failed(status):
            counts["failed"] += n
    return counts


@_aio
def get_processing():
    return list(col().find({"status": "PROCESSING"}, {"worker": 1, "heartbeat_at": 1}).sort("_id", ASCENDING))


# --- queue (the important part) ---
@_aio
def claim_next(worker):
    """Atomically take the next PENDING task and mark it PROCESSING for this worker.
    Two servers can never get the same row."""
    now = _now()
    return col().find_one_and_update(
        {"status": "PENDING"},
        {"$set": {"status": "PROCESSING", "worker": worker, "heartbeat_at": now, "updated_at": now}},
        sort=[("priority", DESCENDING), ("_id", ASCENDING)],
        return_document=ReturnDocument.AFTER,
    )


@_aio
def touch(msg_id, worker):
    """Heartbeat: tells the others 'this task is still being worked on'."""
    col().update_one({"_id": msg_id, "status": "PROCESSING", "worker": worker},
                     {"$set": {"heartbeat_at": _now()}})


@_aio
def finish_if_processing(msg_id, worker, status):
    """Safety net: if a task is still PROCESSING after the worker finished with it, give it a final status."""
    col().update_one({"_id": msg_id, "status": "PROCESSING", "worker": worker},
                     {"$set": {"status": status, "updated_at": _now()}})


@_aio
def release_worker_claims(worker):
    """On start/stop: this worker's unfinished tasks go back to PENDING."""
    res = col().update_many(
        {"status": "PROCESSING", "worker": worker},
        {"$set": {"status": "PENDING", "updated_at": _now()}, "$unset": {"worker": "", "heartbeat_at": ""}},
    )
    return res.modified_count


@_aio
def reap_stale(lease_seconds):
    """Tasks whose server stopped sending heartbeats go back to PENDING."""
    now = _now()
    res = col().update_many(
        {"status": "PROCESSING", "heartbeat_at": {"$lt": now - lease_seconds}},
        {"$set": {"status": "PENDING", "updated_at": now}, "$unset": {"worker": "", "heartbeat_at": ""}},
    )
    return res.modified_count


@_aio
def cancel_pending():
    res = col().update_many({"status": "PENDING"}, {"$set": {"status": "CANCELLED", "updated_at": _now()}})
    return res.modified_count


@_aio
def requeue_failed():
    res = col().update_many(
        _failed_filter(),
        {"$set": {"status": "PENDING", "updated_at": _now()}, "$unset": {"worker": "", "heartbeat_at": ""}},
    )
    return res.modified_count


# --- link index (code -> message ids) ---
@_aio
def save_link(code, link, msg_id, media_msg_id=None, media_type=None):
    """One row per code. A post that has media is never replaced by another post without media."""
    old = links().find_one({"_id": code})
    if old and old["msg_id"] != msg_id and old.get("media_msg_id"):
        return
    if old and old["msg_id"] != msg_id and not media_msg_id:
        return
    links().update_one(
        {"_id": code},
        {"$set": {"link": link, "msg_id": msg_id, "media_msg_id": media_msg_id,
                  "media_type": media_type, "updated_at": _now()}},
        upsert=True,
    )


@_aio
def get_link(code):
    return links().find_one({"_id": code})


@_aio
def drop_links_of_msg(msg_id, keep_codes=()):
    """The message was edited / deleted: forget codes it no longer has."""
    links().delete_many({"msg_id": msg_id, "_id": {"$nin": list(keep_codes)}})


@_aio
def get_message(msg_id):
    return col().find_one({"_id": msg_id})


@_aio
def apply_relink(msg_id, link):
    """A message was edited to a new link while its old link was being processed."""
    col().update_one(
        {"_id": msg_id},
        {"$set": {"link": link, "code": extract_code(link), "status": "PENDING", "updated_at": _now()},
         "$unset": {"relink": "", "worker": "", "heartbeat_at": ""}},
    )


@_aio
def set_fields(msg_id, **fields):
    col().update_one({"_id": msg_id}, {"$set": fields})


# --- search requests (worker -> server 1) ---
@_aio
def request_search(code, full_scan):
    searches().update_one({"_id": code},
                          {"$set": {"done": False, "full_scan": full_scan, "result": None}}, upsert=True)


@_aio
def get_search(code):
    return searches().find_one({"_id": code})


@_aio
def next_search():
    return searches().find_one({"done": False})


@_aio
def finish_search(code, result):
    searches().update_one({"_id": code}, {"$set": {"done": True, "result": result}})


# --- shared settings ---
@_aio
def get_setting(key):
    return settings().find_one({"_id": key}) or {}


@_aio
def set_setting(key, **fields):
    settings().update_one({"_id": key}, {"$set": fields}, upsert=True)


async def is_paused():
    return bool((await get_setting("control")).get("paused", False))


async def set_paused(flag):
    await set_setting("control", paused=bool(flag))
