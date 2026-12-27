"""
core.py - shared logic used by main_server.py AND worker_server.py

  claim a task from MongoDB -> get link (Express API) -> download -> upload (BACKUP -> PUBLIC -> COPY) -> mark SUCCESS
"""
import asyncio
import json
import os
import shutil
import subprocess
import time

import requests

# Importing pyrogram on Python 3.14 needs an event loop (otherwise "no current event loop" error)
try:
    asyncio.get_event_loop()
except RuntimeError:
    asyncio.set_event_loop(asyncio.new_event_loop())

from pyrogram import Client
from pyrogram import utils as pyro_utils
from pyrogram.errors import MessageNotModified
from pyrogram.types import InlineKeyboardMarkup, InlineKeyboardButton

from config import *  # noqa: F401,F403  (all settings)
import db_mongo as db
import media
from db_mongo import extract_code, TERA_RE


# --- FIX: new big channel IDs (e.g. -1003980351378) ---
def _get_peer_type_new(peer_id: int) -> str:
    s = str(peer_id)
    if not s.startswith("-"):
        return "user"
    if s.startswith("-100"):
        return "channel"
    return "chat"


pyro_utils.get_peer_type = _get_peer_type_new

try:
    import tgcrypto  # noqa: F401
    print("🔐 tgcrypto found - fast encryption ON")
except ImportError:
    print("⚠️ tgcrypto not found! High CPU usage. Run `pip install tgcrypto`.")

os.makedirs(DOWNLOAD_ROOT, exist_ok=True)

# The bot that uploads everything (same BOT_TOKEN on every server, but a separate session file per server)
bot_app = Client(
    BOT_SESSION, api_id=API_ID, api_hash=API_HASH, bot_token=BOT_TOKEN,
    workers=2, max_concurrent_transmissions=1
)

BOT_USERNAME = ""
CURRENT_TASK = "Idle"

# /li links sent in a private chat (handled by the main server only, before the DB queue)
CUSTOM_QUEUE = asyncio.Queue()


class TooBig(Exception):
    """Raised to stop a download midway when the file exceeds MAX_SIZE_MB"""
    pass


# --- LOGGING ---
def write_log_file(text):
    try:
        clean = text.replace("**", "").replace("`", "")
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] [{WORKER_NAME}] {clean}\n")
    except Exception as e:
        print(f"⚠️ Could not write log file: {e}")


LOG_QUEUE = asyncio.Queue(maxsize=1000)


async def notify_admins(text):
    """Save to the text file, then queue for LOG_CHANNEL (no blocking, no flood)"""
    write_log_file(text)
    try:
        LOG_QUEUE.put_nowait(f"{text}\n🖥️ {WORKER_NAME}")
    except asyncio.QueueFull:
        pass


async def log_channel_worker():
    while True:
        text = await LOG_QUEUE.get()
        try:
            await bot_app.send_message(LOG_CHANNEL, text)
        except Exception as e:
            print(f"⚠️ Could not send message to log channel: {e}")
        await asyncio.sleep(3.5)


async def log_file_sender():
    """If bot_log.txt has changed, send it to LOG_CHANNEL as a document"""
    last_size = -1
    while True:
        await asyncio.sleep(LOG_FILE_INTERVAL)
        try:
            if not os.path.exists(LOG_FILE):
                continue
            size = os.path.getsize(LOG_FILE)
            if size == 0 or size == last_size:
                continue
            await bot_app.send_document(
                LOG_CHANNEL, LOG_FILE,
                caption=f"📝 Bot log [{WORKER_NAME}] ({time.strftime('%Y-%m-%d %H:%M')})"
            )
            last_size = size
        except Exception as e:
            print(f"⚠️ Could not send log file to channel: {e}")


# --- HELPERS ---
async def upload_throttler(current, total):
    await asyncio.sleep(UPLOAD_THROTTLE)


def get_file_size_string(file_path):
    size_bytes = os.path.getsize(file_path)
    size_mb = size_bytes / (1024 * 1024)
    return f"{size_mb:.2f} MB"


def get_video_duration(file_path):
    try:
        cmd = ['ffprobe', '-v', 'quiet', '-print_format', 'json', '-show_format', file_path]
        if shutil.which("nice"):
            cmd = ['nice', '-n', '19'] + cmd
        result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=60)
        data = json.loads(result.stdout)
        if 'format' in data and 'duration' in data['format']:
            return int(float(data['format']['duration']))
    except Exception:
        pass

    try:
        from hachoir.metadata import extractMetadata
        from hachoir.parser import createParser
        parser = createParser(file_path)
        if parser:
            with parser:
                metadata = extractMetadata(parser)
                if metadata and metadata.has("duration"):
                    return metadata.get("duration").seconds
    except Exception:
        pass

    return 0


def format_duration(seconds):
    if not seconds or seconds <= 0:
        return "N/A"
    seconds = int(seconds)
    mins, secs = divmod(seconds, 60)
    hours, mins = divmod(mins, 60)
    if hours > 0:
        return f"{hours:02d}:{mins:02d}:{secs:02d}"
    return f"{mins:02d}:{secs:02d}"


def extract_filename_and_ext(url, identifier):
    try:
        clean_url = url.split('?')[0]
        name = clean_url.split('/')[-1]
        for ext in VALID_EXTENSIONS:
            if name.lower().endswith(ext):
                return name, ext
    except Exception:
        pass
    return f"Video_{identifier}.mp4", ".mp4"


def build_copy_caption(infos, link):
    """File name / size / duration ... පහළින් Server name සහ TeraBox link (කවදාවත් කැපෙන්නේ නෑ)"""
    body = "\n\n".join(
        f"📁 **File Name:** `{it['name']}`\n📊 **Size:** `{it['size']}`\n⏱️ **Duration:** `{format_duration(it['dur'])}`"
        for it in infos
    )
    footer = f"\n\n🖥️ **Server:** `{WORKER_NAME}`\n🔗 **TeraBox:** {link}"
    limit = 1024 - len(footer)
    if len(body) > limit:
        body = body[:limit].rsplit("\n", 1)[0]
    return body + footer


def find_terabox_link(text_content):
    match = TERA_RE.search(text_content or "")
    if match:
        return match.group(0)
    return None


async def upload_file(chat_id, file_path, caption, duration):
    """Upload as a video, or as a document if that fails. Returns (message, kind)."""
    try:
        sent = await bot_app.send_video(
            chat_id,
            file_path,
            duration=duration,
            caption=caption,
            supports_streaming=file_path.lower().endswith(".mp4"),
            progress=upload_throttler
        )
        return sent, "video"
    except Exception as e:
        print(f"⚠️ send_video fail ({e}) -> document")

    sent = await bot_app.send_document(chat_id, file_path, caption=caption, progress=upload_throttler)
    return sent, "document"


async def upload_with_timeout(chat_id, file_path, caption, duration):
    try:
        return await asyncio.wait_for(upload_file(chat_id, file_path, caption, duration), UPLOAD_TIMEOUT)
    except asyncio.TimeoutError:
        raise RuntimeError(f"Upload timed out ({UPLOAD_TIMEOUT // 60} min)")


async def send_by_id(chat_id, file_id, kind, caption, duration=0):
    if kind == "video":
        return await bot_app.send_video(chat_id, file_id, duration=duration, caption=caption, supports_streaming=True)
    return await bot_app.send_document(chat_id, file_id, caption=caption)


def file_id_of(message):
    for attr in ("video", "document", "animation"):
        media = getattr(message, attr, None)
        if media:
            return media.file_id
    return None


async def resolve_channels():
    """Workers: resolve every channel once (fills the peer cache). Sends no messages."""
    for name, cid in [("SOURCE", SOURCE_CHANNEL), ("BACKUP", BACKUP_CHANNEL), ("PUBLIC", PUBLIC_TARGET),
                      ("COPY", COPY_TARGET), ("COPY 2", COPY_TARGET_2), ("LOG", LOG_CHANNEL)]:
        try:
            chat = await bot_app.get_chat(cid)
            print(f"✅ {name}: {chat.title}")
        except Exception as e:
            print(f"❌ No access to {name} ({cid}): {e}")


# --- WEB APP URL (made by the main server, stored in MongoDB, read by everyone) ---
async def get_webapp(force=False):
    """Read the web app URL from the DB. force=True asks the main server to make a fresh one."""
    ctl = await db.get_setting("webapp")
    old_ts = ctl.get("updated_at", 0)
    if force or not ctl.get("url"):
        await db.set_setting("webapp", refresh_requested=True)
        for _ in range(30):  # wait up to ~90s for the main server
            await asyncio.sleep(3)
            ctl = await db.get_setting("webapp")
            if ctl.get("url") and ctl.get("updated_at", 0) > old_ts:
                break
    url = ctl.get("url")
    if not url:
        raise RuntimeError("Web app URL is not in the DB yet (is the main server running?)")
    return url


async def get_direct_files(share_link, retries=2):
    """Get a list of download links (name, url, cookie, ...) from the Express API"""
    headers = {
        "Authorization": f"Bearer {EXPRESS_API_SECRET}",
        "Content-Type": "application/json",
        "bypass-tunnel-reminder": "true",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
    }

    for attempt in range(1, retries + 1):
        try:
            webapp_url = await get_webapp(attempt > 1)
            payload = {
                "shareLink": share_link,
                "webappUrl": webapp_url,
                "action": "get_terabox_files"
            }

            print(f"🚀 Requesting TeraBox files from Express API (Attempt #{attempt})...")
            response = await asyncio.to_thread(
                requests.post, EXPRESS_API_URL, json=payload, headers=headers, timeout=420
            )

            if response.status_code == 200:
                data = response.json()
                files = data.get("data", {}).get("files", [])
                if data.get("success") and files:
                    return files
                else:
                    print(f"⚠️ API Response returned no files: {data}")
            else:
                print(f"⚠️ API Response Error Code: {response.status_code} | {response.text[:200]}")

        except Exception as e:
            print(f"⚠️ Extraction Attempt {attempt} Error: {e}")

        if attempt < retries:
            await asyncio.sleep(2)

    return None


def download_video(entry, file_path, max_tries=6):
    """Download a link returned by the API. Resumes (Range) if the connection drops.
    Raises TooBig if it exceeds MAX_SIZE_MB."""
    base_headers = {
        'User-Agent': entry.get("userAgent") or 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
    }
    if entry.get("referer"):
        base_headers['Referer'] = entry["referer"]
    if entry.get("cookie"):
        base_headers['Cookie'] = entry["cookie"]

    file_name = os.path.basename(file_path)
    downloaded = 0
    last_err = None

    for attempt in range(1, max_tries + 1):
        headers = dict(base_headers)
        if downloaded > 0:
            headers["Range"] = f"bytes={downloaded}-"
        try:
            with requests.get(entry["url"], headers=headers, stream=True, timeout=(20, 60)) as r:
                r.raise_for_status()
                if downloaded > 0 and r.status_code == 206:
                    mode = "ab"
                else:
                    mode = "wb"
                    downloaded = 0

                clen = int(r.headers.get("Content-Length") or 0)
                total_size = downloaded + clen if clen else 0
                if total_size > MAX_SIZE_BYTES:
                    raise TooBig(f"{file_name} > {MAX_SIZE_MB}MB")

                with open(file_path, mode) as f:
                    for chunk in r.iter_content(chunk_size=262144):
                        if not chunk:
                            continue
                        downloaded += len(chunk)
                        if downloaded > MAX_SIZE_BYTES:
                            raise TooBig(f"{file_name} > {MAX_SIZE_MB}MB")
                        f.write(chunk)
                        if CHUNK_DELAY:
                            time.sleep(CHUNK_DELAY)

            if total_size and downloaded < total_size:
                raise requests.exceptions.ChunkedEncodingError(f"incomplete {downloaded}/{total_size}")
            return

        except TooBig:
            raise
        except (requests.exceptions.ChunkedEncodingError,
                requests.exceptions.ConnectionError,
                requests.exceptions.Timeout) as e:
            last_err = e
            print(f"⚠️ Download interrupted at {downloaded / 1048576:.0f} MB (try {attempt}/{max_tries}) -> resuming")
            time.sleep(3)

    raise RuntimeError(f"Download failed after {max_tries} tries: {str(last_err)[:80]}")


# --- CORE PROCESSING ---
async def process_video_task(identifier, link, is_custom=False, custom_chat_id=None, from_li=False, has_media=False):
    code = extract_code(link)
    if not code:
        if not is_custom:
            await db.mark_processed(identifier, link, "INVALID_LINK")
        return

    # --- ⏭️ STRICT DUPLICATE CHECK (channel posts only, not /li custom links) ---
    if not is_custom and not from_li:
        existing_file_id = await db.get_existing_file_ids(code)
        if existing_file_id:
            print(f"⏭️ [DUPLICATE DETECTED] Video Code already processed. Skipping Msg #{identifier} entirely!")
            await db.mark_processed(identifier, link, "SKIPPED_DUPLICATE", file_id=existing_file_id)
            await notify_admins(f"⏭️ **Msg #{identifier}** skipped (Duplicate)\n🔗 `{link}`")
            return

    print(f"\n[+] Processing {'Custom Link' if is_custom else f'Msg #{identifier}'}: {link}")
    out_dir = os.path.join(DOWNLOAD_ROOT, str(identifier))

    try:
        file_entries = await get_direct_files(link)
        if not file_entries:
            raise RuntimeError("API returned no download link")

        os.makedirs(out_dir, exist_ok=True)
        total_files = len(file_entries)
        infos = []
        file_ids = []
        too_big = []

        # ONE FILE AT A TIME: download -> upload -> delete from disk.
        for n, entry in enumerate(file_entries, 1):
            api_name = os.path.basename(entry.get("name") or "")
            if api_name:
                filename = api_name
            else:
                filename, _ = extract_filename_and_ext(entry["url"], f"{identifier}_{n}")
            file_path = os.path.join(out_dir, filename)

            try:
                print(f"⏬ [DOWNLOAD] ({n}/{total_files}) -> {filename}")
                await asyncio.to_thread(download_video, entry, file_path)
                print(f"✅ [DOWNLOADED] {filename} ({get_file_size_string(file_path)})")

                dur = await asyncio.to_thread(get_video_duration, file_path)
                it = {
                    "path": file_path,
                    "name": filename,
                    "size": get_file_size_string(file_path),
                    "dur": dur
                }

                if is_custom:
                    caption = f"🎬 **Downloaded Video**\n\n📁 `{it['name']}`\n📊 `{it['size']}`\n🖥️ **Server:** `{WORKER_NAME}`"
                    await upload_with_timeout(custom_chat_id, it["path"], caption, it["dur"])
                else:
                    caption = f"🎬 **Downloaded from Msg #{identifier}**"
                    if total_files > 1:
                        caption += f" ({n}/{total_files})"
                    caption += f"\n\n📁 **File Name:** `{it['name']}`\n📊 **Size:** `{it['size']}`"
                    caption += f"\n🖥️ **Server:** `{WORKER_NAME}`"

                    print(f"📤 Backup upload {n}/{total_files}...")
                    sent, kind = await upload_with_timeout(BACKUP_CHANNEL, it["path"], caption, it["dur"])
                    fid = file_id_of(sent)
                    if not fid:
                        raise RuntimeError("Telegram did not return a file_id")
                    file_ids.append(fid)

                    try:
                        await send_by_id(PUBLIC_TARGET, fid, kind, caption, it["dur"])
                    except Exception as e:
                        print(f"⚠️ Public Target Error: {e}")

                infos.append(it)

            except TooBig as e:
                print(f"⏭️ [TOO BIG] {e}")
                too_big.append(filename)
                if not is_custom:
                    await notify_admins(f"⏭️ **Msg #{identifier}** - file skipped (larger than {MAX_SIZE_MB}MB)\n📁 `{filename}`\n🔗 `{link}`")

            finally:
                try:
                    os.remove(file_path)
                except OSError:
                    pass

        if too_big and not infos:
            raise TooBig(", ".join(too_big))

        if is_custom:
            if too_big:
                await bot_app.send_message(custom_chat_id, f"⏭️ Skipped (larger than {MAX_SIZE_MB}MB): {', '.join(too_big)}")
            print("✅ Custom video(s) sent")
            return

        bot_start_link = f"https://t.me/{BOT_USERNAME}?start=get_{identifier}"
        reply_markup = InlineKeyboardMarkup([
            [InlineKeyboardButton("🎬 Watch / Get Video", url=bot_start_link)]
        ])

        copy_caption = build_copy_caption(infos, link)

        if not from_li:
            try:
                await bot_app.edit_message_reply_markup(SOURCE_CHANNEL, identifier, reply_markup=reply_markup)
            except MessageNotModified:
                pass
            except Exception as e:
                if "MESSAGE_AUTHOR_REQUIRED" not in str(e):
                    print(f"⚠️ Edit Source Error: {e}")

        # link එකට අදාළ img / video / gif message එක හරියටම හොයනවා (msg number එක විශ්වාස කරන්නේ නෑ)
        try:
            found = await media.resolve(bot_app, identifier, link)
        except Exception as e:
            print(f"⚠️ Media search error: {e}")
            await notify_admins(f"⚠️ **Msg #{identifier}** media search error: `{str(e)[:150]}`")
            found = None
        media_id = found["media_msg_id"] if found else None
        if not media_id:
            await notify_admins(f"ℹ️ **Msg #{identifier}** - no img/video/gif for this link, sending text only\n🔗 `{link}`")

        for target in COPY_TARGETS:
            try:
                if media_id:
                    await bot_app.copy_message(
                        target,
                        SOURCE_CHANNEL,
                        media_id,
                        caption=copy_caption,
                        reply_markup=reply_markup
                    )
                else:
                    await bot_app.send_message(target, copy_caption, reply_markup=reply_markup,
                                               disable_web_page_preview=True)
            except Exception as e:
                print(f"❌ Copy Target Error ({target}): {e}")
                await notify_admins(f"❌ Could not send to **{target}** (Msg #{identifier}):\n`{e}`")

        await db.mark_processed(identifier, link, "SUCCESS", file_id=",".join(file_ids), uploader="new")
        print(f"✅ SUCCESS Msg #{identifier} ({len(file_ids)} file)")

    except TooBig as e:
        print(f"⏭️ [TOO BIG] Download cancelled: {e}")
        if is_custom:
            await bot_app.send_message(custom_chat_id, f"⏭️ File is larger than {MAX_SIZE_MB}MB, download stopped.")
        else:
            await db.mark_processed(identifier, link, "SKIPPED_TOO_BIG")
            await notify_admins(f"⏭️ **Msg #{identifier}** skipped (larger than {MAX_SIZE_MB}MB)\n🔗 `{link}`")

    except Exception as e:
        print(f"❌ ERROR: {e}")
        if not is_custom:
            await db.mark_processed(identifier, link, f"ERROR: {str(e)[:30]}")
            await notify_admins(f"❌ Error while processing **Msg #{identifier}**:\n`{str(e)[:200]}`")
        else:
            await bot_app.send_message(custom_chat_id, f"❌ Error: {e}")

    finally:
        shutil.rmtree(out_dir, ignore_errors=True)


# --- QUEUE WORKER (takes tasks from MongoDB) ---
async def _heartbeat(msg_id):
    while True:
        await asyncio.sleep(HEARTBEAT_SECONDS)
        try:
            await db.touch(msg_id, WORKER_NAME)
        except Exception as e:
            print(f"⚠️ Heartbeat error: {e}")


async def _run_db_task(doc):
    msg_id = doc["_id"]
    hb = asyncio.create_task(_heartbeat(msg_id))
    try:
        await process_video_task(
            msg_id,
            doc.get("link") or "",
            from_li=bool(doc.get("from_li")),
            has_media=bool(doc.get("has_media")),
        )
    except Exception as e:
        print(f"Worker Error: {e}")
        try:
            await db.set_status(msg_id, f"ERROR: {str(e)[:30]}")
        except Exception:
            pass
    finally:
        hb.cancel()

    # safety net: never leave a finished task as PROCESSING
    try:
        await db.finish_if_processing(msg_id, WORKER_NAME, "ERROR: no result")
        # process වෙද්දී source message එක edit වෙලා අලුත් link එකක් ආවා නම් ඒකත් queue කරනවා
        relink = (await db.get_message(msg_id) or {}).get("relink")
        if relink:
            await db.apply_relink(msg_id, relink)
    except Exception:
        pass


async def worker_loop(process_db_queue=True):
    global CURRENT_TASK
    while True:
        try:
            if await db.is_paused():
                await asyncio.sleep(5)
                continue

            custom = None
            try:
                custom = CUSTOM_QUEUE.get_nowait()
            except asyncio.QueueEmpty:
                pass

            if custom:
                CURRENT_TASK = f"custom #{custom['id']}"
                print("👷‍♂️ Processing Priority Custom Link...")
                try:
                    await process_video_task(custom["id"], custom["link"], is_custom=True,
                                             custom_chat_id=custom["chat_id"])
                except Exception as e:
                    print(f"Worker Error (custom): {e}")
            elif process_db_queue:
                doc = await db.claim_next(WORKER_NAME)
                if not doc:
                    await asyncio.sleep(IDLE_POLL_SECONDS)
                    continue
                CURRENT_TASK = f"channel #{doc['_id']}"
                print(f"👷‍♂️ [{WORKER_NAME}] Claimed Msg #{doc['_id']}")
                await _run_db_task(doc)
            else:
                await asyncio.sleep(IDLE_POLL_SECONDS)
                continue

        except Exception as e:
            # e.g. MongoDB unreachable -> wait and try again
            print(f"Worker Error: {e}")
            await asyncio.sleep(10)
            continue

        CURRENT_TASK = "Idle"
        await asyncio.sleep(TASK_DELAY)


async def reaper_loop():
    """Tasks of a crashed server (no heartbeat for LEASE_MINUTES) go back to PENDING."""
    while True:
        try:
            n = await db.reap_stale(LEASE_MINUTES * 60)
            if n:
                print(f"♻️ {n} stuck task(s) put back to PENDING")
                await notify_admins(f"♻️ {n} stuck task(s) put back to the queue")
        except Exception as e:
            print(f"⚠️ Reaper error: {e}")
        await asyncio.sleep(300)