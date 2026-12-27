"""
main_server.py  -  SERVER 1

  * listens to SOURCE_CHANNEL and saves every new TeraBox link into MongoDB (PENDING)
  * answers the bot commands (!q, !retry, /start get_<id> ...)
  * makes the web app URL and stores it in MongoDB (workers read it from there)
  * also works as a normal worker (set RUN_WORKER_ON_MAIN=0 in config.py to turn that off)

Only THIS server uses user_session.session (the user account). Never copy it to another server.
"""
import core  # keep this FIRST: sets up the event loop + pyrogram patch
import asyncio
import os
import shutil
import time

from pyrogram import Client, filters, idle

from config import *  # noqa: F401,F403
import db_mongo as db
import media
from core import (
    bot_app, notify_admins, log_channel_worker, log_file_sender, worker_loop, reaper_loop,
    find_terabox_link, CUSTOM_QUEUE,
)

# Old bot keeps its old session file ("bot_session") and only answers /start get_<id> for old videos
legacy_app = Client(
    "bot_session", api_id=API_ID, api_hash=API_HASH, bot_token=LEGACY_BOT_TOKEN,
    workers=1, max_concurrent_transmissions=1
)
user_app = Client(
    "user_session", api_id=API_ID, api_hash=API_HASH,
    workers=2, max_concurrent_transmissions=1
)

if ADMIN_IDS:
    admin_only = filters.user(ADMIN_IDS) | filters.chat(SOURCE_CHANNEL)
else:
    admin_only = filters.all

CMD_CHAT = filters.private | filters.chat(SOURCE_CHANNEL)

# check-then-insert must not run twice at the same time (same link posted twice quickly)
ENQUEUE_LOCK = asyncio.Lock()


# --- MESSAGE HELPERS ---
def find_link_in_message(message):
    urls = []
    text_content = message.text or message.caption or ""
    urls.append(text_content)
    entities = message.entities or message.caption_entities or []
    for entity in entities:
        if entity.url:
            urls.append(entity.url)
    if message.reply_markup and getattr(message.reply_markup, "inline_keyboard", None):
        for row in message.reply_markup.inline_keyboard:
            for button in row:
                if button.url:
                    urls.append(button.url)
    for url in urls:
        link = find_terabox_link(url)
        if link:
            return link
    return None


def is_command_message(message):
    text = (message.text or message.caption or "").lstrip()
    return text.startswith(("!", "/"))


def is_source_chat(message):
    """True if the message was sent in SOURCE_CHANNEL (compares the username, because chat.id is a number)"""
    uname = (message.chat.username or "").lower()
    return bool(uname) and uname == str(SOURCE_CHANNEL).lstrip("@").lower()


def message_flags(message):
    return {
        "from_li": is_command_message(message),
        "has_media": bool(message.photo or message.video or message.animation or message.document),
    }


async def log_video_request(message, msg_id, bot_label, found):
    user = message.from_user
    if user:
        name = " ".join(x for x in (user.first_name, user.last_name) if x) or "Unknown"
        username = f"@{user.username}" if user.username else "no username"
        who = f"{name} ({username}) | ID: {user.id}"
    else:
        who = "Unknown user"
    result = "✅ Sent" if found else "❌ Not found"
    print(f"📥 [REQUEST] {bot_label} | {who} | Msg #{msg_id} | {'found' if found else 'not found'}")
    await notify_admins(f"📥 **Video request** ({bot_label})\n👤 {who}\n🎬 Msg #{msg_id}\n{result}")


# --- COMMANDS ---
@bot_app.on_message(filters.command("start") & filters.private)
async def start_handler(client, message):
    parts = message.text.split()
    if len(parts) > 1 and parts[1].startswith("get_"):
        try:
            msg_id = int(parts[1][4:])
        except ValueError:
            return

        file_ids = await db.get_file_ids_by_msg(msg_id)
        await log_video_request(message, msg_id, "new bot", bool(file_ids))
        if not file_ids:
            await message.reply_text("❌ **Video එක හම්බුනේ නැහැ, නැත්නම් තාම process වෙනවා!**")
            return

        await message.reply_text("⏳ **Video යවනවා...**")
        for fid in file_ids:
            try:
                await client.send_video(message.chat.id, fid, caption=f"🎬 Msg #{msg_id}")
            except Exception:
                await client.send_document(message.chat.id, fid, caption=f"🎬 Msg #{msg_id}")
        return
    await message.reply_text("👋 **Hello! TeraBox Downloader Active.**")


@legacy_app.on_message(filters.command("start") & filters.private)
async def legacy_start_handler(client, message):
    parts = message.text.split()
    if len(parts) > 1 and parts[1].startswith("get_"):
        try:
            msg_id = int(parts[1][4:])
        except ValueError:
            return

        file_ids = await db.get_file_ids_by_msg(msg_id, legacy=True)
        await log_video_request(message, msg_id, "old bot", bool(file_ids))
        if not file_ids:
            await message.reply_text("❌ **Video එක හම්බුනේ නැහැ, නැත්නම් තාම process වෙනවා!**")
            return

        await message.reply_text("⏳ **Video යවනවා...**")
        for fid in file_ids:
            try:
                await client.send_video(message.chat.id, fid, caption=f"🎬 Msg #{msg_id}")
            except Exception:
                await client.send_document(message.chat.id, fid, caption=f"🎬 Msg #{msg_id}")
        return
    await message.reply_text("👋 **Hello! This bot only serves older videos.**")


@bot_app.on_message(filters.command("li", prefixes=["!", "/"]) & CMD_CHAT & admin_only)
async def custom_link_handler(client, message):
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2:
        await message.reply_text("⚠️ **TeraBox link එකක් දෙන්න!**\nඋදාහරණය: `/li https://1024terabox.com/s/...`")
        return

    raw_link = parts[1].strip()
    link = find_terabox_link(raw_link)
    if not link:
        await message.reply_text("❌ **Invalid TeraBox link!**")
        return

    # In the channel: treated like a normal channel post (Backup -> Public -> Copy), but goes to the FRONT of the queue
    if is_source_chat(message):
        flags = message_flags(message)
        await db.mark_processed(message.id, link, "PENDING", priority=1, **flags)
        await message.reply_text("⚡ **Link එක Queue එකේ ඉස්සරහට දැම්මා!**")
        return

    # In a private chat: downloaded by THIS server and sent straight to your chat
    await message.reply_text("⚡ **Link එක Queue එකේ ඉස්සරහට දැම්මා!**")
    await CUSTOM_QUEUE.put({
        "type": "custom",
        "link": link,
        "chat_id": message.chat.id,
        "id": int(time.time())
    })


@bot_app.on_message(filters.command("q", prefixes=["!"]) & CMD_CHAT & admin_only)
async def queue_status_handler(client, message):
    s = await db.get_stats()
    proc = await db.get_processing()
    state = "⏸️ Paused" if await db.is_paused() else "▶️ Running"
    working = "\n".join(f"   • `{p.get('worker', '?')}` → #{p['_id']}" for p in proc) or "   `Idle`"

    status_text = (
        f"📊 **Bot Status Info**\n\n"
        f"🔘 **Workers:** `{state}`\n"
        f"⚙️ **දැන් Process වෙන්නේ:**\n{working}\n"
        f"⏳ **Queue (PENDING):** `{s['pending']}`\n"
        f"✅ **Completed Total:** `{s['success']}`\n"
        f"❌ **Failed:** `{s['failed']}`"
    )
    await message.reply_text(status_text)


@bot_app.on_message(filters.command("current", prefixes=["!"]) & CMD_CHAT & admin_only)
async def current_handler(client, message):
    proc = await db.get_processing()
    lines = "\n".join(f"• `{p.get('worker', '?')}` → #{p['_id']}" for p in proc) or "`Idle`"
    await message.reply_text(f"⚙️ **දැන් process වෙන්නේ:**\n{lines}\n\n🖥️ මේ server එකේ: `{core.CURRENT_TASK}`")


@bot_app.on_message(filters.command("failed", prefixes=["!"]) & CMD_CHAT & admin_only)
async def failed_handler(client, message):
    rows = await db.get_failed_messages()
    if not rows:
        await message.reply_text("✅ **Fail වුන videos කිසිවක් නැහැ!**")
        return
    text = f"❌ **Fail වුන Messages ({len(rows)}):**\n\n"
    text += "\n".join(f"• `{m}` — {s}" for m, s in rows[:50])
    if len(rows) > 50:
        text += f"\n\n... තව {len(rows) - 50} ක් තියෙනවා"
    await message.reply_text(text)


@bot_app.on_message(filters.command("retry", prefixes=["!"]) & CMD_CHAT & admin_only)
async def retry_handler(client, message):
    n = await db.requeue_failed()
    if not n:
        await message.reply_text("✅ **Retry කරන්න Fail වුන ඒවා නැහැ.**")
        return
    await message.reply_text(f"🔁 **Messages {n} ක් Queue එකට දැම්මා.**")


@bot_app.on_message(filters.command("pause", prefixes=["!"]) & CMD_CHAT & admin_only)
async def pause_handler(client, message):
    await db.set_paused(True)
    await message.reply_text("⏸️ **සියලුම servers වල worker නවත්තලා. (දැන් යන tasks ඉවර වෙලා නවතිනවා)**")


@bot_app.on_message(filters.command("resume", prefixes=["!"]) & CMD_CHAT & admin_only)
async def resume_handler(client, message):
    await db.set_paused(False)
    await message.reply_text("▶️ **Workers ආයෙත් පටන් ගත්තා.**")


@bot_app.on_message(filters.command("clear", prefixes=["!"]) & CMD_CHAT & admin_only)
async def clear_handler(client, message):
    n = await db.cancel_pending()
    await message.reply_text(f"🗑️ **Tasks {n} ක් Queue එකෙන් අයින් කළා.**\n(`!retry` දුන්නොත් ආයෙත් දාන්න පුළුවන්)")


@bot_app.on_message(filters.command("skip", prefixes=["!"]) & CMD_CHAT & admin_only)
async def skip_handler(client, message):
    parts = message.text.split()
    if len(parts) < 2 or not parts[1].isdigit():
        await message.reply_text("⚠️ භාවිතය: `!skip <msg_id>`")
        return
    await db.set_status(int(parts[1]), "SKIPPED_MANUAL")
    await message.reply_text(f"⏭️ Msg `{parts[1]}` skip කළා.")


@bot_app.on_message(filters.command("check", prefixes=["!"]) & CMD_CHAT & admin_only)
async def check_handler(client, message):
    parts = message.text.split(maxsplit=1)
    link = find_terabox_link(parts[1]) if len(parts) > 1 else None
    if not link:
        await message.reply_text("⚠️ භාවිතය: `!check <terabox link>`")
        return
    if await db.is_link_already_processed(link):
        await message.reply_text("⏭️ **මේක කලින් process වෙලා තියෙනවා.**")
    else:
        await message.reply_text("🆕 **මේ video එක තාම process වෙලා නැහැ.**")


@bot_app.on_message(filters.command("get", prefixes=["!"]) & filters.private & admin_only)
async def get_handler(client, message):
    parts = message.text.split()
    if len(parts) < 2 or not parts[1].isdigit():
        await message.reply_text("⚠️ භාවිතය: `!get <msg_id>`")
        return
    file_ids = await db.get_file_ids_by_msg(int(parts[1]))
    if not file_ids:
        await message.reply_text("❌ **මේ Msg එකට video එකක් නැහැ.**")
        return
    for fid in file_ids:
        try:
            await client.send_video(message.chat.id, fid)
        except Exception:
            await client.send_document(message.chat.id, fid)


@bot_app.on_message(filters.command("log", prefixes=["!"]) & CMD_CHAT & admin_only)
async def log_handler(client, message):
    if not os.path.exists(LOG_FILE) or os.path.getsize(LOG_FILE) == 0:
        await message.reply_text("✅ **Log එකේ කිසිවක් නැහැ.**")
        return
    await client.send_document(message.chat.id, LOG_FILE, caption="📝 Bot log")
    try:
        await bot_app.send_document(LOG_CHANNEL, LOG_FILE, caption="📝 Bot log (!log)")
    except Exception as e:
        print(f"⚠️ Log file channel එකට යවන්න බැරි: {e}")


@bot_app.on_message(filters.command("disk", prefixes=["!"]) & CMD_CHAT & admin_only)
async def disk_handler(client, message):
    total, used, free = shutil.disk_usage(".")
    gb = 1024 ** 3
    await message.reply_text(
        f"💽 **Disk Info** (`{WORKER_NAME}`)\n\n"
        f"📦 **Total:** `{total / gb:.1f} GB`\n"
        f"📉 **Used:** `{used / gb:.1f} GB`\n"
        f"📈 **Free:** `{free / gb:.1f} GB`"
    )


@bot_app.on_message(filters.command(["menu", "help"], prefixes=["/", "!"]) & CMD_CHAT & admin_only)
async def menu_handler(client, message):
    await message.reply_text(
        "📖 **BOT COMMAND MENU**\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        "📥 **DOWNLOAD**\n"
        "`/li <terabox link>`\n"
        "└ TeraBox link එකක් download කරලා upload කරනවා. Private chat එකේ ගැහුවොත් ඔයාගේ chat එකටම, SOURCE channel එකේ ගැහුවොත් Backup → Public → Copy channels වලට යවනවා. Queue එකේ ඉස්සරහටම දානවා.\n\n"
        "📊 **STATUS**\n"
        "`!q`\n"
        "└ Workers state, servers දැන් process කරන tasks, queue size, completed / failed ගණන් පෙන්නනවා.\n\n"
        "`!current`\n"
        "└ දැන් servers process කරන tasks පෙන්නනවා (`Idle` නම් කිසිවක් වෙන්නේ නැහැ).\n\n"
        "`!disk`\n"
        "└ මේ server එකේ Disk total / used / free පෙන්නනවා.\n\n"
        "⚙️ **QUEUE CONTROL**\n"
        "`!pause`\n"
        "└ සියලුම servers වල workers නවත්තනවා. දැන් යන tasks ඉවර වෙලා තමයි නවතින්නේ.\n\n"
        "`!resume`\n"
        "└ නවත්තපු workers ආයෙත් පටන් ගන්නවා.\n\n"
        "`!clear`\n"
        "└ Queue එකේ ඉතිරි (PENDING) tasks ඔක්කොම අයින් කරනවා. ඒවා `CANCELLED` වෙනවා, `!retry` එකෙන් ආයෙත් ගන්න පුළුවන්.\n\n"
        "❌ **FAILED / RETRY**\n"
        "`!failed`\n"
        "└ Fail වුන messages වල ID සහ error එක list කරනවා (උපරිම 50).\n\n"
        "`!retry`\n"
        "└ Fail වුන සහ cancel කරපු ඒවා ඔක්කොම ආයෙත් queue එකට දානවා.\n\n"
        "`!skip <msg_id>`\n"
        "└ ඒ message එක process කරන්නේ නැතුව manually skip කරනවා.\n\n"
        "🔎 **CHECK / GET**\n"
        "`!check <terabox link>`\n"
        "└ ඒ link එක කලින් process වෙලාද කියලා බලනවා.\n\n"
        "`!get <msg_id>`\n"
        "└ Process වුන video(s) ඒ Msg ID එකෙන් ඔයාට යවනවා.\n\n"
        "📝 **LOG**\n"
        "`!log`\n"
        "└ Skip / error / fail details save වෙලා තියෙන text file එක යවනවා.\n\n"
        "ℹ️ **MENU**\n"
        "`/menu` හෝ `!help`\n"
        "└ මේ list එක පෙන්නනවා."
    )


# --- CHANNEL HANDLERS & SYNC (new links -> MongoDB) ---
@user_app.on_message(filters.chat(SOURCE_CHANNEL))
async def live_message_handler(client, message):
    flags = message_flags(message)

    try:
        await index_message(client, message)
    except Exception as e:
        print(f"⚠️ Index error (Msg #{message.id}): {e}")

    async with ENQUEUE_LOCK:
        # already known (PENDING / PROCESSING / done / ...) -> nothing to do
        if await db.get_message_status(message.id) is not None:
            return

        # Commands like !check <link> posted in the channel are not processed as videos
        if is_command_message(message):
            await db.mark_if_absent(message.id, "", "SKIPPED_NO_LINK")
            return

        link = find_link_in_message(message) or ""

        # Posts without a link are not queued
        if not link:
            await db.mark_if_absent(message.id, "", "SKIPPED_NO_LINK")
            return

        # Duplicate check (looks at every row with the same TeraBox code)
        if await db.is_link_already_processed(link):
            if await db.mark_if_absent(message.id, link, "SKIPPED_DUPLICATE"):
                print(f"⏭️ [DUPLICATE] Live Msg #{message.id}")
                await notify_admins(f"⏭️ **Msg #{message.id}** skipped (Duplicate)\n🔗 `{link}`")
            return

        # New link -> save to MongoDB as PENDING. Any server can now pick it up.
        await db.mark_if_absent(message.id, link, "PENDING", **flags)
        print(f"💾 Saved to MongoDB: Msg #{message.id} (PENDING)")


async def index_message(client, message):
    """links collection එක update කරනවා (link <-> msg id <-> media msg id)"""
    codes = media.links_in(message)
    if codes:
        for code in codes:
            await media.check_message(client, message.id, code)
    elif media.media_type(message):
        # media එක link එකට පස්සේ ආවා නම් -> කලින් link message එක ආයෙත් pair කරනවා
        items = [media.info(m) for m in await media.window_messages(client, message.id)]
        by_id = {x["id"]: x for x in items}
        for link_id, (media_id, kind) in media.pair_media(items).items():
            if media_id == message.id:
                for code, link in by_id[link_id]["links"].items():
                    await db.save_link(code, link, link_id, media_id, kind)


@user_app.on_edited_message(filters.chat(SOURCE_CHANNEL))
async def edited_message_handler(client, message):
    """Source message එකක් edit වුණොත් DB එකේ link / msg id update කරනවා"""
    try:
        codes = media.links_in(message)
        await db.drop_links_of_msg(message.id, codes)
        await index_message(client, message)

        link = find_link_in_message(message) or ""
        async with ENQUEUE_LOCK:
            row = await db.get_message(message.id)
            if row and row.get("code") == db.extract_code(link):
                return  # link එක වෙනස් නෑ (උදා: bot එක button එක දැම්මා)
            if not link:
                if row and row.get("status") == "PENDING":
                    await db.set_status(message.id, "SKIPPED_NO_LINK")
                return
            duplicate = await db.is_link_already_processed(link)
            status = "SKIPPED_DUPLICATE" if duplicate else "PENDING"
            if row is None:
                await db.mark_if_absent(message.id, link, status, **message_flags(message))
            elif row.get("status") == "PROCESSING":
                if not duplicate:
                    await db.set_fields(message.id, relink=link)
            else:
                await db.mark_processed(message.id, link, status, **message_flags(message))
            print(f"✏️ Msg #{message.id} edited -> {status}")
    except Exception as e:
        print(f"⚠️ Edit handling error (Msg #{message.id}): {e}")


@user_app.on_deleted_messages(filters.chat(SOURCE_CHANNEL))
async def deleted_message_handler(client, messages):
    for message in messages:
        await db.drop_links_of_msg(message.id)
        row = await db.get_message(message.id)
        if row and row.get("status") == "PENDING":
            await db.set_status(message.id, "SKIPPED_DELETED")


async def search_in_source(code, full_scan):
    return await media.search_source(user_app, code, full_scan)


async def search_request_loop():
    """Worker servers ඉල්ලන source channel searches"""
    while True:
        try:
            req = await db.next_search()
            if req:
                try:
                    result = await search_in_source(req["_id"], req.get("full_scan", False))
                except Exception as e:
                    print(f"⚠️ Search error: {e}")
                    result = None
                await db.finish_search(req["_id"], result)
                continue
        except Exception as e:
            print(f"⚠️ Search loop error: {e}")
        await asyncio.sleep(5)


async def sync_missed_channel_messages():
    max_id = await db.get_max_processed_msg_id()
    print(f"🔍 Syncing missed channel messages after Msg #{max_id}...")
    missed_count = 0
    try:
        if max_id == 0:
            async for message in user_app.get_chat_history(SOURCE_CHANNEL, limit=1):
                await db.mark_if_absent(message.id, "", "SKIPPED_INITIAL_RUN")
                print(f"📌 Set starting checkpoint to Msg #{message.id}")
            return

        missed = []
        async for message in user_app.get_chat_history(SOURCE_CHANNEL):
            if message.id <= max_id:
                break
            missed.append(message)

        for message in reversed(missed):   # පරණම එක මුලින්
            await index_message(user_app, message)
            async with ENQUEUE_LOCK:
                if await db.get_message_status(message.id) is not None:
                    continue
                link = find_link_in_message(message) or ""
                if is_command_message(message) or not link:
                    await db.mark_if_absent(message.id, "", "SKIPPED_NO_LINK")
                elif await db.is_link_already_processed(link):
                    await db.mark_if_absent(message.id, link, "SKIPPED_DUPLICATE")
                else:
                    if await db.mark_if_absent(message.id, link, "PENDING", **message_flags(message)):
                        missed_count += 1
        print(f"🔄 Synced {missed_count} missed messages into MongoDB.")
    except Exception as e:
        print(f"⚠️ Error syncing missed messages: {e}")


# --- WEB APP URL (only this server has the user session, so only this server can make it) ---
async def webapp_refresher():
    from get_webapp_url import get_webapp_url
    while True:
        wait = 10
        try:
            ctl = await db.get_setting("webapp")
            stale = time.time() - ctl.get("updated_at", 0) > WEBAPP_REFRESH_SECONDS
            if ctl.get("refresh_requested") or not ctl.get("url") or stale:
                print("🌐 [WEBAPP URL] Fetching web app URL...")
                url = await get_webapp_url(TERABOX_BOT, user_app)
                await db.set_setting("webapp", url=url, updated_at=time.time(), refresh_requested=False)
                print("🌐 [WEBAPP URL] Saved to MongoDB")
        except Exception as e:
            print(f"⚠️ Web app URL error: {e}")
            try:
                await db.set_setting("webapp", refresh_requested=False)
            except Exception:
                pass
            wait = 30
        await asyncio.sleep(wait)


# --- STARTUP ---
async def announce_online():
    targets = [
        ("SOURCE", SOURCE_CHANNEL),
        ("BACKUP", BACKUP_CHANNEL),
        ("PUBLIC", PUBLIC_TARGET),
        ("COPY", COPY_TARGET),
        ("COPY 2", COPY_TARGET_2),
    ]
    for name, cid in targets:
        try:
            chat = await bot_app.get_chat(cid)
        except Exception as e:
            print(f"❌ No access to {name} ({cid}): {e}")
            continue

        if name == "SOURCE":
            print(f"✅ {name}: {chat.title}")
            continue

        try:
            await bot_app.send_message(cid, "✅ Hi! Bot connected & online 🚀")
            print(f"✅ {name}: {chat.title} - connected message sent")
        except Exception as e:
            print(f"❌ Could not send message to {name} ({cid}): {e}")


async def announce_log_bot():
    try:
        await bot_app.get_chat(LOG_CHANNEL)
        await bot_app.send_message(LOG_CHANNEL, "✅ Log channel connected & online 📝")
        print(f"✅ LOG: {LOG_CHANNEL} - connected message sent")
    except Exception as e:
        print(f"❌ No access to LOG ({LOG_CHANNEL}) (check the bot is an admin): {e}")


async def main():
    check_config(need_legacy=True)

    try:
        os.nice(10)
    except (AttributeError, OSError):
        pass

    count = await db.init_db()
    print(f"🧠 [MONGODB CONNECTED] {count} rows in the database.")

    # tasks this server was working on before it stopped -> back to PENDING
    released = await db.release_worker_claims(WORKER_NAME)
    if released:
        print(f"♻️ {released} unfinished task(s) of {WORKER_NAME} put back to PENDING")

    print("🚀 Starting Bot & User Sessions...")
    await bot_app.start()

    me = await bot_app.get_me()
    core.BOT_USERNAME = me.username

    await announce_online()
    await announce_log_bot()

    await legacy_app.start()
    await user_app.start()
    media.SEARCHER = search_in_source

    await sync_missed_channel_messages()

    stats = await db.get_stats()
    print(f"♻️ PENDING in MongoDB: {stats['pending']} | done: {stats['success']} | failed: {stats['failed']}")

    tasks = [
        asyncio.create_task(webapp_refresher()),
        asyncio.create_task(search_request_loop()),
        asyncio.create_task(worker_loop(process_db_queue=RUN_WORKER_ON_MAIN)),
        asyncio.create_task(reaper_loop()),
        asyncio.create_task(log_file_sender()),
        asyncio.create_task(log_channel_worker()),
    ]

    print(f"\n✅ Ready! [{WORKER_NAME}] TeraBox Downloader Online.")
    await idle()

    for t in tasks:
        t.cancel()
    try:
        await db.release_worker_claims(WORKER_NAME)
    except Exception:
        pass
    await bot_app.stop()
    await legacy_app.stop()
    await user_app.stop()


if __name__ == "__main__":
    try:
        loop = asyncio.get_event_loop()
    except RuntimeError:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
    loop.run_until_complete(main())
