"""
db_init.py - පළමු වතාවට (server 1 එකේ විතරක්) run කරන්න.

  1. MongoDB එකේ පරණ data සම්පූර්ණයෙන් මකනවා
  2. Source channel එක හදපු දවසේ ඉඳන් හැම message එකක්ම scan කරනවා
  3. TeraBox link + msg id + img/video/gif msg id save කරනවා (link duplicate වෙන්නේ නෑ)

  python db_init.py               -> index විතරයි (අලුත් posts විතරක් process වෙයි)
  python db_init.py --queue-all   -> පරණ links ඔක්කොමත් download + post කරන්න queue කරනවා

⚠️ run කරන්න කලින් හැම server එකක්ම නවත්තන්න.
"""
import core  # keep this FIRST: sets up the event loop + pyrogram patch
import asyncio
import sys

from pyrogram import Client

from config import API_ID, API_HASH, SOURCE_CHANNEL, MONGO_DB, check_config
import db_mongo as db
import media


def build_rows(items, queue_all):
    """scan කරපු items -> (message rows, link rows). items පරණම එකේ ඉඳන්."""
    pairs = media.pair_media(items)
    rows, link_rows = [], {}
    for x in sorted(items, key=lambda i: i["id"]):
        media_id, kind = pairs.get(x["id"], (None, None))
        link, status = "", "SKIPPED_NO_LINK"
        for n, (code, url) in enumerate(x["links"].items()):
            old = link_rows.get(code)
            if not old or (media_id and not old["media_msg_id"]):
                link_rows[code] = {"code": code, "link": url, "msg_id": x["id"],
                                   "media_msg_id": media_id, "media_type": kind}
            if n == 0:
                link = url
        if link:
            code = db.extract_code(link)
            first = not any(r["code"] == code for r in rows)
            status = ("PENDING" if queue_all else "INDEXED") if first else "SKIPPED_DUPLICATE"
        rows.append({"id": x["id"], "link": link, "code": db.extract_code(link), "status": status,
                     "has_media": bool(x["media"])})
    return rows, list(link_rows.values())


async def main():
    check_config()
    queue_all = "--queue-all" in sys.argv

    print(f"⚠️ '{MONGO_DB}' database එකේ messages / links / searches සම්පූර්ණයෙන්ම මැකෙනවා!")
    if input("ඉස්සරහට යන්න YES කියලා ලියන්න: ").strip() != "YES":
        print("නවත්තුවා. කිසිවක් මැකුවේ නැහැ.")
        return

    async with Client("user_session", api_id=API_ID, api_hash=API_HASH, sleep_threshold=300) as app:
        # මුලින් scan කරනවා -> scan එක fail වුනොත් DB එක මැකෙන්නේ නෑ
        items = []
        async for m in app.get_chat_history(SOURCE_CHANNEL):
            if m.service or m.empty:
                continue
            x = media.info(m)
            if str(m.text or m.caption or "").lstrip().startswith(("!", "/")) and \
                    not str(m.text or m.caption).lstrip().startswith(("/li", "!li")):
                x["links"] = {}       # !check වගේ commands video posts නෙවෙයි
            items.append(x)
            if len(items) % 500 == 0:
                print(f"   ... {len(items)} messages")

    print(f"📨 {len(items)} messages scan කළා")
    rows, link_rows = build_rows(items, queue_all)

    for c in (db.col(), db.links(), db.searches()):
        c.drop()
    db.init_db.sync()

    for r in rows:
        db.mark_if_absent.sync(r["id"], r["link"], r["status"], has_media=r["has_media"])
    for r in link_rows:
        db.save_link.sync(r["code"], r["link"], r["msg_id"], r["media_msg_id"], r["media_type"])

    with_media = sum(1 for r in link_rows if r["media_msg_id"])
    print(f"✅ ඉවරයි. TeraBox links: {len(link_rows)} | media එක්ක: {with_media} | media නැතුව: {len(link_rows) - with_media}")
    if queue_all:
        print(f"⏳ Queue කළා: {sum(1 for r in rows if r['status'] == 'PENDING')}")


if __name__ == "__main__":
    asyncio.get_event_loop().run_until_complete(main())
