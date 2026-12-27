"""
media.py - TeraBox link එකට අදාළ img / video / gif / file message එක හොයන logic එක

pair_media() එකේ නීති (පිළිවෙළට):
  1. link එක තියෙන message එකේම media තියෙනවා නම් -> ඒක
  2. reply එකකින් link <-> media සම්බන්ධ නම් -> ඒක
  3. යාබද messages (PAIR_SECONDS ඇතුළත): media -> link හෝ link -> media
Album එකක් නම් එකම group එක එක media එකක් විදිහට ගන්නවා (පළමු එක).
"""
import asyncio

import config
import db_mongo as db

PAIR_SECONDS = getattr(config, "PAIR_SECONDS", 120)   # link එකයි media එකයි අතර උපරිම කාලය
WINDOW_BEFORE = 20
WINDOW_AFTER = 10
SEARCH_WAIT = 120     # worker server එකක් server1 ගෙන් search එකක් ඉල්ලලා බලන් ඉන්න තත්පර

# main_server.py මේකට user account search function එක දානවා (bots ලට channel search කරන්න බැහැ)
SEARCHER = None


def links_in(message):
    """message එකේ text / caption / hidden links / buttons වල තියෙන සියලුම TeraBox links: {code: link}"""
    texts = [str(message.text or message.caption or "")]
    for e in (message.entities or message.caption_entities or []):
        if getattr(e, "url", None):
            texts.append(e.url)
    markup = getattr(message, "reply_markup", None)
    for row in (getattr(markup, "inline_keyboard", None) or []):
        texts.extend(b.url for b in row if b.url)
    found = {}
    for text in texts:
        for m in db.TERA_RE.finditer(text):
            found.setdefault(m.group(1), m.group(0))
    return found


def media_type(message):
    for kind in ("photo", "video", "animation", "document"):
        if getattr(message, kind, None):
            return kind
    return None


def info(message):
    """pyrogram Message -> pairing වලට ඕන කරන ටික විතරක්"""
    date = message.date
    return {
        "id": message.id,
        "ts": date.timestamp() if date else 0,
        "links": links_in(message),
        "media": media_type(message),
        "reply_to": getattr(message, "reply_to_message_id", None),
        "group": getattr(message, "media_group_id", None),
    }


def pair_media(items):
    """items: info() dicts. return {link_msg_id: (media_msg_id, media_type)}"""
    items = sorted(items, key=lambda x: x["id"])
    by_id = {x["id"]: x for x in items}

    # album -> එක unit එකක්
    units, groups = [], {}
    for x in items:
        g = x["group"]
        if g and g in groups:
            u = groups[g]
        else:
            u = {"ids": [], "links": [], "media": None, "replies": [], "ts": x["ts"], "last_ts": x["ts"]}
            units.append(u)
            if g:
                groups[g] = u
        u["ids"].append(x["id"])
        u["last_ts"] = x["ts"]
        if x["links"]:
            u["links"].append(x["id"])
        if x["media"] and not u["media"]:
            u["media"] = (x["id"], x["media"])
        if x["reply_to"]:
            u["replies"].append(x["reply_to"])
    unit_of = {i: u for u in units for i in u["ids"]}

    pairs, used = {}, set()

    def join(link_unit, media_unit):
        for link_id in link_unit["links"]:
            pairs[link_id] = media_unit["media"]
        used.add(id(link_unit))
        used.add(id(media_unit))

    # 1. එකම message / album
    for u in units:
        if u["links"] and u["media"]:
            join(u, u)

    # 2. reply
    for u in units:
        for target in u["replies"]:
            if target not in by_id:
                continue
            other = unit_of[target]
            if id(u) in used or id(other) in used:
                continue
            if u["links"] and other["media"] and not other["links"]:
                join(u, other)
            elif u["media"] and not u["links"] and other["links"]:
                join(other, u)

    # 3. යාබද messages
    pending = None
    for u in units:
        has_link, has_media = bool(u["links"]), bool(u["media"])
        if id(u) in used or has_link == has_media:
            pending = None
            continue
        if pending and bool(pending["links"]) != has_link and u["ts"] - pending["last_ts"] <= PAIR_SECONDS:
            if has_link:
                join(u, pending)
            else:
                join(pending, u)
            pending = None
        else:
            pending = u
    return pairs


async def window_messages(client, msg_id):
    """msg_id එක වටේ messages (get_messages bot කෙනෙක්ටත් පුළුවන්)"""
    ids = list(range(max(1, msg_id - WINDOW_BEFORE), msg_id + WINDOW_AFTER + 1))
    msgs = await client.get_messages(config.SOURCE_CHANNEL, ids)
    return [m for m in msgs if m and not getattr(m, "empty", False)]


async def check_message(client, msg_id, code):
    """msg_id එකේ තාම මේ link එක තියෙනවාද? තිබ්බොත් index update කරලා result එක දෙනවා."""
    items = [info(m) for m in await window_messages(client, msg_id)]
    target = next((x for x in items if x["id"] == msg_id), None)
    if not target or code not in target["links"]:
        return None
    media_id, kind = pair_media(items).get(msg_id, (None, None))
    await db.save_link(code, target["links"][code], msg_id, media_id, kind)
    return {"msg_id": msg_id, "media_msg_id": media_id}


async def search_source(user_client, code, full_scan=False):
    """User account එකෙන් source channel එකේ link එක හොයනවා. Media තියෙන result එකට මුල් තැන."""
    best, tried = None, set()

    async def consider(message):
        nonlocal best
        if message.id in tried or code not in links_in(message):
            return False
        tried.add(message.id)
        result = await check_message(user_client, message.id, code)
        if result and (best is None or result["media_msg_id"]):
            best = result
        return bool(best and best["media_msg_id"])

    async for m in user_client.search_messages(config.SOURCE_CHANNEL, query=code):
        if await consider(m):
            return best
    # button / hidden link වල code එක Telegram search එකට අහු වෙන්නේ නෑ -> history එක scan කරනවා
    if best is None and full_scan:
        async for m in user_client.get_chat_history(config.SOURCE_CHANNEL):
            if await consider(m):
                break
    return best


async def _ask_searcher(code, full_scan):
    if SEARCHER:
        return await SEARCHER(code, full_scan)
    # worker server: DB එක හරහා server1 ගෙන් ඉල්ලනවා
    await db.request_search(code, full_scan)
    for _ in range(SEARCH_WAIT // 3):
        await asyncio.sleep(3)
        req = await db.get_search(code)
        if req and req.get("done"):
            return req.get("result")
    print("⚠️ server1 search reply ආවේ නැහැ")
    return None


async def resolve(client, msg_id, link):
    """
    Copy target එකට යවන්න කලින්:
      1. save කරපු msg id එකේ link එක සමානද?
      2. නැත්නම් / media නැත්නම් -> index එකේ msg id
      3. තවමත් නැත්නම් -> source channel search
    return {"msg_id", "media_msg_id"} හෝ None
    """
    code = db.extract_code(link)
    found = await check_message(client, msg_id, code)
    if found and found["media_msg_id"]:
        return found

    indexed = await db.get_link(code)
    if indexed and indexed["msg_id"] != msg_id:
        other = await check_message(client, indexed["msg_id"], code)
        if other and (other["media_msg_id"] or not found):
            found = other
        if found and found["media_msg_id"]:
            return found

    searched = await _ask_searcher(code, found is None)
    if searched and (searched["media_msg_id"] or not found):
        found = searched
    return found
