import os
import json
import asyncio

from pyrogram import Client
from pyrogram.raw import functions, types

# my.telegram.org -> API development tools වලින් ගන්න
# (මේවා දැන් අවශ්‍ය වෙන්නේ මේ file එක තනියම run කරද්දී විතරයි)
API_ID = int(os.environ.get("TG_API_ID", "31855342"))
API_HASH = os.environ.get("TG_API_HASH", "720b7e861db769d41bebd92b6b9b283c")
THEME = {
    "bg_color": "#212121", "text_color": "#ffffff", "hint_color": "#aaaaaa",
    "link_color": "#8774e1", "button_color": "#8774e1", "button_text_color": "#ffffff",
    "secondary_bg_color": "#181818", "header_bg_color": "#212121",
    "accent_text_color": "#8774e1", "section_bg_color": "#212121",
    "section_header_text_color": "#8774e1", "subtitle_text_color": "#aaaaaa",
    "destructive_text_color": "#ff595a",
}
SESSION = "user_session"  # තනියම run කරද්දී විතරක් use වෙනවා (main bot එකේ user_app එකේ session එකමයි)


async def get_webapp_url(bot_username: str, client: Client) -> str:
    """Web app URL එක #tgWebAppData (initData) එක්කම දෙනවා.

    `client` = දැනටමත් login වෙලා ඉන්න USER Pyrogram client එක (main file එකේ user_app).
    අලුත් login එකක් / phone number එකක් ඉල්ලන්නේ නැහැ.
    """
    bot_username = bot_username.lstrip("@")

    peer = await client.resolve_peer(bot_username)  # InputPeerUser
    input_user = types.InputUser(user_id=peer.user_id, access_hash=peer.access_hash)

    # Bot ගේ menu button (Open button එක) එකේ base URL එක
    full = await client.invoke(functions.users.GetFullUser(id=input_user))
    info = getattr(full.full_user, "bot_info", None)
    menu = getattr(info, "menu_button", None) if info else None
    base_url = getattr(menu, "url", None)

    # Web view request එකෙන් initData එක්ක URL එක ගන්නවා
    try:
        result = await client.invoke(functions.messages.RequestWebView(
            peer=peer,
            bot=input_user,
            platform="web",
            from_bot_menu=True,
            url=base_url,
            theme_params=types.DataJSON(data=json.dumps(THEME)),
        ))
        return result.url  # https://site/#tgWebAppData=...&tgWebAppVersion=...
    except Exception as e:
        print("WebView request fail උනා:", e)
        if base_url:
            return base_url  # initData නැතුව (site එක ඉල්ලනවා නම් වැඩ කරන්නේ නෑ)
        raise


if __name__ == "__main__":
    # තනියම test කරන්න: bot එක නවත්තලා තියෙද්දී විතරක් run කරන්න (එකම session file එක lock වෙන නිසා)
    import sys

    async def _run():
        name = sys.argv[1] if len(sys.argv) > 1 else "terabox_downloader_new_bot"
        async with Client(SESSION, api_id=API_ID, api_hash=API_HASH) as app:
            print(await get_webapp_url(name, app))

    asyncio.run(_run())
