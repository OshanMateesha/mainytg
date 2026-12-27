"""
config.py - settings shared by ALL servers (main_server.py + worker_server.py)

Edit the values below on each server (or set them as environment variables - env wins).
Only WORKER_NAME and BOT_SESSION must be different on every server.

    server 1 (main)   : WORKER_NAME = "server1", BOT_SESSION = "main_session"
    server 2 (worker) : WORKER_NAME = "server2", BOT_SESSION = "server2_session"
    server 3 (worker) : WORKER_NAME = "server3", BOT_SESSION = "server3_session"
"""
import os


def _env(name, default):
    return os.environ.get(name, default)


# --- who am I (UNIQUE per server) ---
WORKER_NAME = _env("WORKER_NAME", "server1")
BOT_SESSION = _env("BOT_SESSION", "main_session")

# --- Telegram ---
API_ID = int(_env("API_ID", "31855342"))
API_HASH = _env("API_HASH", "720b7e861db769d41bebd92b6b9b283c")
BOT_TOKEN = _env("BOT_TOKEN", "9025018452:AAEey4QHPMYPe6YQDektubgqEJHMwhViRsg")                    # same token on every server
LEGACY_BOT_TOKEN = _env("LEGACY_BOT_TOKEN", "9033139145:AAGcIk1pAXpW2sdBfArMqdF2jw51BZBNJ_E")   # server 1 only

# --- MongoDB (Atlas free tier etc.) ---
MONGO_URI = _env("MONGO_URI", "mongodb+srv://test11:TqjUDX16m3nRIQcQ@cluster0.zh4wieo.mongodb.net/")   # mongodb+srv://user:pass@cluster.xxxxx.mongodb.net/
MONGO_DB = _env("MONGO_DB", "terabox_bot")

# --- Channels ---
SOURCE_CHANNEL = '@gdfrhgr454'
PUBLIC_TARGET = '@test12aa1'
BACKUP_CHANNEL = '@video_up1'
COPY_TARGET = '@v_video1'
COPY_TARGET_2 = '@test12aa3'
COPY_TARGETS = [COPY_TARGET, COPY_TARGET_2]

LOG_CHANNEL = '@test12aa4'
LOG_FILE = "bot_log.txt"
LOG_FILE_INTERVAL = 6 * 3600

# --- Express API (link extraction) ---
EXPRESS_API_URL = "https://newtwera-production-71f0980a.up.railway.app/api/automate"
EXPRESS_API_SECRET = _env("EXPRESS_API_SECRET", "MY_SECRET_BOT_KEY_123")

TERABOX_BOT = "terabox_downloader_new_bot"   # the bot that hosts the web app

# --- Limits / timing ---
MAX_SIZE_MB = 750
MAX_SIZE_BYTES = MAX_SIZE_MB * 1024 * 1024
DOWNLOAD_ROOT = os.path.abspath("downloads")
VALID_EXTENSIONS = ('.mp4', '.mkv', '.webm', '.avi', '.mov', '.flv', '.m4v')
CHUNK_DELAY = 0.2
UPLOAD_THROTTLE = 0.2
UPLOAD_TIMEOUT = 40 * 60

TASK_DELAY = 8              # seconds to wait after each task
IDLE_POLL_SECONDS = 10      # how often an idle worker asks the DB for new work
HEARTBEAT_SECONDS = 60      # a working server "pings" its task every 60s
LEASE_MINUTES = 15          # no ping for 15 min -> task goes back to PENDING (server crashed)
WEBAPP_REFRESH_SECONDS = 20 * 60   # main server refreshes the web app URL in the DB

# server 1 only: should the main server also download/upload (like a worker)?  1 = yes, 0 = no
RUN_WORKER_ON_MAIN = _env("RUN_WORKER_ON_MAIN", "1") == "0"

# If ADMIN_IDS is set, only those users (and SOURCE_CHANNEL) can use commands
ADMIN_IDS = [int(x) for x in _env("ADMIN_IDS", "").replace(" ", "").split(",") if x]


def check_config(need_legacy=False):
    required = {
        "API_HASH": API_HASH,
        "BOT_TOKEN": BOT_TOKEN,
        "MONGO_URI": MONGO_URI,
        "EXPRESS_API_SECRET": EXPRESS_API_SECRET,
    }
    if need_legacy:
        required["LEGACY_BOT_TOKEN"] = LEGACY_BOT_TOKEN
    missing = [k for k, v in required.items() if not v or str(v).startswith("PUT_")]
    if missing:
        raise SystemExit("❌ config.py එකේ මේවා පුරවන්න (හෝ env variable වලට දාන්න): " + ", ".join(missing))
