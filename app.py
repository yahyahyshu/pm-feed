"""
pm-feed: instant Telegram -> site bridge.

Keeps a read-only Telethon client connected to Telegram, caches the newest
posts of a few public channels, and serves them in the same JSON shape the
premierage site already reads ({generated, channel, channel_url, items[]}).
Anything older than the cache is filled in from the existing Cloudflare
Worker so the site never goes blank if this service restarts or sleeps.

Env:
  TG_API_ID, TG_API_HASH   Telegram app credentials
  TG_SESSION               StringSession (read-only account session)
  CHANNELS                 comma list, e.g. fpl_iraq,OffsideOffside1
  UPSTREAM                 fallback feed (existing worker)
  PUBLIC_BASE              public URL of this service, used in media links
  PORT                     http port
"""
import asyncio
import base64
import io
import json
import os
import time
from collections import OrderedDict

from aiohttp import web, ClientSession
from telethon import TelegramClient, events
from telethon.sessions import StringSession

API_ID = int(os.environ.get("TG_API_ID", "0") or 0)
API_HASH = os.environ.get("TG_API_HASH", "")
SESSION = os.environ.get("TG_SESSION", "")
CHANNELS = [c.strip() for c in os.environ.get("CHANNELS", "fpl_iraq,OffsideOffside1").split(",") if c.strip()]
UPSTREAM = os.environ.get("UPSTREAM", "https://icy-union-d0e4.yhykhlyfthsynmhmwd.workers.dev/")
PUBLIC_BASE = os.environ.get("PUBLIC_BASE", "").rstrip("/")
PORT = int(os.environ.get("PORT", "8080"))
ADMIN_KEY = os.environ.get("PM_ADMIN_KEY", "")
ADMIN_SECRET = os.environ.get("ADMIN_SECRET", "")
GH_TOKEN = os.environ.get("GH_TOKEN", "")
GH_REPO = os.environ.get("GH_REPO", "yahyahyshu/pm-feed")
GH_STATE_BRANCH = os.environ.get("GH_STATE_BRANCH", "state")
GH_STATE_FILE = "channels.json"
DEFAULT_HANDLES = []
SITE_HANDLES = ("fpl_iraq", "Barca_Studio_News", "YSMSPRZ72")
SITE_POLL = ("fpl_iraq", "Barca_Studio_News")
FIXED_FORWARD = ("fpl_iraq", "Barca_Studio_News")

MAX_ITEMS = 90
MAX_PHOTO = 3_000_000          # bytes per stored photo
MEDIA_BUDGET = 40_000_000    # total bytes of stored photos

CORS = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Headers": "Content-Type, X-Admin",
    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
    "Cache-Control": "no-store",
}

cache = {ch: [] for ch in CHANNELS}          # ch -> [item]
media = OrderedDict()                        # item id -> (bytes, content_type)
media_bytes = 0
client = None
connected = False
started_at = time.time()
last_post = {"ts": 0}
qr_state = {"url": "", "png": b"", "authorized": False, "session": "", "error": ""}


def item_id(ch, msg):
    return "%s/%s" % (ch, msg.id)


def put_media(key, data, ct="image/jpeg"):
    global media_bytes
    if not data or len(data) > MAX_PHOTO:
        return False
    old = media.get(key)
    if old:
        media_bytes -= len(old[0])
        media.pop(key, None)
    media[key] = (data, ct)
    media_bytes += len(data)
    while media_bytes > MEDIA_BUDGET and media:
        _, (d, _ct) = media.popitem(last=False)
        media_bytes -= len(d)
    return True


def media_url(key):
    if not PUBLIC_BASE:
        return ""
    return "%s/m/%s" % (PUBLIC_BASE, key)


def build_item(ch, msg):
    text = msg.message or ""
    it = {
        "id": item_id(ch, msg),
        "ts": int(msg.date.timestamp()),
        "text": text,
        "img": "",
        "vid": "",
        "isv": 0,
        "l": "https://t.me/%s/%s" % (ch, msg.id),
    }
    if getattr(msg, "video", None) or getattr(getattr(msg, "document", None), "mime_type", "").startswith("video"):
        it["isv"] = 1
    return it


async def grab_media(ch, msg, it):
    """Store a poster/photo for the item, if small enough."""
    try:
        data = None
        if getattr(msg, "photo", None):
            for size in (-1, 800, 320):
                try:
                    data = await client.download_media(msg, file=bytes, thumb=size)
                except Exception:
                    data = None
                if data and len(data) <= MAX_PHOTO:
                    break
        elif it["isv"]:
            try:
                data = await client.download_media(msg, file=bytes, thumb=0)
            except Exception:
                data = None
        if data and put_media(it["id"], data):
            it["img"] = media_url(it["id"])
    except Exception:
        pass


def add_item(ch, it):
    bucket = cache.setdefault(ch, [])
    ids = {x["id"] for x in bucket}
    if it["id"] in ids:
        return
    bucket.append(it)
    bucket.sort(key=lambda x: -x["ts"])
    del bucket[MAX_ITEMS:]
    bot_enqueue(ch, it)


@events.register(events.NewMessage())
async def on_new(event):
    try:
        chat = await event.get_chat()
        uname = getattr(chat, "username", None)
        if not uname or uname not in CHANNELS:
            return
        it = build_item(uname, event.message)
        await grab_media(uname, event.message, it)
        add_item(uname, it)
        last_post["ts"] = it["ts"]
    except Exception:
        pass


async def warm(ch):
    """Fill the cache with the newest posts of a channel."""
    try:
        msgs = []
        async for m in client.iter_messages(ch, limit=MAX_ITEMS):
            msgs.append(m)
        for m in reversed(msgs):
            it = build_item(ch, m)
            if not it["text"] and not m.photo and not it["isv"]:
                continue
            await grab_media(ch, m, it)
            add_item(ch, it)
    except Exception as e:
        print("warm failed for %s: %r" % (ch, e))


async def telegram_loop():
    global client, connected
    while True:
        try:
            client = TelegramClient(StringSession(SESSION), API_ID, API_HASH, connection_retries=None)
            await client.connect()
            if not await client.is_user_authorized():
                print("session is not authorized")
                connected = False
                await asyncio.sleep(30)
                continue
            connected = True
            for ch in CHANNELS:
                await warm(ch)
            client.add_event_handler(on_new)
            print("telegram connected, channels: %s" % ",".join(CHANNELS))
            while client.is_connected():
                await asyncio.sleep(20)
            connected = False
        except Exception as e:
            connected = False
            print("telegram loop error: %r" % e)
        await asyncio.sleep(5)


async def upstream_items(ch):
    if not UPSTREAM:
        return []
    try:
        async with ClientSession() as s:
            async with s.get("%s?ch=%s&t=%d" % (UPSTREAM, ch, int(time.time())), timeout=8) as r:
                if r.status != 200:
                    return []
                d = await r.json(content_type=None)
                return d.get("items") or []
    except Exception:
        return []


async def feed(request):
    if request.query.get("dl"):
        return await proxy_dl(request)
    ch = request.query.get("ch") or (CHANNELS[0] if CHANNELS else "fpl_iraq")
    merged = OrderedDict()
    for it in cache.get(ch, []):
        merged[it["id"]] = it
    for it in await upstream_items(ch):
        merged.setdefault(it.get("id"), it)
    items = [v for v in merged.values() if v.get("id")]
    items.sort(key=lambda x: -int(x.get("ts") or 0))
    return web.json_response(
        {
            "generated": int(time.time()),
            "channel": ch,
            "channel_url": "https://t.me/%s" % ch,
            "items": items[:70],
        },
        headers=CORS,
    )


async def media_handler(request):
    key = request.match_info["key"]
    hit = media.get(key)
    if not hit:
        return web.Response(status=404, headers=CORS)
    data, ct = hit
    return web.Response(body=data, content_type=ct, headers={
        "Access-Control-Allow-Origin": "*",
        "Cache-Control": "public, max-age=604800, immutable",
    })


async def proxy_dl(request):
    url = request.query.get("dl")
    try:
        async with ClientSession() as s:
            async with s.get("%s?dl=%s" % (UPSTREAM, url), timeout=30) as r:
                body = await r.read()
                return web.Response(body=body, status=r.status, content_type=r.content_type, headers={
                    "Access-Control-Allow-Origin": "*",
                })
    except Exception:
        return web.Response(status=502, headers=CORS)


async def health(request):
    return web.json_response({
        "ok": True,
        "telegram": connected,
        "channels": CHANNELS,
        "cached": {ch: len(v) for ch, v in cache.items()},
        "media_items": len(media),
        "media_bytes": media_bytes,
        "last_post_ts": last_post["ts"],
        "uptime_s": int(time.time() - started_at),
    }, headers=CORS)



async def _qr_flow():
    global client, connected
    try:
        import qrcode

        def render(url):
            buf = io.BytesIO()
            qrcode.make(url).save(buf, format="PNG")
            qr_state["png"] = buf.getvalue()
            qr_state["url"] = url

        c = TelegramClient(StringSession(), API_ID, API_HASH)
        await c.connect()
        qr = await c.qr_login()
        render(qr.url)
        deadline = time.time() + 900
        while time.time() < deadline:
            try:
                await asyncio.wait_for(qr.wait(timeout=25), timeout=30)
                break
            except Exception:
                await qr.recreate()
                render(qr.url)
        if await c.is_user_authorized():
            qr_state["session"] = c.session.save()
            qr_state["authorized"] = True
            client = c
            connected = True
            for ch in CHANNELS:
                await warm(ch)
            c.add_event_handler(on_new)
        else:
            qr_state["error"] = "not authorized in time"
    except Exception as e:
        qr_state["error"] = repr(e)


def _admin_ok(request):
    return bool(ADMIN_KEY) and request.query.get("k") == ADMIN_KEY


async def qr_start(request):
    if not _admin_ok(request):
        return web.Response(status=403)
    asyncio.create_task(_qr_flow())
    return web.json_response({"started": True})


async def qr_png(request):
    if not _admin_ok(request):
        return web.Response(status=403)
    if not qr_state["png"]:
        return web.Response(status=404)
    return web.Response(body=qr_state["png"], content_type="image/png", headers={"Cache-Control": "no-store"})


async def qr_status(request):
    if not _admin_ok(request):
        return web.Response(status=403)
    return web.json_response({
        "authorized": qr_state["authorized"],
        "has_qr": bool(qr_state["png"]),
        "error": qr_state["error"],
        "session_len": len(qr_state["session"]),
        "url": qr_state["url"],
    })


async def qr_session(request):
    if not _admin_ok(request):
        return web.Response(status=403)
    if not qr_state["session"]:
        return web.Response(status=404)
    return web.json_response({"session": qr_state["session"]})


async def push(request):
    if not _admin_ok(request):
        return web.Response(status=403, headers=CORS)
    try:
        d = json.loads(await request.text())
    except Exception:
        return web.Response(status=400, headers=CORS)
    ch = str(d.get("ch") or "")
    mid = str(d.get("mid") or "")
    if not ch or not mid:
        return web.Response(status=400, headers=CORS)
    it = {
        "id": "%s/%s" % (ch, mid),
        "ts": int(d.get("ts") or time.time()),
        "text": str(d.get("text") or ""),
        "img": "",
        "vid": "",
        "isv": 1 if d.get("isv") else 0,
        "ph": 1 if d.get("ph") else 0,
        "l": "https://t.me/%s/%s" % (ch, mid),
    }
    b64 = d.get("img_b64")
    if b64:
        try:
            if put_media(it["id"], base64.b64decode(b64)):
                it["img"] = media_url(it["id"])
        except Exception:
            pass
    bucket = cache.setdefault(ch, [])
    prev = next((x for x in bucket if x["id"] == it["id"]), None)
    if prev:
        if prev.get("img") and not it["img"]:
            it["img"] = prev["img"]
        it["ts"] = prev["ts"]
    bucket[:] = [x for x in bucket if x["id"] != it["id"]]
    add_item(ch, it)
    last_post["ts"] = it["ts"]
    return web.json_response({"ok": True, "id": it["id"]}, headers=CORS)


# ---- managed channel list (handle -> {status, added}) ----
import hmac
import re

channels = OrderedDict()
gh_sha = {"v": None}
HANDLE_RE = re.compile(r"^[A-Za-z0-9_]{4,64}$")


def clean_handle(h):
    h = str(h or "").strip()
    h = re.sub(r"^(https?://)?(t\.me|telegram\.me)/", "", h, flags=re.I)
    h = h.lstrip("@").split("/")[0].split("?")[0]
    return h if HANDLE_RE.match(h) else ""


def seed_channels():
    for h in DEFAULT_HANDLES:
        channels.setdefault(h, {"status": "active", "added": int(time.time())})


def channels_payload():
    return {"channels": [{"handle": h, "status": v["status"], "added": v["added"]} for h, v in channels.items()]}


async def gh_call(method, path, body=None):
    if not GH_TOKEN:
        return None
    url = "https://api.github.com/repos/%s/%s" % (GH_REPO, path)
    hdr = {"Authorization": "Bearer " + GH_TOKEN, "Accept": "application/vnd.github+json", "User-Agent": "pm-feed"}
    try:
        async with ClientSession() as s:
            async with s.request(method, url, headers=hdr, json=body, timeout=15) as r:
                if r.status >= 300:
                    return {"_status": r.status}
                return await r.json()
    except Exception:
        return None


async def gh_load():
    r = await gh_call("GET", "contents/%s?ref=%s" % (GH_STATE_FILE, GH_STATE_BRANCH))
    if not r or "_status" in r:
        return False
    try:
        data = json.loads(base64.b64decode(r["content"]).decode("utf-8"))
        gh_sha["v"] = r.get("sha")
        b = data.get("bot") or {}
        bot_cfg["chat"] = b.get("chat")
        bot_cfg["owner"] = b.get("owner")
        bot_sent.clear()
        bot_sent.extend(b.get("sent") or [])
        channels.clear()
        for c in data.get("channels", []):
            h = clean_handle(c.get("handle"))
            if h:
                channels[h] = {"status": c.get("status", "active"), "added": int(c.get("added") or time.time())}
        return True
    except Exception:
        return False


async def gh_save():
    if not GH_TOKEN:
        return
    _p = channels_payload()
    _p["bot"] = {"chat": bot_cfg.get("chat"), "owner": bot_cfg.get("owner"), "sent": list(bot_sent)[-300:]}
    content = base64.b64encode(json.dumps(_p, ensure_ascii=False, indent=1).encode("utf-8")).decode()
    body = {"message": "channels state", "content": content, "branch": GH_STATE_BRANCH}
    if gh_sha["v"]:
        body["sha"] = gh_sha["v"]
    r = await gh_call("PUT", "contents/%s" % GH_STATE_FILE, body)
    if r and "_status" in r and r["_status"] in (404, 409, 422):
        # branch missing or stale sha: refresh sha, or create branch from default
        await gh_load()
        if gh_sha["v"]:
            body["sha"] = gh_sha["v"]
        else:
            body.pop("sha", None)
            repo = await gh_call("GET", "")
            base = (repo or {}).get("default_branch", "main")
            ref = await gh_call("GET", "git/ref/heads/%s" % base)
            sha = ((ref or {}).get("object") or {}).get("sha")
            if sha:
                await gh_call("POST", "git/refs", {"ref": "refs/heads/%s" % GH_STATE_BRANCH, "sha": sha})
        r = await gh_call("PUT", "contents/%s" % GH_STATE_FILE, body)
    if r and "content" in r:
        gh_sha["v"] = r["content"].get("sha")


def _admin_secret_ok(request):
    return bool(ADMIN_SECRET) and hmac.compare_digest(request.headers.get("X-Admin", ""), ADMIN_SECRET)


async def preflight(request):
    return web.Response(status=204, headers=CORS)


async def channels_get(request):
    return web.json_response(channels_payload(), headers=CORS)


async def _handle_body(request):
    try:
        d = json.loads(await request.text())
    except Exception:
        return ""
    return clean_handle(d.get("handle"))


async def channels_add(request):
    if not ADMIN_SECRET:
        return web.json_response({"error": "admin secret not configured"}, status=503, headers=CORS)
    if not _admin_secret_ok(request):
        return web.json_response({"error": "forbidden"}, status=403, headers=CORS)
    h = await _handle_body(request)
    if not h:
        return web.json_response({"error": "bad handle"}, status=400, headers=CORS)
    cur = channels.get(h)
    if not cur or cur["status"] == "removing":
        channels[h] = {"status": "active" if (cur and cur["status"] == "removing") else "pending", "added": int(time.time())}
        await gh_save()
    return web.json_response(channels_payload(), headers=CORS)


async def channels_remove(request):
    if not ADMIN_SECRET:
        return web.json_response({"error": "admin secret not configured"}, status=503, headers=CORS)
    if not _admin_secret_ok(request):
        return web.json_response({"error": "forbidden"}, status=403, headers=CORS)
    h = await _handle_body(request)
    if h in FIXED_FORWARD:
        return web.json_response(channels_payload(), headers=CORS)   # fixed forwarding channels stay
    if h in channels:
        channels[h]["status"] = "removing"
        await gh_save()
    return web.json_response(channels_payload(), headers=CORS)


async def channels_ack(request):
    """Watcher-only (push key): status active | deleted for a handle."""
    if not _admin_ok(request):
        return web.Response(status=403, headers=CORS)
    h = clean_handle(request.query.get("handle"))
    st = request.query.get("status")
    if h in channels:
        if st == "deleted":
            channels.pop(h, None)
            if h not in ("fpl_iraq", "Barca_Studio_News", "YSMSPRZ72"):
                cache.pop(h, None)
        elif st in ("active", "pending", "removing"):
            channels[h]["status"] = st
        await gh_save()
    return web.json_response(channels_payload(), headers=CORS)


async def channels_startup(app):
    if not await gh_load():
        seed_channels()
    for fh in FIXED_FORWARD:
        if fh not in channels or channels[fh]["status"] != "active":
            channels[fh] = {"status": "active", "added": int(time.time())}
    await gh_save()


# ---- server-side poller for the managed (forwarding) channels: public t.me/s preview ----
import html as _html
POLL_SECONDS = 5
seen_max = {}
poll_fail = {}


def _strip(t):
    t = re.sub(r"<br\s*/?>", "\n", t)
    t = re.sub(r"<[^>]+>", "", t)
    return _html.unescape(t).strip()


def parse_preview(h, page):
    out = []
    parts = re.split(r'(?=<div class="tgme_widget_message [^"]*" data-post=")', page)
    for p in parts:
        m = re.match(r'<div class="tgme_widget_message [^"]*" data-post="([^"/]+)/(\d+)"', p)
        if not m or m.group(1).lower() != h.lower():
            continue
        mid = int(m.group(2))
        tm = re.search(r'<time[^>]*datetime="([^"]+)"', p)
        ts = int(time.time())
        if tm:
            try:
                from datetime import datetime
                ts = int(datetime.fromisoformat(tm.group(1)).timestamp())
            except Exception:
                pass
        # drop the quoted reply preview so only the message's own text is used
        p = re.sub(r'<a class="tgme_widget_message_reply[^"]*".*?</a>', '', p, flags=re.S)
        tx = re.search(r'<div class="tgme_widget_message_text js-message_text[^"]*"[^>]*>(.*?)</div>', p, re.S) or re.search(r'<div class="tgme_widget_message_text(?![^"]*js-message_reply_text)[^"]*"[^>]*>(.*?)</div>', p, re.S)
        im = re.search(r"tgme_widget_message_photo_wrap[^>]*background-image:url\('([^']+)'\)", p)
        out.append({"mid": mid, "ts": ts, "text": _strip(tx.group(1)) if tx else "",
                    "img": im.group(1) if im else "", "isv": 1 if "tgme_widget_message_video" in p else 0})
    return out


async def preview_item(sess, h, m):
    it = {"id": "%s/%s" % (h, m["mid"]), "ts": m["ts"], "text": m["text"], "img": "", "vid": "",
          "isv": m["isv"], "l": "https://t.me/%s/%s" % (h, m["mid"]), "seen_at": int(time.time())}
    if m["img"]:
        it["img"] = m["img"]
        try:
            async with sess.get(m["img"], timeout=6) as r:
                if r.status == 200:
                    data = await r.read()
                    if put_media(it["id"], data):
                        it["img"] = media_url(it["id"])
        except Exception:
            pass
    return it


async def poll_one(sess, h):
    try:
        async with sess.get("https://t.me/s/%s" % h, headers={"User-Agent": "Mozilla/5.0"}, timeout=8) as r:
            if r.status != 200:
                return
            page = await r.text()
    except Exception:
        return
    msgs = parse_preview(h, page)
    if not msgs:
        poll_fail[h] = poll_fail.get(h, 0) + 1
        return
    top = max(m["mid"] for m in msgs)
    have = {x["id"] for x in cache.get(h, [])}
    for m in msgs:                      # tab-sourced item missing its photo: fill from the preview
        k = "%s/%s" % (h, m["mid"])
        if m["img"] and k in have:
            ex = next((x for x in cache.get(h, []) if x["id"] == k), None)
            if ex is not None and not ex.get("img") and not ex.get("seen_at"):
                pi = await preview_item(sess, h, m)
                ex["img"] = pi["img"]
    if h not in seen_max:
        seen_max[h] = top
        if h in SITE_HANDLES:          # site feeds: fill the cache with the latest posts at start
            for m in sorted(msgs, key=lambda x: x["mid"]):
                if "%s/%s" % (h, m["mid"]) not in have:
                    add_item(h, await preview_item(sess, h, m))
        else:                          # forwarding channels: after a restart, catch posts from the last 3 minutes
            for m in sorted(msgs, key=lambda x: x["mid"]):
                if m.get("ts", 0) > time.time() - 180 and "%s/%s" % (h, m["mid"]) not in have:
                    it = await preview_item(sess, h, m)
                    add_item(h, it)
                    last_post["ts"] = it["ts"]
    else:
        for m in sorted(msgs, key=lambda x: x["mid"]):
            if m["mid"] > seen_max[h] and "%s/%s" % (h, m["mid"]) not in have:
                it = await preview_item(sess, h, m)
                add_item(h, it)
                last_post["ts"] = it["ts"]
        seen_max[h] = max(seen_max[h], top)
    if channels.get(h, {}).get("status") == "pending":
        channels[h]["status"] = "active"
        await gh_save()


async def poll_loop():
    await asyncio.sleep(2)
    async with ClientSession() as sess:
        while True:
            try:
                changed = False
                for h in list(channels.keys()):
                    if channels[h]["status"] == "removing":
                        channels.pop(h, None)
                        seen_max.pop(h, None)
                        if h not in SITE_HANDLES:
                            cache.pop(h, None)
                        changed = True
                if changed:
                    await gh_save()
                hs = [h for h, v in channels.items() if v["status"] in ("pending", "active") and h not in SITE_HANDLES] + list(SITE_POLL)
                if hs:
                    await asyncio.gather(*[poll_one(sess, h) for h in hs])
            except Exception:
                pass
            await asyncio.sleep(POLL_SECONDS)



# ---- Telegram bot delivery (posts of the forwarding channels -> the owner's Telegram) ----
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
bot_cfg = {"chat": None, "owner": None}
bot_sent = []                  # ids already delivered (persisted, last 300)
bot_state = {}                 # id -> {"t": text sent, "i": image sent, "run": bool}
bot_lock = asyncio.Lock()
BOT_MAX_AGE = 900              # never send posts older than this many seconds


def bot_forward_channels():
    return [h for h, v in channels.items() if v["status"] in ("pending", "active")]


def bot_enqueue(ch, it):
    try:
        if not BOT_TOKEN or not bot_cfg.get("chat"):
            return
        if ch not in bot_forward_channels():
            return
        if time.time() - it["ts"] > BOT_MAX_AGE:
            return
        iid = it["id"]
        st = bot_state.setdefault(iid, {"t": iid in bot_sent, "i": iid in bot_sent, "run": False})
        if st["run"]:
            return
        if st["t"] and (st["i"] or not it.get("img")):
            return
        st["run"] = True
        asyncio.get_event_loop().create_task(bot_deliver(ch, iid))
    except Exception:
        pass


def _find_item(ch, iid):
    return next((x for x in cache.get(ch, []) if x["id"] == iid), None)


async def bot_api(sess, method, data=None, form=None):
    url = "https://api.telegram.org/bot%s/%s" % (BOT_TOKEN, method)
    try:
        if form is not None:
            async with sess.post(url, data=form, timeout=30) as r:
                return await r.json()
        async with sess.post(url, json=data or {}, timeout=30) as r:
            return await r.json()
    except Exception:
        return None


async def bot_send_photo(sess, it, caption):
    from aiohttp import FormData
    chat = bot_cfg["chat"]
    key = it["id"]
    blob = media.get(key)
    if blob:
        f = FormData()
        f.add_field("chat_id", str(chat))
        if caption:
            f.add_field("caption", caption)
        f.add_field("photo", blob[0], filename="p.jpg", content_type=blob[1])
        return await bot_api(sess, "sendPhoto", form=f)
    url = it.get("img") or ""
    if url.startswith("http"):
        d = {"chat_id": chat, "photo": url}
        if caption:
            d["caption"] = caption
        return await bot_api(sess, "sendPhoto", data=d)
    return None


async def bot_deliver(ch, iid):
    st = bot_state[iid]
    try:
        async with bot_lock:
            async with ClientSession() as sess:
                it = _find_item(ch, iid)
                if not it:
                    return
                if not st["t"]:
                    if it.get("ph") and not it.get("img"):          # photo post: give the image a few seconds
                        for _ in range(16):
                            await asyncio.sleep(0.4)
                            it = _find_item(ch, iid) or it
                            if it.get("img"):
                                break
                    text = (it.get("text") or "").strip()
                    if it.get("isv"):
                        text = (text + "\n\n" + it["l"]).strip()
                    chat = bot_cfg["chat"]
                    ok = False
                    if it.get("img"):
                        if text and len(text) <= 1024:
                            r = await bot_send_photo(sess, it, text)
                            ok = bool(r and r.get("ok"))
                        else:
                            r = await bot_send_photo(sess, it, "")
                            ok = bool(r and r.get("ok"))
                            if ok and text:
                                await bot_api(sess, "sendMessage", {"chat_id": chat, "text": text[:4096]})
                        st["i"] = ok
                    elif text:
                        r = await bot_api(sess, "sendMessage", {"chat_id": chat, "text": text[:4096]})
                        ok = bool(r and r.get("ok"))
                    else:
                        ok = True
                    if ok:
                        st["t"] = True
                        bot_sent.append(iid)
                        del bot_sent[:-300]
                        asyncio.get_event_loop().create_task(gh_save())
                else:
                    it = _find_item(ch, iid) or it
                    if it.get("img") and not st["i"]:               # image arrived after the text: follow-up photo
                        r = await bot_send_photo(sess, it, "")
                        if r and r.get("ok"):
                            st["i"] = True
    except Exception:
        pass
    finally:
        st["run"] = False
        it2 = _find_item(ch, iid)
        if it2 and st["t"] and it2.get("img") and not st["i"]:
            bot_enqueue(ch, it2)


async def bot_updates_loop():
    """Long-poll the bot for the owner's /start so we learn the chat id."""
    off = 0
    async with ClientSession() as sess:
        while True:
            if not BOT_TOKEN:
                await asyncio.sleep(30)
                continue
            r = await bot_api(sess, "getUpdates", {"offset": off, "timeout": 25, "allowed_updates": ["message"]})
            if not r or not r.get("ok"):
                await asyncio.sleep(5)
                continue
            for u in r.get("result", []):
                off = u["update_id"] + 1
                m = u.get("message") or {}
                frm = (m.get("from") or {}).get("id")
                chat = (m.get("chat") or {}).get("id")
                if not chat or not frm or (m.get("chat") or {}).get("type") != "private":
                    continue
                owner = bot_cfg.get("owner")
                if owner and int(owner) != int(frm):
                    continue                      # only the owner can switch the bot on
                if not owner:
                    continue                      # owner id must be set first (admin endpoint)
                if str(m.get("text", "")).startswith("/start"):
                    bot_cfg["chat"] = chat
                    await gh_save()
                    await bot_api(sess, "sendMessage", {"chat_id": chat, "text": "تم التشغيل ✅"})


async def bot_owner(request):
    if not _admin_ok(request):
        return web.Response(status=403, headers=CORS)
    try:
        bot_cfg["owner"] = int(request.query.get("id", ""))
    except Exception:
        return web.json_response({"error": "bad id"}, status=400, headers=CORS)
    await gh_save()
    return web.json_response({"ok": True, "owner_set": True, "chat_set": bool(bot_cfg.get("chat"))}, headers=CORS)


async def bot_status(request):
    if not _admin_ok(request):
        return web.Response(status=403, headers=CORS)
    return web.json_response({"token": bool(BOT_TOKEN), "owner_set": bool(bot_cfg.get("owner")),
                              "chat_set": bool(bot_cfg.get("chat")), "sent": len(bot_sent)}, headers=CORS)


async def start_bg(app):
    app["tg"] = asyncio.create_task(telegram_loop())
    app["poll"] = asyncio.create_task(poll_loop())
    app["botu"] = asyncio.create_task(bot_updates_loop())


async def stop_bg(app):
    t = app.get("tg")
    if t:
        t.cancel()


app = web.Application()
app.router.add_get("/", feed)
app.router.add_get("/feed", feed)
app.router.add_get("/m/{key:.*}", media_handler)
app.router.add_get("/healthz", health)
app.router.add_get("/bot/owner", bot_owner)
app.router.add_get("/bot/status", bot_status)
app.router.add_post("/push", push)
app.router.add_get("/channels", channels_get)
app.router.add_post("/channels/add", channels_add)
app.router.add_post("/channels/remove", channels_remove)
app.router.add_get("/channels/ack", channels_ack)
app.router.add_route("OPTIONS", "/{tail:.*}", preflight)
app.router.add_get("/qr/start", qr_start)
app.router.add_get("/qr.png", qr_png)
app.router.add_get("/qr/status", qr_status)
app.router.add_get("/qr/session", qr_session)
app.on_startup.append(channels_startup)
app.on_startup.append(start_bg)
app.on_cleanup.append(stop_bg)

if __name__ == "__main__":
    web.run_app(app, host="0.0.0.0", port=PORT)
