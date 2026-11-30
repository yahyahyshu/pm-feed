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

MAX_ITEMS = 90
MAX_PHOTO = 700_000          # bytes per stored photo
MEDIA_BUDGET = 40_000_000    # total bytes of stored photos

CORS = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Headers": "*",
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
    bucket[:] = [x for x in bucket if x["id"] != it["id"]]
    add_item(ch, it)
    last_post["ts"] = it["ts"]
    return web.json_response({"ok": True, "id": it["id"]}, headers=CORS)


async def start_bg(app):
    app["tg"] = asyncio.create_task(telegram_loop())


async def stop_bg(app):
    t = app.get("tg")
    if t:
        t.cancel()


app = web.Application()
app.router.add_get("/", feed)
app.router.add_get("/feed", feed)
app.router.add_get("/m/{key:.*}", media_handler)
app.router.add_get("/healthz", health)
app.router.add_post("/push", push)
app.router.add_get("/qr/start", qr_start)
app.router.add_get("/qr.png", qr_png)
app.router.add_get("/qr/status", qr_status)
app.router.add_get("/qr/session", qr_session)
app.on_startup.append(start_bg)
app.on_cleanup.append(stop_bg)

if __name__ == "__main__":
    web.run_app(app, host="0.0.0.0", port=PORT)
