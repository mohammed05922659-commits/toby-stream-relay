"""TOBY TV stream relay.

Re-emits playlists and media that the operator owns or is licensed to use.
It does not host or discover content: every URL comes from the caller or from
a playlist the caller supplies.
"""
import base64
import binascii
import html as htmlmod
import hmac
import ipaddress
import json
import os
import re
import socket
import time
from urllib.parse import urljoin, urlsplit

import requests
from flask import Flask, Response, jsonify, request, stream_with_context
from werkzeug.middleware.proxy_fix import ProxyFix

import storage

app = Flask(__name__)
app.wsgi_app = ProxyFix(app.wsgi_app, x_proto=1, x_host=1)

TOKEN = os.environ.get("RELAY_TOKEN", "").strip()
ALLOWED_HOSTS = {
    h.strip().lower().lstrip(".")
    for h in os.environ.get("RELAY_ALLOWED_HOSTS", "").split(",")
    if h.strip()
}
USER_AGENT = os.environ.get("RELAY_USER_AGENT", "TOBY-TV-Relay/1.0").strip() or "TOBY-TV-Relay/1.0"
SOURCES_FILE = os.environ.get(
    "RELAY_SOURCES_FILE",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "sources.json"),
)
TIMEOUT = (15, 30)
MAX_PLAYLIST_BYTES = 5 * 1024 * 1024
CHUNK = 64 * 1024
URI_ATTR = re.compile(r'URI="([^"]+)"', re.IGNORECASE)
STREAM_URL_RE = re.compile(r'https?://[^\s"\'<>\\)]+?\.m3u8(?:\?[^\s"\'<>\\)]*)?', re.IGNORECASE)
TITLE_RE = re.compile(r'<title[^>]*>(.*?)</title>', re.IGNORECASE | re.DOTALL)


class RelayError(Exception):
    def __init__(self, message, status=400):
        super().__init__(message)
        self.message = message
        self.status = status


@app.after_request
def cors(response):
    response.headers["Access-Control-Allow-Origin"] = "*"
    response.headers["Access-Control-Allow-Headers"] = "Range, X-Relay-Token, Content-Type"
    response.headers["Access-Control-Expose-Headers"] = "Content-Length, Content-Range, Accept-Ranges"
    return response


def authorized():
    if not TOKEN:
        return True
    supplied = request.args.get("token") or request.headers.get("X-Relay-Token", "")
    return hmac.compare_digest(supplied.strip(), TOKEN)


def is_allowed_host(host):
    host = (host or "").lower().rstrip(".")
    if not host:
        return False
    if ALLOWED_HOSTS:
        return any(host == allowed or host.endswith("." + allowed) for allowed in ALLOWED_HOSTS)
    # Without an allowlist, refuse hosts that resolve to private/local addresses.
    try:
        infos = socket.getaddrinfo(host, 443, proto=socket.IPPROTO_TCP)
    except OSError:
        return False
    for info in infos:
        ip = ipaddress.ip_address(info[4][0])
        if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved or ip.is_multicast:
            return False
    return True


def validate_url(url):
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https"):
        raise RelayError("unsupported_url_scheme")
    if not is_allowed_host(parts.hostname):
        raise RelayError("host_not_allowed", 403)
    return url


def normalize_source(item):
    if not isinstance(item, dict):
        raise RelayError("invalid_source")
    url = str(item.get("url") or "").strip()
    if not url:
        raise RelayError("missing_url")
    validate_url(url)
    name = str(item.get("name") or "").strip() or urlsplit(url).hostname or "مصدر"
    kind = str(item.get("kind") or "live").strip().lower()
    if kind in ("movie", "movies", "film", "films", "series", "vod"):
        kind = "movies"
    else:
        kind = "live"
    source_type = str(item.get("type") or "").strip().lower()
    if kind == "movies":
        source_type = "series" if source_type in ("series", "show", "tv") else ("movie" if source_type in ("movie", "film") else "")
    else:
        source_type = ""

    def small_int(value):
        try:
            number = int(value)
        except (TypeError, ValueError):
            return 0
        return number if 0 <= number <= 9999 else 0

    return {
        "name": name[:120],
        "url": url,
        "kind": kind,
        "group": str(item.get("group") or "").strip()[:80],
        "logo": str(item.get("logo") or "").strip()[:2000],
        "referer": str(item.get("referer") or "").strip()[:2000],
        "user_agent": str(item.get("user_agent") or "").strip()[:500],
        "type": source_type,
        "show": str(item.get("show") or "").strip()[:120],
        "season": small_int(item.get("season")),
        "episode": small_int(item.get("episode")),
    }


_db_ready = False


def ensure_db():
    global _db_ready
    if not _db_ready:
        try:
            storage.init_db()
            storage.import_legacy_json(SOURCES_FILE)
            _db_ready = True
        except Exception:
            app.logger.exception("database init failed")
    return _db_ready


def clear_catalog_cache():
    _catalog_cache.clear()


def load_sources():
    items = []
    if ensure_db():
        try:
            for item in storage.list_sources():
                items.append(normalize_source(item))
        except Exception:
            app.logger.exception("cannot read sources")
    raw = os.environ.get("RELAY_SOURCES", "").strip()
    if raw:
        try:
            parsed = json.loads(raw)
        except ValueError:
            parsed = []
        for item in parsed if isinstance(parsed, list) else []:
            try:
                items.append(normalize_source(item))
            except RelayError:
                continue
    return items


def b64_encode(url):
    return base64.urlsafe_b64encode(url.encode("utf-8")).decode("ascii").rstrip("=")


def b64_decode(value):
    raw = value.strip()
    if not raw or len(raw) > 8192:
        raise RelayError("invalid_source")
    try:
        padded = raw + "=" * (-len(raw) % 4)
        url = base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8")
    except (binascii.Error, ValueError, UnicodeDecodeError):
        raise RelayError("invalid_source")
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https"):
        raise RelayError("unsupported_url_scheme")
    return url


def upstream_headers(referer="", user_agent="", extra=None):
    headers = {
        "User-Agent": (user_agent or USER_AGENT).strip() or USER_AGENT,
        "Accept": "*/*",
    }
    if referer:
        headers["Referer"] = referer
    if extra:
        headers.update(extra)
    return headers


def proxy_url(target, base_url, referer="", user_agent=""):
    query = "u=" + b64_encode(target)
    if referer:
        query += "&r=" + b64_encode(referer)
    if user_agent:
        query += "&ua=" + b64_encode(user_agent)
    if TOKEN:
        query += "&token=" + TOKEN
    return base_url + "/stream?" + query


def rewrite_lines(text, source_url, base_url, referer="", user_agent=""):
    """Rewrite playlist lines so every segment, key and variant URL goes via the relay."""
    out = []
    pending_ref, pending_ua = referer, user_agent
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.startswith("#"):
            lower = line.lower()
            if lower.startswith("#extvlcopt:http-referrer="):
                pending_ref = line.split("=", 1)[1]
                continue
            if lower.startswith("#extvlcopt:http-user-agent="):
                pending_ua = line.split("=", 1)[1]
                continue
            if lower.startswith("#ext-x-referrer:"):
                pending_ref = line.split(":", 1)[1]
                continue
            if lower.startswith("#ext-x-user-agent:"):
                pending_ua = line.split(":", 1)[1]
                continue

            def replace_uri(match):
                absolute = urljoin(source_url, match.group(1))
                return 'URI="' + proxy_url(absolute, base_url, pending_ref, pending_ua) + '"'

            if 'URI="' in line:
                line = URI_ATTR.sub(replace_uri, line)
            out.append(line)
        else:
            absolute = urljoin(source_url, line)
            out.append(proxy_url(absolute, base_url, pending_ref, pending_ua))
    return "\n".join(out) + "\n"


def fetch_playlist(url, referer="", user_agent=""):
    try:
        upstream = requests.get(url, headers=upstream_headers(referer, user_agent), timeout=TIMEOUT, stream=True)
    except requests.RequestException:
        raise RelayError("upstream_unavailable", 502)
    try:
        if upstream.status_code >= 400:
            raise RelayError("upstream_status_" + str(upstream.status_code), 502)
        ctype = (upstream.headers.get("Content-Type") or "").lower()
        if ctype.startswith(("video/", "audio/", "image/")):
            raise RelayError("not_a_playlist", 502)
        body = upstream.raw.read(MAX_PLAYLIST_BYTES + 1, decode_content=True)
        if len(body) > MAX_PLAYLIST_BYTES:
            raise RelayError("playlist_too_large", 502)
        text = body.decode("utf-8-sig", errors="replace")
        if "#EXTM3U" not in text:
            raise RelayError("not_a_playlist", 502)
        return text, upstream.url
    finally:
        upstream.close()


@app.get("/")
def index():
    return jsonify({
        "service": "TOBY stream relay",
        "endpoints": ["/health", "/playlist?url=", "/stream?u=", "/app.m3u", "/api/sources", "/api/site", "/api/version", "/api/backup", "/admin"],
        "storage": storage.ENGINE,
        "auth_required": bool(TOKEN),
        "allowlist": sorted(ALLOWED_HOSTS),
    })


@app.get("/health")
def health():
    return jsonify({"status": "ok", "service": "TOBY stream relay", "auth_required": bool(TOKEN)})


@app.get("/playlist")
def playlist():
    if not authorized():
        return jsonify({"error": "unauthorized"}), 401
    url = (request.args.get("url") or "").strip()
    if not url:
        return jsonify({"error": "missing_url"}), 400
    try:
        validate_url(url)
        referer = request.args.get("r") or ""
        user_agent = request.args.get("ua") or ""
        text, final_url = fetch_playlist(url, referer, user_agent)
        rewritten = rewrite_lines(text, final_url, request.url_root.rstrip("/"), referer, user_agent)
    except RelayError as exc:
        return jsonify({"error": exc.message}), exc.status
    except Exception:
        app.logger.exception("playlist relay failed")
        return jsonify({"error": "internal_error"}), 500
    return Response(rewritten, mimetype="application/vnd.apple.mpegurl",
                    headers={"Cache-Control": "no-store"})


@app.get("/stream")
def stream():
    if not authorized():
        return jsonify({"error": "unauthorized"}), 401
    try:
        target = b64_decode(request.args.get("u") or "")
        validate_url(target)
        referer = b64_decode(request.args["r"]) if request.args.get("r") else ""
        user_agent = b64_decode(request.args["ua"]) if request.args.get("ua") else ""
    except RelayError as exc:
        return jsonify({"error": exc.message}), exc.status

    extra = {}
    if request.headers.get("Range"):
        extra["Range"] = request.headers["Range"]
    try:
        upstream = requests.get(target, headers=upstream_headers(referer, user_agent, extra),
                                timeout=TIMEOUT, stream=True)
    except requests.RequestException:
        return jsonify({"error": "upstream_unavailable"}), 502

    content_type = (upstream.headers.get("Content-Type") or "").lower()
    looks_hls = ("mpegurl" in content_type or urlsplit(target).path.lower().endswith(".m3u8"))
    if upstream.status_code >= 400:
        upstream.close()
        return jsonify({"error": "upstream_status_" + str(upstream.status_code)}), 502

    if looks_hls:
        try:
            body = upstream.raw.read(MAX_PLAYLIST_BYTES + 1, decode_content=True)
        finally:
            upstream.close()
        if len(body) > MAX_PLAYLIST_BYTES:
            return jsonify({"error": "playlist_too_large"}), 502
        text = body.decode("utf-8-sig", errors="replace")
        if "#EXTM3U" in text:
            try:
                validate_url(upstream.url)
            except RelayError as exc:
                return jsonify({"error": exc.message}), exc.status
            rewritten = rewrite_lines(text, upstream.url, request.url_root.rstrip("/"), referer, user_agent)
            return Response(rewritten, mimetype="application/vnd.apple.mpegurl",
                            headers={"Cache-Control": "no-store"})
        return Response(body, status=upstream.status_code, mimetype=content_type or "application/octet-stream")

    headers = {}
    for name in ("Content-Type", "Content-Length", "Content-Range", "Accept-Ranges", "Cache-Control"):
        if upstream.headers.get(name):
            headers[name] = upstream.headers[name]
    headers.setdefault("Content-Type", "application/octet-stream")

    def generate():
        try:
            for chunk in upstream.iter_content(CHUNK):
                if chunk:
                    yield chunk
        finally:
            upstream.close()

    return Response(stream_with_context(generate()), status=upstream.status_code,
                    headers=headers, direct_passthrough=True)


def attr_value(value):
    return str(value or "").replace('"', "'").replace("\n", " ").strip()


def catalog_entry(source, base, tag="EXTINF"):
    attrs = []
    if source.get("logo"):
        attrs.append(f'tvg-logo="{attr_value(source["logo"])}"')
    if source.get("group"):
        attrs.append(f'group-title="{attr_value(source["group"])}"')
    if source.get("referer"):
        attrs.append(f'referrer="{attr_value(source["referer"])}"')
    if source.get("user_agent"):
        attrs.append(f'user-agent="{attr_value(source["user_agent"])}"')
    if source.get("kind") == "movies":
        media_type = source.get("type") or ("series" if source.get("show") else "")
        if media_type:
            attrs.append(f'tvg-type="{attr_value(media_type)}"')
        if source.get("show"):
            attrs.append(f'tvg-show="{attr_value(source["show"])}"')
        if source.get("season"):
            attrs.append(f'tvg-season="{source["season"]}"')
        if source.get("episode"):
            attrs.append(f'tvg-episode="{source["episode"]}"')
    suffix = (" " + " ".join(attrs)) if attrs else ""
    return f"#EXTINF:-1{suffix},{attr_value(source['name'])}"


HLS_MARKERS = ("#EXT-X-TARGETDURATION", "#EXT-X-STREAM-INF", "#EXT-X-MEDIA-SEQUENCE", "#EXT-X-PLAYLIST-TYPE")
CATALOG_TTL = 45
_catalog_cache = {}


def build_catalog(base, kind=""):
    rev = storage.revision() if ensure_db() else 0
    cache_key = (base, kind, rev)
    cached = _catalog_cache.get(cache_key)
    if cached and cached[0] > time.time():
        return cached[1]
    lines = ["#EXTM3U"]
    for source in load_sources():
        if kind and source.get("kind", "live") != kind:
            continue
        try:
            text, final_url = fetch_playlist(source["url"], source["referer"], source["user_agent"])
        except RelayError as exc:
            if exc.message not in ("not_a_playlist", "playlist_too_large"):
                continue
            lines.append(catalog_entry(source, base))
            lines.append(proxy_url(source["url"], base, source["referer"], source["user_agent"]))
            continue
        # An HLS media/master playlist is a single channel, not a channel list.
        if any(marker in text for marker in HLS_MARKERS) or "#EXTINF" not in text:
            lines.append(catalog_entry(source, base))
            lines.append(proxy_url(final_url, base, source["referer"], source["user_agent"]))
            continue
        body = rewrite_lines(text, final_url, base, source["referer"], source["user_agent"])
        lines.extend(line for line in body.splitlines() if line.strip() and not line.strip().startswith("#EXTM3U"))
    result = "\n".join(lines) + "\n"
    _catalog_cache[cache_key] = (time.time() + CATALOG_TTL, result)
    return result


@app.get("/app.m3u")
@app.get("/sources.m3u")
def app_m3u():
    if not authorized():
        return jsonify({"error": "unauthorized"}), 401
    kind = (request.args.get("kind") or "").strip().lower()
    if kind not in ("", "live", "movies"):
        return jsonify({"error": "invalid_kind"}), 400
    try:
        body = build_catalog(request.url_root.rstrip("/"), kind)
    except Exception:
        app.logger.exception("catalog build failed")
        return jsonify({"error": "internal_error"}), 500
    return Response(body, mimetype="application/vnd.apple.mpegurl",
                    headers={"Cache-Control": "no-store"})


def page_title(page):
    match = TITLE_RE.search(page)
    if not match:
        return ""
    title = htmlmod.unescape(re.sub(r"\s+", " ", match.group(1))).strip()
    return title[:120]


def find_stream_on_page(page_url):
    """Fetch a website page and look for a playable HLS stream URL on it."""
    try:
        resp = requests.get(page_url, headers=upstream_headers(), timeout=TIMEOUT, stream=True)
    except requests.RequestException:
        raise RelayError("site_unavailable", 502)
    try:
        if resp.status_code >= 400:
            raise RelayError("site_status_" + str(resp.status_code), 502)
        body = resp.raw.read(2 * 1024 * 1024 + 1, decode_content=True)
        if len(body) > 2 * 1024 * 1024:
            body = body[: 2 * 1024 * 1024]
        ctype = (resp.headers.get("Content-Type") or "").lower()
        final_url = resp.url
    finally:
        resp.close()
    text = body.decode("utf-8-sig", errors="replace")
    if "#EXTM3U" in text or "mpegurl" in ctype:
        return final_url, ""
    title = page_title(text)
    normalized = text.replace("\\/", "/").replace("&amp;", "&").replace("\\u0026", "&").replace("\\u002F", "/")
    candidates = []
    for match in STREAM_URL_RE.finditer(normalized):
        link = match.group(0)
        if link not in candidates:
            candidates.append(link)
    for link in candidates[:12]:
        try:
            validate_url(link)
            playlist, _ = fetch_playlist(link)
        except RelayError:
            continue
        if "#EXTM3U" in playlist:
            return link, title
    raise RelayError("no_stream_on_page", 404)


@app.route("/api/site", methods=["POST", "OPTIONS"])
def api_site():
    if request.method == "OPTIONS":
        return ("", 204)
    if not authorized():
        return jsonify({"error": "unauthorized"}), 401
    payload = request.get_json(silent=True) or {}
    page_url = str(payload.get("url") or "").strip()
    if not page_url:
        return jsonify({"error": "missing_url"}), 400
    try:
        validate_url(page_url)
        stream_url, title = find_stream_on_page(page_url)
        item = normalize_source({
            "name": payload.get("name") or title or urlsplit(page_url).hostname,
            "url": stream_url,
            "kind": payload.get("kind") or "live",
            "group": payload.get("group") or "موقع رسمي",
            "logo": payload.get("logo") or "",
            "referer": payload.get("referer") or "",
            "user_agent": payload.get("user_agent") or "",
        })
    except RelayError as exc:
        return jsonify({"error": exc.message}), exc.status
    if not ensure_db():
        return jsonify({"error": "database_unavailable"}), 503
    items = storage.list_sources()
    if any(str(x.get("url")) == item["url"] for x in items):
        return jsonify({"sources": items, "added": item, "duplicate": True})
    try:
        saved = storage.add_source(item)
    except Exception:
        app.logger.exception("cannot save source")
        return jsonify({"error": "cannot_save_sources"}), 500
    clear_catalog_cache()
    return jsonify({"sources": storage.list_sources(), "added": saved, "revision": storage.revision()})


@app.route("/api/sources", methods=["GET", "POST", "OPTIONS"])
def api_sources():
    if request.method == "OPTIONS":
        return ("", 204)
    if not authorized():
        return jsonify({"error": "unauthorized"}), 401
    if not ensure_db():
        return jsonify({"error": "database_unavailable"}), 503
    try:
        if request.method == "GET":
            return jsonify({"sources": storage.list_sources(), "revision": storage.revision(), "storage": storage.ENGINE})
        payload = request.get_json(silent=True) or {}
        try:
            item = normalize_source(payload)
        except RelayError as exc:
            return jsonify({"error": exc.message}), exc.status
        saved = storage.add_source(item)
        clear_catalog_cache()
        return jsonify({"sources": storage.list_sources(), "added": saved, "revision": storage.revision()})
    except Exception:
        app.logger.exception("sources api failed")
        return jsonify({"error": "database_error"}), 500


@app.route("/api/sources/<source_id>", methods=["PUT", "DELETE", "OPTIONS"])
def api_source_item(source_id):
    if request.method == "OPTIONS":
        return ("", 204)
    if not authorized():
        return jsonify({"error": "unauthorized"}), 401
    if not ensure_db():
        return jsonify({"error": "database_unavailable"}), 503
    try:
        if request.method == "PUT":
            payload = request.get_json(silent=True) or {}
            try:
                item = normalize_source(payload)
            except RelayError as exc:
                return jsonify({"error": exc.message}), exc.status
            updated = storage.update_source(source_id, item)
            if not updated:
                return jsonify({"error": "not_found"}), 404
            clear_catalog_cache()
            return jsonify({"sources": storage.list_sources(), "updated": updated, "revision": storage.revision()})
        deleted = storage.delete_source(source_id)
        if not deleted:
            return jsonify({"error": "not_found"}), 404
        clear_catalog_cache()
        return jsonify({"sources": storage.list_sources(), "revision": storage.revision()})
    except Exception:
        app.logger.exception("source item api failed")
        return jsonify({"error": "database_error"}), 500


@app.get("/api/version")
def api_version():
    if not authorized():
        return jsonify({"error": "unauthorized"}), 401
    if not ensure_db():
        return jsonify({"error": "database_unavailable"}), 503
    try:
        return jsonify({"revision": storage.revision()})
    except Exception:
        app.logger.exception("version api failed")
        return jsonify({"error": "database_error"}), 500


@app.get("/api/backup")
def api_backup():
    if not authorized():
        return jsonify({"error": "unauthorized"}), 401
    if not ensure_db():
        return jsonify({"error": "database_unavailable"}), 503
    try:
        data = {
            "service": "TOBY stream relay",
            "exported_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "revision": storage.revision(),
            "sources": storage.list_sources(),
        }
    except Exception:
        app.logger.exception("backup api failed")
        return jsonify({"error": "database_error"}), 500
    name = time.strftime("toby-backup-%Y%m%d-%H%M%S.json", time.gmtime())
    return Response(json.dumps(data, ensure_ascii=False, indent=2), mimetype="application/json",
                    headers={"Content-Disposition": 'attachment; filename="' + name + '"', "Cache-Control": "no-store"})


ADMIN_HTML = """<!doctype html>
<html lang="ar" dir="rtl"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>مصادر TOBY TV</title>
<style>
body{font-family:system-ui,Tahoma,sans-serif;background:#0b0c10;color:#f5efdf;margin:0;padding:24px}
main{max-width:760px;margin:auto}h1{color:#ffd35e;font-size:22px}
label{display:block;margin:10px 0 4px;font-size:13px;color:#cbbf9f}
input,select{width:100%;box-sizing:border-box;padding:10px;border-radius:9px;border:1px solid #6b5320;background:#14161d;color:#fff;direction:ltr}
button{padding:10px 18px;border-radius:9px;border:0;background:#e0ad35;color:#17120a;font-weight:700;cursor:pointer;margin-top:12px}
button.del{background:#4a2525;color:#ffd7d7;padding:5px 10px;margin:0}
.row{display:flex;justify-content:space-between;align-items:center;gap:8px;padding:10px;border:1px solid #3a2e18;border-radius:10px;margin-top:8px;background:#11131a}
.row small{display:block;color:#a99e86;direction:ltr;word-break:break-all}
#state,#siteState{margin-top:10px;color:#ffd35e;min-height:20px}
</style></head><body><main>
<h1>مصادر TOBY TV</h1>
<p>أضف رابط قناة أو قائمة M3U تملكها أو تملك ترخيصها. بعدها يظهر المصدر في التطبيق تلقائياً خلال دقيقتين (أو فوراً عند إعادة فتح التطبيق). وإذا حذفت مصدراً من القائمة هنا يختفي من التطبيق تلقائياً.</p>
<label>رمز السيرفر (RELAY_TOKEN)</label><input id="token" type="password" placeholder="الرمز السري" autocomplete="off">
<h2 style="color:#ffd35e;font-size:17px;margin:18px 0 4px">إضافة من الموقع الرسمي</h2>
<p style="font-size:13px;color:#cbbf9f;margin:0">ألصق رابط صفحة الموقع الرسمي (صفحة بث القناة) والسيرفر يبحث فيها عن رابط البث ويضيفه.</p>
<label>رابط الموقع الرسمي</label><input id="siteUrl" placeholder="https://www.example.com/live">
<div style="display:flex;gap:10px"><div style="flex:1"><label>اسم القناة (اختياري)</label><input id="siteName" placeholder="مثال: القناة الرسمية"></div><div style="flex:1"><label>النوع</label><select id="siteKind"><option value="live">قنوات البث المباشر</option><option value="movies">أفلام ومسلسلات</option></select></div></div>
<button id="addSite">＋ إضافة من الموقع الرسمي</button>
<div id="siteState"></div>
<h2 style="color:#ffd35e;font-size:17px;margin:22px 0 4px">إضافة فيلم</h2>
<label>اسم الفيلم</label><input id="mvTitle" placeholder="مثال: فيلم اسمه">
<label>رابط الفيلم (MP4 أو M3U8 تملكه أو مرخّص لك)</label><input id="mvUrl" placeholder="https://cdn.example.com/movie.mp4">
<div style="display:flex;gap:10px"><div style="flex:1"><label>رابط صورة الغلاف (اختياري)</label><input id="mvPoster" placeholder="https://image.tmdb.org/t/p/w500/..."></div><div style="flex:1"><label>التصنيف (اختياري)</label><input id="mvGroup" placeholder="أكشن"></div></div>
<button id="addMovie">＋ إضافة الفيلم</button>
<div id="mvState"></div>
<h2 style="color:#ffd35e;font-size:17px;margin:22px 0 4px">إضافة حلقة مسلسل</h2>
<div style="display:flex;gap:10px"><div style="flex:2"><label>اسم المسلسل</label><input id="srShow" placeholder="مثال: مسلسل اسمه"></div><div style="flex:1"><label>الموسم</label><input id="srSeason" type="number" min="1" value="1"></div><div style="flex:1"><label>الحلقة</label><input id="srEpisode" type="number" min="1" value="1"></div></div>
<label>رابط الحلقة (MP4 أو M3U8 تملكها أو مرخّصة لك)</label><input id="srUrl" placeholder="https://cdn.example.com/show-s01e01.mp4">
<div style="display:flex;gap:10px"><div style="flex:1"><label>رابط صورة الغلاف (اختياري)</label><input id="srPoster" placeholder="https://image.tmdb.org/t/p/w500/..."></div><div style="flex:1"><label>التصنيف (اختياري)</label><input id="srGroup" placeholder="دراما"></div></div>
<p style="font-size:12px;color:#cbbf9f;margin:6px 0 0">أضف حلقة لكل موسم/حلقة. التطبيق يجمعها تلقائياً تحت نفس المسلسل.</p>
<button id="addEpisode">＋ إضافة الحلقة</button>
<div id="srState"></div>
<h2 style="color:#ffd35e;font-size:17px;margin:22px 0 4px">إضافة قناة أو قائمة M3U</h2>
<label>اسم المصدر</label><input id="name" placeholder="مثال: قناتي">
<label>الرابط (M3U أو رابط بث مباشر)</label><input id="url" placeholder="https://cdn.example.com/playlist.m3u">
<label>النوع</label><select id="kind"><option value="live">قنوات البث المباشر</option><option value="movies">أفلام ومسلسلات</option></select>
<label>التصنيف (اختياري)</label><input id="group" placeholder="مثال: قنواتي">
<label>Referer (اختياري)</label><input id="referer" placeholder="https://example.com/">
<button id="add">إضافة المصدر</button>
<div id="state"></div>
<h2 style="color:#ffd35e;font-size:17px;margin:22px 0 4px">المصادر الحالية</h2>
<button id="backup" style="background:#2a3546;color:#dbe8ff">تنزيل نسخة احتياطية (JSON)</button>
<div id="list"></div>
</main><script>
const $=s=>document.getElementById(s);
const token=()=>$('token').value.trim();
const qtok=new URLSearchParams(location.search).get('token');
$('token').value=qtok||localStorage.getItem('toby.relay_token')||'';
if(qtok)localStorage.setItem('toby.relay_token',qtok);
$('token').onchange=()=>localStorage.setItem('toby.relay_token',token());
function setState(t){$('state').textContent=t;}
async function api(method,path,body){
 if(typeof path==='object'&&path!==null){body=path;path='/api/sources';}
 if(!path)path='/api/sources';
 const r=await fetch(path+'?token='+encodeURIComponent(token()),{method,headers:{'Content-Type':'application/json'},body:body?JSON.stringify(body):undefined});
 const j=await r.json().catch(()=>({}));
 if(!r.ok){
  const map={unauthorized:'الرمز غير صحيح',index_out_of_range:'المصدر غير موجود، أعد تحميل الصفحة'};
  throw Error(map[j.error]||j.error||('HTTP '+r.status));
 }
 return j;
}
async function refresh(){
 if(!token()){$('list').innerHTML='';return;}
 try{
  const j=await api('GET');
  $('list').innerHTML=(j.sources||[]).map((s,i)=>`<div class="row"><div><b>${esc(s.name)}</b> <small style="display:inline">[${s.kind==='movies'?(s.type==='series'?'مسلسل':'فيلم'):'بث مباشر'}]</small><small>${esc(s.url)}</small><small>${esc(s.group||'')}</small></div><button class="del" data-id="${esc(s.id)}">حذف</button></div>`).join('')||'<p>لا توجد مصادر بعد.</p>';
 }catch(e){setState('تعذّر التحميل: '+e.message);}
}
function esc(s){return String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));}
$('list').onclick=async e=>{
 const b=e.target.closest('button[data-id]');if(!b)return;
 if(!confirm('حذف المصدر؟ سيختفي من التطبيق فوراً.'))return;
 b.disabled=true;
 try{await api('DELETE','/api/sources/'+encodeURIComponent(b.dataset.id));setState('تم الحذف، سيختفي من التطبيق فوراً');refresh();}catch(err){b.disabled=false;setState('خطأ: '+err.message);}
};
$('backup').onclick=()=>{if(!token()){setState('اكتب الرمز أولاً');return;}window.open('/api/backup?token='+encodeURIComponent(token()),'_blank');};
$('addSite').onclick=async()=>{
 const url=$('siteUrl').value.trim();
 if(!url){$('siteState').textContent='أدخل رابط الموقع أولاً';return;}
 $('siteState').textContent='جارٍ البحث عن رابط البث في الموقع…';
 try{
  const j=await api('POST','/api/site',{url,name:$('siteName').value.trim(),kind:$('siteKind').value});
  $('siteState').textContent=j.duplicate?'هذا المصدر مضاف مسبقاً: '+j.added.name:'تمت الإضافة: '+j.added.name+' ← '+j.added.url;
  $('siteUrl').value='';$('siteName').value='';refresh();
 }catch(err){
  const map={no_stream_on_page:'لم أجد رابط بث (m3u8) في هذه الصفحة. جرّب رابط صفحة البث المباشر للقناة.',host_not_allowed:'هذا النطاق غير مسموح.'};
  $('siteState').textContent='خطأ: '+(map[err.message]||err.message);
 }
};
$('addMovie').onclick=async()=>{
 const name=$('mvTitle').value.trim(),url=$('mvUrl').value.trim();
 if(!name||!url){$('mvState').textContent='أدخل اسم الفيلم والرابط';return;}
 $('mvState').textContent='جارٍ الإضافة…';
 try{
  const j=await api('POST',{kind:'movies',type:'movie',name,url,logo:$('mvPoster').value.trim(),group:$('mvGroup').value.trim()||'أفلام'});
  $('mvState').textContent='تمت إضافة الفيلم: '+j.added.name+' (سيظهر في التطبيق خلال دقيقتين)';
  $('mvTitle').value='';$('mvUrl').value='';$('mvPoster').value='';refresh();
 }catch(err){$('mvState').textContent='خطأ: '+err.message;}
};
$('addEpisode').onclick=async()=>{
 const show=$('srShow').value.trim(),url=$('srUrl').value.trim();
 const season=Number($('srSeason').value||1),episode=Number($('srEpisode').value||1);
 if(!show||!url){$('srState').textContent='أدخل اسم المسلسل ورابط الحلقة';return;}
 if(!(season>=1)||!(episode>=1)){$('srState').textContent='أدخل رقم الموسم ورقم الحلقة';return;}
 const pad=n=>String(n).padStart(2,'0');
 $('srState').textContent='جارٍ الإضافة…';
 try{
  const j=await api('POST',{kind:'movies',type:'series',show,season,episode,name:`${show} S${pad(season)}E${pad(episode)}`,url,logo:$('srPoster').value.trim(),group:$('srGroup').value.trim()||'مسلسل'});
  $('srState').textContent='تمت إضافة الحلقة: '+j.added.name+' (ستظهر في التطبيق خلال دقيقتين)';
  $('srUrl').value='';$('srEpisode').value=String(episode+1);refresh();
 }catch(err){$('srState').textContent='خطأ: '+err.message;}
};
$('add').onclick=async()=>{
 const body={name:$('name').value.trim(),url:$('url').value.trim(),kind:$('kind').value,group:$('group').value.trim(),referer:$('referer').value.trim()};
 if(!body.url){setState('أدخل الرابط أولاً');return;}
 try{const j=await api('POST',body);setState('تمت الإضافة: '+j.added.name);$('url').value='';$('name').value='';refresh();}catch(err){setState('خطأ: '+err.message);}
};
if(token())refresh();
</script></body></html>"""


@app.get("/admin")
def admin():
    return Response(ADMIN_HTML, mimetype="text/html",
                    headers={"Cache-Control": "no-store"})


@app.route("/stream", methods=["OPTIONS"])
@app.route("/playlist", methods=["OPTIONS"])
@app.route("/app.m3u", methods=["OPTIONS"])
def options():
    return ("", 204)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "10000")), threaded=True)
