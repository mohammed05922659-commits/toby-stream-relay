"""Storage layer for TOBY TV content.

Uses a cloud Postgres database when DATABASE_URL is set (Neon, Supabase, Render
Postgres, ...). Falls back to a local SQLite file otherwise, so the server also
runs on a PC without any cloud account.
"""
import json
import os
import sqlite3
import threading
import time
import uuid

DB_URL = (os.environ.get("DATABASE_URL") or "").strip()
if DB_URL.startswith("postgres://"):
    DB_URL = "postgresql://" + DB_URL[len("postgres://"):]
DB_FILE = os.environ.get(
    "RELAY_DB_FILE",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "toby.db"),
)
ENGINE = "postgres" if DB_URL.startswith("postgres") else "sqlite"
_lock = threading.RLock()

SCHEMA = [
    """CREATE TABLE IF NOT EXISTS sources (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        url TEXT NOT NULL,
        kind TEXT NOT NULL DEFAULT 'live',
        type TEXT NOT NULL DEFAULT '',
        show TEXT NOT NULL DEFAULT '',
        season INTEGER NOT NULL DEFAULT 0,
        episode INTEGER NOT NULL DEFAULT 0,
        grp TEXT NOT NULL DEFAULT '',
        logo TEXT NOT NULL DEFAULT '',
        referer TEXT NOT NULL DEFAULT '',
        user_agent TEXT NOT NULL DEFAULT '',
        created_at DOUBLE PRECISION NOT NULL DEFAULT 0,
        updated_at DOUBLE PRECISION NOT NULL DEFAULT 0
    )""",
    "CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)",
]

COLUMNS = ("id", "name", "url", "kind", "type", "show", "season", "episode",
           "grp", "logo", "referer", "user_agent", "created_at", "updated_at")


def _ph(sql):
    return sql.replace("%s", "?") if ENGINE == "sqlite" else sql


def _connect():
    if ENGINE == "postgres":
        import psycopg
        return psycopg.connect(DB_URL)
    conn = sqlite3.connect(DB_FILE, timeout=20)
    conn.row_factory = sqlite3.Row
    return conn


def _rows(cur):
    names = [c[0] for c in cur.description]
    return [dict(zip(names, row)) for row in cur.fetchall()]


def _row_dict(row):
    return {
        "id": row["id"],
        "name": row["name"],
        "url": row["url"],
        "kind": row["kind"],
        "type": row["type"],
        "show": row["show"],
        "season": int(row["season"] or 0),
        "episode": int(row["episode"] or 0),
        "group": row["grp"],
        "logo": row["logo"],
        "referer": row["referer"],
        "user_agent": row["user_agent"],
    }


def init_db():
    with _lock:
        conn = _connect()
        try:
            cur = conn.cursor()
            for stmt in SCHEMA:
                cur.execute(_ph(stmt))
            cur.execute(_ph("INSERT INTO meta(k, v) VALUES(%s, %s) ON CONFLICT (k) DO NOTHING"), ("rev", "1"))
            conn.commit()
        finally:
            conn.close()


def _bump(conn):
    cur = conn.cursor()
    cur.execute(_ph("UPDATE meta SET v = CAST(v AS INTEGER) + 1 WHERE k = %s"), ("rev",))


def revision():
    with _lock:
        conn = _connect()
        try:
            cur = conn.cursor()
            cur.execute(_ph("SELECT v FROM meta WHERE k = %s"), ("rev",))
            row = cur.fetchone()
            try:
                return int(row[0])
            except (TypeError, ValueError):
                return 1
        finally:
            conn.close()


def list_sources():
    with _lock:
        conn = _connect()
        try:
            cur = conn.cursor()
            cur.execute("SELECT * FROM sources ORDER BY created_at, id")
            return [_row_dict(r) for r in _rows(cur)]
        finally:
            conn.close()


def add_source(item):
    record = {
        "id": uuid.uuid4().hex,
        "name": item.get("name") or "مصدر",
        "url": item["url"],
        "kind": item.get("kind") or "live",
        "type": item.get("type") or "",
        "show": item.get("show") or "",
        "season": int(item.get("season") or 0),
        "episode": int(item.get("episode") or 0),
        "grp": item.get("group") or "",
        "logo": item.get("logo") or "",
        "referer": item.get("referer") or "",
        "user_agent": item.get("user_agent") or "",
        "created_at": time.time(),
        "updated_at": time.time(),
    }
    with _lock:
        conn = _connect()
        try:
            cur = conn.cursor()
            cur.execute(
                _ph("INSERT INTO sources (id, name, url, kind, type, show, season, episode, grp, logo, referer, user_agent, created_at, updated_at) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"),
                tuple(record[c] for c in COLUMNS),
            )
            _bump(conn)
            conn.commit()
        finally:
            conn.close()
    return _row_dict(record)


def update_source(source_id, item):
    with _lock:
        conn = _connect()
        try:
            cur = conn.cursor()
            cur.execute(_ph("SELECT * FROM sources WHERE id = %s"), (source_id,))
            existing = cur.fetchone()
            if not existing:
                return None
            existing = dict(zip(COLUMNS, existing)) if not isinstance(existing, dict) else existing
            record = {
                "name": item.get("name") or existing["name"],
                "url": item["url"],
                "kind": item.get("kind") or existing["kind"],
                "type": item.get("type") or "",
                "show": item.get("show") or "",
                "season": int(item.get("season") or 0),
                "episode": int(item.get("episode") or 0),
                "grp": item.get("group") or "",
                "logo": item.get("logo") or "",
                "referer": item.get("referer") or "",
                "user_agent": item.get("user_agent") or "",
                "updated_at": time.time(),
            }
            cur.execute(
                _ph("UPDATE sources SET name=%s, url=%s, kind=%s, type=%s, show=%s, season=%s, episode=%s, grp=%s, logo=%s, referer=%s, user_agent=%s, updated_at=%s WHERE id=%s"),
                (record["name"], record["url"], record["kind"], record["type"], record["show"], record["season"], record["episode"],
                 record["grp"], record["logo"], record["referer"], record["user_agent"], record["updated_at"], source_id),
            )
            _bump(conn)
            conn.commit()
            record["id"] = source_id
            return _row_dict(record)
        finally:
            conn.close()


def delete_source(source_id):
    with _lock:
        conn = _connect()
        try:
            cur = conn.cursor()
            cur.execute(_ph("DELETE FROM sources WHERE id = %s"), (source_id,))
            deleted = cur.rowcount > 0
            if deleted:
                _bump(conn)
            conn.commit()
            return deleted
        finally:
            conn.close()


def import_legacy_json(path):
    """Copy old sources.json entries into an empty database once."""
    try:
        if not os.path.exists(path):
            return 0
        with open(path, "r", encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, ValueError):
        return 0
    if not isinstance(data, list) or not data:
        return 0
    with _lock:
        conn = _connect()
        try:
            cur = conn.cursor()
            cur.execute("SELECT COUNT(*) FROM sources")
            count = cur.fetchone()[0]
        finally:
            conn.close()
    if count:
        return 0
    imported = 0
    for raw in data:
        if not isinstance(raw, dict) or not raw.get("url"):
            continue
        try:
            add_source({
                "name": str(raw.get("name") or "")[:120] or "مصدر",
                "url": str(raw["url"]).strip(),
                "kind": "movies" if str(raw.get("kind") or "").lower() in ("movies", "movie", "film", "series", "vod") else "live",
                "type": str(raw.get("type") or ""),
                "show": str(raw.get("show") or ""),
                "season": raw.get("season") or 0,
                "episode": raw.get("episode") or 0,
                "group": str(raw.get("group") or ""),
                "logo": str(raw.get("logo") or ""),
                "referer": str(raw.get("referer") or ""),
                "user_agent": str(raw.get("user_agent") or ""),
            })
            imported += 1
        except Exception:
            continue
    return imported
