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
    """CREATE TABLE IF NOT EXISTS sites (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        url TEXT NOT NULL DEFAULT '',
        kind TEXT NOT NULL DEFAULT 'licensed',
        notes TEXT NOT NULL DEFAULT '',
        enabled INTEGER NOT NULL DEFAULT 1,
        last_sync DOUBLE PRECISION NOT NULL DEFAULT 0,
        created_at DOUBLE PRECISION NOT NULL DEFAULT 0
    )""",
]

EXTRA_COLUMNS = (
    ("title_en", "TEXT NOT NULL DEFAULT ''"),
    ("title_ar", "TEXT NOT NULL DEFAULT ''"),
    ("year", "INTEGER NOT NULL DEFAULT 0"),
    ("rating", "REAL NOT NULL DEFAULT 0"),
    ("plot_ar", "TEXT NOT NULL DEFAULT ''"),
    ("plot_en", "TEXT NOT NULL DEFAULT ''"),
    ("site", "TEXT NOT NULL DEFAULT ''"),
)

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
        "title_en": _col(row, "title_en"),
        "title_ar": _col(row, "title_ar"),
        "year": int(_col(row, "year") or 0),
        "rating": float(_col(row, "rating") or 0),
        "plot_ar": _col(row, "plot_ar"),
        "plot_en": _col(row, "plot_en"),
        "site": _col(row, "site"),
    }


def _col(row, name):
    try:
        value = row[name]
    except (KeyError, IndexError):
        return ""
    return "" if value is None else value


def _ensure_columns(conn):
    cur = conn.cursor()
    if ENGINE == "sqlite":
        cur.execute("PRAGMA table_info(sources)")
        existing = {r[1] for r in cur.fetchall()}
    else:
        cur.execute("SELECT column_name FROM information_schema.columns WHERE table_name = 'sources'")
        existing = {r[0] for r in cur.fetchall()}
    for name, ddl in EXTRA_COLUMNS:
        if name not in existing:
            cur.execute("ALTER TABLE sources ADD COLUMN " + name + " " + ddl)


def init_db():
    with _lock:
        conn = _connect()
        try:
            cur = conn.cursor()
            for stmt in SCHEMA:
                cur.execute(_ph(stmt))
            _ensure_columns(conn)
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


ALL_COLUMNS = COLUMNS + tuple(name for name, _ in EXTRA_COLUMNS)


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
        "title_en": item.get("title_en") or "",
        "title_ar": item.get("title_ar") or "",
        "year": int(item.get("year") or 0),
        "rating": float(item.get("rating") or 0),
        "plot_ar": item.get("plot_ar") or "",
        "plot_en": item.get("plot_en") or "",
        "site": item.get("site") or "",
    }
    with _lock:
        conn = _connect()
        try:
            cur = conn.cursor()
            cur.execute(
                _ph("INSERT INTO sources (" + ", ".join(ALL_COLUMNS) + ") VALUES (" + ", ".join(["%s"] * len(ALL_COLUMNS)) + ")"),
                tuple(record[c] for c in ALL_COLUMNS),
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
            cols = [c[0] for c in cur.description]
            existing = dict(zip(cols, existing)) if not isinstance(existing, dict) else existing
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
                "title_en": item.get("title_en") or _col(existing, "title_en"),
                "title_ar": item.get("title_ar") or _col(existing, "title_ar"),
                "year": int(item.get("year") or _col(existing, "year") or 0),
                "rating": float(item.get("rating") or _col(existing, "rating") or 0),
                "plot_ar": item.get("plot_ar") or _col(existing, "plot_ar"),
                "plot_en": item.get("plot_en") or _col(existing, "plot_en"),
                "site": item.get("site") or _col(existing, "site"),
            }
            cur.execute(
                _ph("UPDATE sources SET name=%s, url=%s, kind=%s, type=%s, show=%s, season=%s, episode=%s, grp=%s, logo=%s, referer=%s, user_agent=%s, title_en=%s, title_ar=%s, year=%s, rating=%s, plot_ar=%s, plot_en=%s, site=%s, updated_at=%s WHERE id=%s"),
                (record["name"], record["url"], record["kind"], record["type"], record["show"], record["season"], record["episode"],
                 record["grp"], record["logo"], record["referer"], record["user_agent"], record["title_en"], record["title_ar"],
                 record["year"], record["rating"], record["plot_ar"], record["plot_en"], record["site"], record["updated_at"], source_id),
            )
            _bump(conn)
            conn.commit()
            record["id"] = source_id
            return _row_dict(record)
        finally:
            conn.close()


def update_source_meta(source_id, fields):
    """Fill metadata columns only (no revision bump, returns True when changed)."""
    allowed = ("title_en", "title_ar", "year", "rating", "plot_ar", "plot_en", "site", "logo", "grp")
    with _lock:
        conn = _connect()
        try:
            cur = conn.cursor()
            cur.execute(_ph("SELECT * FROM sources WHERE id = %s"), (source_id,))
            row = cur.fetchone()
            if not row:
                return False
            cols = [c[0] for c in cur.description]
            existing = dict(zip(cols, row))
            updates = {}
            for key in allowed:
                if key not in fields or not fields.get(key):
                    continue
                current = existing.get(key)
                if key == "grp":
                    if current in (None, "", "أفلام", "مسلسلات", "مصدر"):
                        updates[key] = fields[key]
                elif not current:
                    updates[key] = fields[key]
            if not updates:
                return False
            sets = ", ".join(k + "=%s" for k in updates)
            cur.execute(_ph("UPDATE sources SET " + sets + " WHERE id=%s"), tuple(updates.values()) + (source_id,))
            conn.commit()
            return True
        finally:
            conn.close()


def set_meta(key, value):
    with _lock:
        conn = _connect()
        try:
            cur = conn.cursor()
            cur.execute(_ph("INSERT INTO meta(k, v) VALUES(%s, %s) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v"), (key, str(value)))
            conn.commit()
        finally:
            conn.close()


def get_meta(key, default=""):
    with _lock:
        conn = _connect()
        try:
            cur = conn.cursor()
            cur.execute(_ph("SELECT v FROM meta WHERE k = %s"), (key,))
            row = cur.fetchone()
            return row[0] if row else default
        finally:
            conn.close()


def list_sites():
    with _lock:
        conn = _connect()
        try:
            cur = conn.cursor()
            cur.execute("SELECT * FROM sites ORDER BY created_at, id")
            rows = _rows(cur)
            for r in rows:
                r["enabled"] = bool(r.get("enabled"))
            return rows
        finally:
            conn.close()


def add_site(item):
    record = {
        "id": uuid.uuid4().hex,
        "name": str(item.get("name") or "موقع")[:120],
        "url": str(item.get("url") or "").strip()[:2000],
        "kind": str(item.get("kind") or "licensed")[:40],
        "notes": str(item.get("notes") or "")[:500],
        "enabled": 1 if item.get("enabled", True) else 0,
        "last_sync": 0,
        "created_at": time.time(),
    }
    with _lock:
        conn = _connect()
        try:
            cur = conn.cursor()
            cols = tuple(record.keys())
            cur.execute(_ph("INSERT INTO sites (" + ", ".join(cols) + ") VALUES (" + ", ".join(["%s"] * len(cols)) + ")"), tuple(record[c] for c in cols))
            _bump(conn)
            conn.commit()
        finally:
            conn.close()
    record["enabled"] = bool(record["enabled"])
    return record


def update_site(site_id, item):
    with _lock:
        conn = _connect()
        try:
            cur = conn.cursor()
            cur.execute(_ph("SELECT * FROM sites WHERE id = %s"), (site_id,))
            row = cur.fetchone()
            if not row:
                return None
            cols = [c[0] for c in cur.description]
            existing = dict(zip(cols, row))
            cur.execute(
                _ph("UPDATE sites SET name=%s, url=%s, kind=%s, notes=%s, enabled=%s, last_sync=%s WHERE id=%s"),
                (str(item.get("name") or existing["name"])[:120], str(item.get("url") or "")[:2000],
                 str(item.get("kind") or existing["kind"])[:40], str(item.get("notes") or "")[:500],
                 1 if item.get("enabled", existing["enabled"]) else 0,
                 float(item.get("last_sync") if item.get("last_sync") is not None else existing["last_sync"]), site_id),
            )
            _bump(conn)
            conn.commit()
            updated = dict(existing)
            updated.update({"id": site_id, "name": str(item.get("name") or existing["name"]), "url": str(item.get("url") or ""),
                            "kind": str(item.get("kind") or existing["kind"]), "notes": str(item.get("notes") or ""),
                            "enabled": bool(item.get("enabled", existing["enabled"]))})
            return updated
        finally:
            conn.close()


def delete_site(site_id):
    with _lock:
        conn = _connect()
        try:
            cur = conn.cursor()
            cur.execute(_ph("DELETE FROM sites WHERE id = %s"), (site_id,))
            deleted = cur.rowcount > 0
            if deleted:
                _bump(conn)
            conn.commit()
            return deleted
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
