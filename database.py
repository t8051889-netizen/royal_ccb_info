"""Callback Hub — база данных (aiosqlite) с авто-миграцией старых схем."""
import datetime
import logging
import os

import aiosqlite

logger = logging.getLogger("CallbackHubDB")

DB_PATH = os.environ.get("DB_PATH", "callback_hub.db")

_conn = None

# Колонки, которые нужны новому коду в таблице servers
REQUIRED_SERVER_COLUMNS = {
    "owner_id": "INTEGER DEFAULT 0",
    "name": "TEXT DEFAULT ''",
    "group_name": "TEXT DEFAULT ''",
    "confirm_code": "TEXT DEFAULT ''",
    "secret_key": "TEXT DEFAULT ''",
    "community_token": "TEXT DEFAULT ''",
    "api_server_id": "INTEGER DEFAULT 0",
    "confirmed": "INTEGER DEFAULT 0",
    "notify_peer": "TEXT DEFAULT ''",
    "notify_likes": "INTEGER DEFAULT 1",
    "notify_comments": "INTEGER DEFAULT 1",
    "notify_messages": "INTEGER DEFAULT 1",
    "notify_members": "INTEGER DEFAULT 1",
    "notify_wall": "INTEGER DEFAULT 1",
}

REQUIRED_EVENT_COLUMNS = {
    "actor_id": "INTEGER DEFAULT 0",
    "text": "TEXT DEFAULT ''",
    "item_url": "TEXT DEFAULT ''",
    "created_at": "TEXT DEFAULT ''",
}


async def _columns(table: str) -> dict:
    """name колонки -> строка PRAGMA table_info (cid, name, type, notnull, dflt, pk)."""
    cur = await _conn.execute(f"PRAGMA table_info({table})")
    rows = await cur.fetchall()
    return {r[1]: r for r in rows}


async def init_db() -> None:
    global _conn
    _conn = await aiosqlite.connect(DB_PATH)
    _conn.row_factory = aiosqlite.Row

    await _conn.execute("""
        CREATE TABLE IF NOT EXISTS servers (
            group_id INTEGER PRIMARY KEY,
            owner_id INTEGER DEFAULT 0,
            name TEXT DEFAULT '',
            confirm_code TEXT DEFAULT '',
            secret_key TEXT DEFAULT '',
            community_token TEXT DEFAULT '',
            api_server_id INTEGER DEFAULT 0,
            confirmed INTEGER DEFAULT 0,
            notify_peer TEXT DEFAULT '',
            notify_likes INTEGER DEFAULT 1,
            notify_comments INTEGER DEFAULT 1,
            notify_messages INTEGER DEFAULT 1,
            notify_members INTEGER DEFAULT 1,
            notify_wall INTEGER DEFAULT 1
        )
    """)
    await _conn.execute("""
        CREATE TABLE IF NOT EXISTS events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            group_id INTEGER,
            type TEXT,
            actor_id INTEGER DEFAULT 0,
            text TEXT DEFAULT '',
            item_url TEXT DEFAULT '',
            created_at TEXT
        )
    """)

    for table, required in (("servers", REQUIRED_SERVER_COLUMNS),
                            ("events", REQUIRED_EVENT_COLUMNS)):
        cols = await _columns(table)
        for col, ddl in required.items():
            if col not in cols:
                await _conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} {ddl}")
                logger.info(f"БД: добавлена колонка {table}.{col}")

    await _conn.commit()
    logger.info(f"БД готова: {DB_PATH}")


async def get_server(gid: int):
    cur = await _conn.execute("SELECT * FROM servers WHERE group_id = ?", (gid,))
    row = await cur.fetchone()
    return dict(row) if row else None


async def get_servers_by_owner(uid: int):
    cur = await _conn.execute(
        "SELECT * FROM servers WHERE owner_id = ? ORDER BY group_id", (uid,))
    rows = await cur.fetchall()
    return [dict(r) for r in rows]


async def add_or_update_server(gid: int, owner_id: int, name: str,
                               confirm_code: str, secret_key: str,
                               community_token: str = None):
    """Записывает сервер, подстраиваясь под колонки старой базы.

    Пишет и в name, и в group_name (если она есть) — так старые схемы
    с NOT NULL group_name не падают.
    """
    cols = await _columns("servers")
    values = {"group_id": gid}
    if "name" in cols:
        values["name"] = name
    if "group_name" in cols:
        values["group_name"] = name
    if "owner_id" in cols:
        values["owner_id"] = owner_id
    if "confirm_code" in cols:
        values["confirm_code"] = confirm_code
    if "secret_key" in cols:
        values["secret_key"] = secret_key
    if community_token is not None and "community_token" in cols:
        values["community_token"] = community_token

    # Старые NOT NULL-колонки без дефолта, которых нет в values, заполняем нейтрально
    for cname, crow in cols.items():
        if cname in values:
            continue
        notnull = crow[3]
        dflt = crow[4]
        if notnull and dflt is None:
            ctype = (crow[2] or "").upper()
            values[cname] = 0 if "INT" in ctype else ""

    row = await get_server(gid)
    if row:
        sets = ", ".join(f"{k} = ?" for k in values)
        params = tuple(values.values()) + (gid,)
        await _conn.execute(f"UPDATE servers SET {sets} WHERE group_id = ?", params)
    else:
        fields = ", ".join(values)
        placeholders = ", ".join("?" for _ in values)
        await _conn.execute(
            f"INSERT INTO servers ({fields}) VALUES ({placeholders})",
            tuple(values.values()))
    await _conn.commit()
    return await get_server(gid)


async def set_server_api_id(gid: int, server_id) -> None:
    await _conn.execute("UPDATE servers SET api_server_id = ? WHERE group_id = ?",
                        (server_id, gid))
    await _conn.commit()


async def set_confirmed(gid: int, val: int) -> None:
    await _conn.execute("UPDATE servers SET confirmed = ? WHERE group_id = ?",
                        (val, gid))
    await _conn.commit()


async def set_notify_flag(gid: int, field: str, val: int) -> None:
    allowed = {"notify_likes", "notify_comments", "notify_messages",
               "notify_members", "notify_wall"}
    if field not in allowed:
        raise ValueError(f"Недопустимое поле: {field}")
    await _conn.execute(f"UPDATE servers SET {field} = ? WHERE group_id = ?",
                        (val, gid))
    await _conn.commit()


async def set_notify_peer_for_owner(uid: int, peer: int) -> None:
    await _conn.execute("UPDATE servers SET notify_peer = ? WHERE owner_id = ?",
                        (str(peer), uid))
    await _conn.commit()


async def delete_server(gid: int, uid: int, force: bool = False) -> None:
    if force:
        await _conn.execute("DELETE FROM servers WHERE group_id = ?", (gid,))
    else:
        await _conn.execute("DELETE FROM servers WHERE group_id = ? AND owner_id = ?",
                            (gid, uid))
    await _conn.execute("DELETE FROM events WHERE group_id = ?", (gid,))
    await _conn.commit()


async def add_event(gid: int, ev_type: str, actor_id: int, text: str, item_url: str) -> None:
    now = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    await _conn.execute(
        "INSERT INTO events (group_id, type, actor_id, text, item_url, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?)", (gid, ev_type, actor_id, text, item_url, now))
    await _conn.commit()


async def get_today_events(gid: int):
    cur = await _conn.execute(
        "SELECT * FROM events WHERE group_id = ? AND date(created_at) = date('now', 'localtime') "
        "ORDER BY id", (gid,))
    rows = await cur.fetchall()
    return [dict(r) for r in rows]


async def prune_events(days: int) -> None:
    await _conn.execute(
        "DELETE FROM events WHERE created_at < date('now', ?)",
        (f'-{int(days)} days',))
    await _conn.commit()
