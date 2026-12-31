"""Хранилище Callback Hub: подключённые сообщества, события, настройки."""
import os
import sqlite3
import logging
import datetime
from typing import Optional

import aiosqlite

logger = logging.getLogger("CallbackHubDB")


def _resolve_data_dir() -> str:
    """Постоянное хранилище: переменная DATA_DIR -> /app/data (Bothost) -> /data -> корень."""
    custom = os.environ.get("DATA_DIR")
    if custom and os.path.isdir(custom):
        return custom
    if os.path.isdir("/app/data"):
        return "/app/data"
    if os.path.isdir("/data"):
        return "/data"
    logger.warning(
        "Том данных не найден - база лежит внутри контейнера и будет ПОТЕРЯНА при пересборке! "
        "На Bothost постоянная папка монтируется в /app/data."
    )
    return "."


DATA_DIR = _resolve_data_dir()
DB_PATH = os.path.join(DATA_DIR, "callback_hub.db")

_conn: Optional[aiosqlite.Connection] = None

_SCHEMA = """
CREATE TABLE IF NOT EXISTS servers (
    group_id        INTEGER PRIMARY KEY,
    owner_id        INTEGER NOT NULL,
    name            TEXT,
    confirm_code    TEXT,
    secret_key      TEXT,
    notify_likes    INTEGER DEFAULT 1,
    notify_comments INTEGER DEFAULT 1,
    notify_messages INTEGER DEFAULT 1,
    notify_members  INTEGER DEFAULT 1,
    notify_wall     INTEGER DEFAULT 0,
    confirmed       INTEGER DEFAULT 0,
    community_token TEXT,
    api_server_id   TEXT,
    notify_peer     INTEGER,
    created_at      TEXT
);
CREATE TABLE IF NOT EXISTS events (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    group_id  INTEGER,
    type      TEXT,
    actor_id  INTEGER,
    text      TEXT,
    item_url  TEXT,
    ts        TEXT
);
CREATE INDEX IF NOT EXISTS idx_events_group_ts ON events (group_id, ts);
"""


async def init_db() -> None:
    global _conn
    logger.info(f"База данных: {DB_PATH}")
    _conn = await aiosqlite.connect(DB_PATH)
    _conn.row_factory = aiosqlite.Row
    await _conn.execute("PRAGMA journal_mode=WAL")
    await _conn.executescript(_SCHEMA)
    # Миграции для баз, созданных старыми версиями
    cur = await _conn.execute("PRAGMA table_info(servers)")
    cols = {row["name"] for row in await cur.fetchall()}
    for col, ddl in (
        ("confirmed", "ALTER TABLE servers ADD COLUMN confirmed INTEGER DEFAULT 0"),
        ("community_token", "ALTER TABLE servers ADD COLUMN community_token TEXT"),
        ("api_server_id", "ALTER TABLE servers ADD COLUMN api_server_id TEXT"),
        ("notify_peer", "ALTER TABLE servers ADD COLUMN notify_peer INTEGER"),
    ):
        if col not in cols:
            await _conn.execute(ddl)
            logger.info(f"Добавлена колонка servers.{col}")
    await _conn.commit()


async def close_db() -> None:
    global _conn
    if _conn:
        await _conn.close()
        _conn = None


def _row_to_dict(row) -> dict:
    return dict(row) if row is not None else {}


async def add_or_update_server(
    group_id: int,
    owner_id: int,
    name: str,
    confirm_code: str,
    secret_key: str,
    community_token: Optional[str] = None,
    notify_peer: Optional[int] = None,
) -> None:
    await _conn.execute(
        """INSERT INTO servers
               (group_id, owner_id, name, confirm_code, secret_key,
                community_token, notify_peer, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT(group_id) DO UPDATE SET
               owner_id = excluded.owner_id,
               name = excluded.name,
               confirm_code = excluded.confirm_code,
               secret_key = excluded.secret_key,
               community_token = COALESCE(excluded.community_token, servers.community_token),
               notify_peer = COALESCE(excluded.notify_peer, servers.notify_peer)""",
        (group_id, owner_id, name, confirm_code, secret_key,
         community_token, notify_peer,
         datetime.datetime.now().isoformat(timespec="seconds")),
    )
    await _conn.commit()


async def get_server(group_id: int) -> dict:
    cur = await _conn.execute("SELECT * FROM servers WHERE group_id = ?", (group_id,))
    return _row_to_dict(await cur.fetchone())


async def get_servers_by_owner(owner_id: int) -> list:
    cur = await _conn.execute("SELECT * FROM servers WHERE owner_id = ? ORDER BY group_id", (owner_id,))
    return [dict(r) for r in await cur.fetchall()]


async def get_all_servers() -> list:
    cur = await _conn.execute("SELECT * FROM servers")
    return [dict(r) for r in await cur.fetchall()]


async def delete_server(group_id: int, user_id: int, force: bool = False) -> bool:
    srv = await get_server(group_id)
    if not srv:
        return False
    if not force and srv["owner_id"] != user_id:
        return False
    await _conn.execute("DELETE FROM servers WHERE group_id = ?", (group_id,))
    await _conn.commit()
    return True


async def set_confirmed(group_id: int, value: int = 1) -> None:
    await _conn.execute("UPDATE servers SET confirmed = ? WHERE group_id = ?", (value, group_id))
    await _conn.commit()


async def set_notify_flag(group_id: int, field: str, value: int) -> None:
    allowed = {"notify_likes", "notify_comments", "notify_messages", "notify_members", "notify_wall"}
    if field not in allowed:
        raise ValueError(field)
    await _conn.execute(f"UPDATE servers SET {field} = ? WHERE group_id = ?", (value, group_id))
    await _conn.commit()


async def set_notify_peer_for_owner(owner_id: int, peer_id: int) -> None:
    await _conn.execute("UPDATE servers SET notify_peer = ? WHERE owner_id = ?", (peer_id, owner_id))
    await _conn.commit()


async def set_server_api_id(group_id: int, server_id) -> None:
    await _conn.execute("UPDATE servers SET api_server_id = ? WHERE group_id = ?",
                        (str(server_id), group_id))
    await _conn.commit()


async def add_event(group_id: int, ev_type: str, actor_id: int,
                    text: str = "", item_url: str = "") -> None:
    await _conn.execute(
        "INSERT INTO events (group_id, type, actor_id, text, item_url, ts) VALUES (?, ?, ?, ?, ?, ?)",
        (group_id, ev_type, actor_id, (text or "")[:300], item_url or "",
         datetime.datetime.now().isoformat(timespec="seconds")),
    )
    await _conn.commit()


async def get_today_events(group_id: int) -> list:
    today = datetime.date.today().isoformat()
    cur = await _conn.execute(
        "SELECT * FROM events WHERE group_id = ? AND substr(ts, 1, 10) = ? ORDER BY id",
        (group_id, today),
    )
    return [dict(r) for r in await cur.fetchall()]


async def prune_events(days: int = 7) -> None:
    cutoff = (datetime.datetime.now() - datetime.timedelta(days=days)).isoformat(timespec="seconds")
    cur = await _conn.execute("DELETE FROM events WHERE ts < ?", (cutoff,))
    await _conn.commit()
    if cur.rowcount:
        logger.info(f"Чистка журнала: удалено {cur.rowcount} записей старше {days} дней")
