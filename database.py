import logging
import os
import sqlite3
import time
from datetime import datetime, timedelta
from pathlib import Path

import aiosqlite
import pytz

logger = logging.getLogger("CallbackHubDB")

TIMEZONE = pytz.timezone("Europe/Moscow")
DB_FILENAME = "callback_hub.db"


def _resolve_data_dir() -> Path:
    """Выбирает постоянное хранилище: DATA_DIR -> /app/data (Bothost) -> /data -> корень."""
    candidates: list[Path] = []
    env_dir = os.getenv("DATA_DIR")
    if env_dir:
        candidates.append(Path(env_dir))
    candidates += [Path("/app/data"), Path("/data")]

    for cand in candidates:
        try:
            cand.mkdir(parents=True, exist_ok=True)
            probe = cand / ".write_test"
            probe.write_text("ok")
            probe.unlink()
            return cand
        except (OSError, PermissionError):
            continue

    logger.warning(
        "Постоянное хранилище недоступно (ни DATA_DIR, ни /app/data, ни /data) — "
        "база лежит в корне контейнера и будет ПОТЕРЯНА при пересборке!"
    )
    return Path(".")


DATA_DIR = _resolve_data_dir()
DB_PATH = DATA_DIR / DB_FILENAME

_conn: aiosqlite.Connection | None = None


async def init_db() -> None:
    """Открывает единственное соединение, создаёт таблицы и накатывает миграции."""
    global _conn
    logger.info(f"База данных: {DB_PATH}")

    _conn = await aiosqlite.connect(str(DB_PATH))
    _conn.row_factory = sqlite3.Row
    await _conn.execute("PRAGMA journal_mode=WAL")

    await _conn.execute(
        """
        CREATE TABLE IF NOT EXISTS servers (
            group_id INTEGER PRIMARY KEY,
            group_name TEXT NOT NULL,
            owner_id INTEGER NOT NULL,
            confirm_code TEXT NOT NULL,
            secret_key TEXT NOT NULL DEFAULT '',
            confirmed INTEGER NOT NULL DEFAULT 0,
            notify_likes INTEGER NOT NULL DEFAULT 1,
            notify_comments INTEGER NOT NULL DEFAULT 1,
            notify_messages INTEGER NOT NULL DEFAULT 1,
            notify_members INTEGER NOT NULL DEFAULT 1,
            notify_wall INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL
        )
        """
    )

    # Миграция для баз, созданных до появления колонки confirmed
    cursor = await _conn.execute("PRAGMA table_info(servers)")
    columns = {row[1] for row in await cursor.fetchall()}
    if "confirmed" not in columns:
        await _conn.execute("ALTER TABLE servers ADD COLUMN confirmed INTEGER NOT NULL DEFAULT 0")
        logger.info("Добавлена колонка servers.confirmed")

    await _conn.execute(
        """
        CREATE TABLE IF NOT EXISTS recipients (
            group_id INTEGER NOT NULL,
            peer_id INTEGER NOT NULL,
            PRIMARY KEY (group_id, peer_id)
        )
        """
    )
    await _conn.execute(
        """
        CREATE TABLE IF NOT EXISTS event_log (
            group_id INTEGER NOT NULL,
            actor_id INTEGER NOT NULL,
            category TEXT NOT NULL,
            day TEXT NOT NULL,
            count INTEGER NOT NULL DEFAULT 1,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (group_id, actor_id, category, day)
        )
        """
    )
    await _conn.execute("CREATE INDEX IF NOT EXISTS idx_event_log_day ON event_log (day)")
    await _conn.commit()


async def close_db() -> None:
    global _conn
    if _conn:
        await _conn.close()
        _conn = None


def _row_to_server(row) -> dict:
    return {
        "group_id": row["group_id"],
        "group_name": row["group_name"],
        "owner_id": row["owner_id"],
        "confirm_code": row["confirm_code"],
        "secret_key": row["secret_key"],
        "confirmed": bool(row["confirmed"]),
        "notify_likes": bool(row["notify_likes"]),
        "notify_comments": bool(row["notify_comments"]),
        "notify_messages": bool(row["notify_messages"]),
        "notify_members": bool(row["notify_members"]),
        "notify_wall": bool(row["notify_wall"]),
    }


async def get_server(group_id: int) -> dict | None:
    cursor = await _conn.execute("SELECT * FROM servers WHERE group_id = ?", (group_id,))
    row = await cursor.fetchone()
    return _row_to_server(row) if row else None


async def add_or_update_server(group_id: int, owner_id: int, group_name: str,
                               confirm_code: str, secret_key: str = "") -> None:
    now = datetime.now(TIMEZONE).isoformat(timespec="seconds")
    await _conn.execute(
        """
        INSERT INTO servers (group_id, group_name, owner_id, confirm_code, secret_key, created_at)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(group_id) DO UPDATE SET
            group_name = excluded.group_name,
            owner_id = excluded.owner_id,
            confirm_code = excluded.confirm_code,
            secret_key = excluded.secret_key,
            confirmed = 0
        """,
        (group_id, group_name, owner_id, confirm_code, secret_key, now),
    )
    await _conn.commit()


async def mark_server_confirmed(group_id: int) -> None:
    await _conn.execute("UPDATE servers SET confirmed = 1 WHERE group_id = ?", (group_id,))
    await _conn.commit()


async def toggle_server_filter(group_id: int, field: str) -> None:
    if field not in {"notify_likes", "notify_comments", "notify_messages", "notify_members", "notify_wall"}:
        raise ValueError(f"Недопустимое поле фильтра: {field}")
    await _conn.execute(
        f"UPDATE servers SET {field} = CASE WHEN {field} = 1 THEN 0 ELSE 1 END WHERE group_id = ?",
        (group_id,),
    )
    await _conn.commit()


async def delete_server(group_id: int, user_id: int, force: bool = False) -> bool:
    cursor = await _conn.execute("SELECT owner_id FROM servers WHERE group_id = ?", (group_id,))
    row = await cursor.fetchone()
    if not row:
        return False
    if not force and row["owner_id"] != user_id:
        return False
    await _conn.execute("DELETE FROM servers WHERE group_id = ?", (group_id,))
    await _conn.execute("DELETE FROM recipients WHERE group_id = ?", (group_id,))
    await _conn.commit()
    return True


async def get_user_servers(owner_id: int) -> list[dict]:
    cursor = await _conn.execute(
        "SELECT * FROM servers WHERE owner_id = ? ORDER BY created_at", (owner_id,)
    )
    rows = await cursor.fetchall()
    return [_row_to_server(row) for row in rows]


async def add_recipient(group_id: int, peer_id: int) -> None:
    await _conn.execute(
        "INSERT OR IGNORE INTO recipients (group_id, peer_id) VALUES (?, ?)",
        (group_id, peer_id),
    )
    await _conn.commit()


async def get_recipients(group_id: int) -> list[int]:
    cursor = await _conn.execute(
        "SELECT peer_id FROM recipients WHERE group_id = ?", (group_id,)
    )
    return [row["peer_id"] for row in await cursor.fetchall()]


def _today_key() -> str:
    return datetime.now(TIMEZONE).strftime("%Y-%m-%d")


async def record_daily_event(group_id: int, actor_id: int, category: str) -> None:
    now = datetime.now(TIMEZONE)
    await _conn.execute(
        """
        INSERT INTO event_log (group_id, actor_id, category, day, count, updated_at)
        VALUES (?, ?, ?, ?, 1, ?)
        ON CONFLICT(group_id, actor_id, category, day) DO UPDATE SET
            count = count + 1,
            updated_at = excluded.updated_at
        """,
        (group_id, actor_id, category, _today_key(), now.isoformat(timespec="seconds")),
    )
    await _conn.commit()


async def get_daily_stats(group_id: int) -> dict:
    day = _today_key()
    cursor = await _conn.execute(
        "SELECT SUM(count) AS total FROM event_log WHERE group_id = ? AND day = ?",
        (group_id, day),
    )
    row = await cursor.fetchone()
    total = int(row["total"] or 0)

    cursor = await _conn.execute(
        "SELECT MAX(updated_at) AS last FROM event_log WHERE group_id = ? AND day = ?",
        (group_id, day),
    )
    row = await cursor.fetchone()
    last_raw = row["last"] if row else None
    if last_raw:
        try:
            last_time = datetime.fromisoformat(last_raw).strftime("%H:%M:%S")
        except ValueError:
            last_time = "—"
    else:
        last_time = "—"

    top: dict[str, list[tuple[int, int]]] = {}
    for category in ("comment", "like", "message"):
        cursor = await _conn.execute(
            """
            SELECT actor_id, SUM(count) AS cnt FROM event_log
            WHERE group_id = ? AND day = ? AND category = ?
            GROUP BY actor_id ORDER BY cnt DESC LIMIT 5
            """,
            (group_id, day, category),
        )
        top[category] = [(int(r["actor_id"]), int(r["cnt"])) for r in await cursor.fetchall()]

    return {"date": day, "total": total, "last_time": last_time, "top": top}


async def cleanup_old_events(keep_days: int = 3) -> None:
    cutoff = (datetime.now(TIMEZONE) - timedelta(days=keep_days)).strftime("%Y-%m-%d")
    cursor = await _conn.execute("DELETE FROM event_log WHERE day < ?", (cutoff,))
    await _conn.commit()
    if cursor.rowcount:
        logger.info(f"Чистка журнала: удалено записей старше {keep_days} дней: {cursor.rowcount}")
