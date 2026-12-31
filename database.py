import os
import datetime
import logging
from typing import Optional, List, Dict, Any

import aiosqlite
import pytz

logger = logging.getLogger("CallbackHubDB")

DATA_DIR = "/data" if os.path.isdir("/data") and os.access("/data", os.W_OK) else "."
DB_PATH = os.path.join(DATA_DIR, "callback_hub.db")
TIMEZONE = pytz.timezone("Europe/Moscow")

# Сколько дней хранить журнал событий (статистика нужна только за сегодня)
EVENTS_KEEP_DAYS = 3

_conn: Optional[aiosqlite.Connection] = None


async def init_db() -> None:
    global _conn
    _conn = await aiosqlite.connect(DB_PATH)
    _conn.row_factory = aiosqlite.Row

    await _conn.execute("PRAGMA journal_mode=WAL;")
    await _conn.execute("PRAGMA synchronous=NORMAL;")

    logger.info(f"База данных: {DB_PATH}")
    if DATA_DIR == ".":
        logger.warning(
            "Том /data не смонтирован — база лежит внутри контейнера и будет ПОТЕРЯНА при пересборке! "
            "Смонтируйте постоянное хранилище на /data в настройках контейнера."
        )

    # Подключённые сообщества участников
    await _conn.execute("""
        CREATE TABLE IF NOT EXISTS servers (
            group_id INTEGER PRIMARY KEY,
            owner_id INTEGER NOT NULL,
            group_name TEXT NOT NULL,
            confirm_code TEXT NOT NULL,
            secret_key TEXT DEFAULT '',
            notify_likes INTEGER DEFAULT 1,
            notify_comments INTEGER DEFAULT 1,
            notify_messages INTEGER DEFAULT 1,
            notify_members INTEGER DEFAULT 1,
            notify_wall INTEGER DEFAULT 1,
            confirmed INTEGER DEFAULT 0,
            created_at TEXT NOT NULL
        )
    """)

    # Дополнительные получатели уведомлений (другие админы или беседы)
    await _conn.execute("""
        CREATE TABLE IF NOT EXISTS recipients (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            group_id INTEGER NOT NULL,
            peer_id INTEGER NOT NULL,
            UNIQUE(group_id, peer_id)
        )
    """)

    # Журнал событий за день (для статистики активности)
    await _conn.execute("""
        CREATE TABLE IF NOT EXISTS daily_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            group_id INTEGER NOT NULL,
            actor_id INTEGER NOT NULL,
            category TEXT NOT NULL,
            date_msk TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
    """)

    # Миграция для баз, созданных до появления confirmed
    try:
        await _conn.execute("ALTER TABLE servers ADD COLUMN confirmed INTEGER DEFAULT 0")
        logger.info("Добавлена колонка servers.confirmed")
    except aiosqlite.OperationalError:
        pass  # колонка уже есть

    # Индексы под горячие запросы
    await _conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_events_lookup ON daily_events (group_id, date_msk, category)"
    )
    await _conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_events_cleanup ON daily_events (date_msk)"
    )
    await _conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_recipients_group ON recipients (group_id)"
    )
    await _conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_servers_owner ON servers (owner_id)"
    )
    await _conn.commit()


async def close_db() -> None:
    global _conn
    if _conn is not None:
        await _conn.close()
        _conn = None


async def add_or_update_server(
    group_id: int,
    owner_id: int,
    group_name: str,
    confirm_code: str,
    secret_key: str = ""
) -> None:
    now_str = datetime.datetime.now(TIMEZONE).strftime("%Y-%m-%d %H:%M:%S")
    await _conn.execute("""
        INSERT INTO servers (group_id, owner_id, group_name, confirm_code, secret_key, confirmed, created_at)
        VALUES (?, ?, ?, ?, ?, 0, ?)
        ON CONFLICT(group_id) DO UPDATE SET
            owner_id = excluded.owner_id,
            group_name = excluded.group_name,
            confirm_code = excluded.confirm_code,
            secret_key = excluded.secret_key,
            confirmed = 0
    """, (group_id, owner_id, group_name, confirm_code, secret_key, now_str))

    await _conn.execute(
        "INSERT OR IGNORE INTO recipients (group_id, peer_id) VALUES (?, ?)",
        (group_id, owner_id)
    )
    await _conn.commit()


async def mark_server_confirmed(group_id: int) -> None:
    """Вызывается из вебхука, когда VK успешно подтвердил сервер."""
    await _conn.execute(
        "UPDATE servers SET confirmed = 1 WHERE group_id = ?",
        (group_id,)
    )
    await _conn.commit()


async def get_server(group_id: int) -> Optional[Dict[str, Any]]:
    cur = await _conn.execute("SELECT * FROM servers WHERE group_id = ?", (group_id,))
    row = await cur.fetchone()
    return dict(row) if row else None


async def get_user_servers(owner_id: int) -> List[Dict[str, Any]]:
    cur = await _conn.execute(
        "SELECT * FROM servers WHERE owner_id = ? ORDER BY created_at ASC",
        (owner_id,)
    )
    return [dict(r) for r in await cur.fetchall()]


async def delete_server(group_id: int, owner_id: int, force: bool = False) -> bool:
    """force=True — удаление без сверки владельца (для супер-админов)."""
    if force:
        query, params = "DELETE FROM servers WHERE group_id = ?", (group_id,)
    else:
        query, params = "DELETE FROM servers WHERE group_id = ? AND owner_id = ?", (group_id, owner_id)

    cur = await _conn.execute(query, params)
    if cur.rowcount > 0:
        await _conn.execute("DELETE FROM recipients WHERE group_id = ?", (group_id,))
        await _conn.execute("DELETE FROM daily_events WHERE group_id = ?", (group_id,))
        await _conn.commit()
        return True
    return False


async def toggle_server_filter(group_id: int, field: str) -> Optional[int]:
    allowed = {"notify_likes", "notify_comments", "notify_messages", "notify_members", "notify_wall"}
    if field not in allowed:
        return None
    cur = await _conn.execute(f"SELECT {field} FROM servers WHERE group_id = ?", (group_id,))
    row = await cur.fetchone()
    if not row:
        return None
    new_val = 0 if row[0] else 1
    await _conn.execute(f"UPDATE servers SET {field} = ? WHERE group_id = ?", (new_val, group_id))
    await _conn.commit()
    return new_val


async def get_recipients(group_id: int) -> List[int]:
    cur = await _conn.execute("SELECT peer_id FROM recipients WHERE group_id = ?", (group_id,))
    return [r[0] for r in await cur.fetchall()]


async def add_recipient(group_id: int, peer_id: int) -> None:
    await _conn.execute(
        "INSERT OR IGNORE INTO recipients (group_id, peer_id) VALUES (?, ?)",
        (group_id, peer_id)
    )
    await _conn.commit()


async def record_daily_event(group_id: int, actor_id: int, category: str) -> None:
    if actor_id <= 0:
        return
    now_msk = datetime.datetime.now(TIMEZONE)
    await _conn.execute(
        "INSERT INTO daily_events (group_id, actor_id, category, date_msk, created_at) VALUES (?, ?, ?, ?, ?)",
        (group_id, actor_id, category, now_msk.strftime("%Y-%m-%d"), now_msk.strftime("%H:%M:%S"))
    )
    await _conn.commit()


async def cleanup_old_events() -> int:
    """Удаляет журнал за предыдущие дни. Вызывать периодически (раз в час/сутки)."""
    cutoff = (datetime.datetime.now(TIMEZONE) - datetime.timedelta(days=EVENTS_KEEP_DAYS)).strftime("%Y-%m-%d")
    cur = await _conn.execute("DELETE FROM daily_events WHERE date_msk < ?", (cutoff,))
    await _conn.commit()
    if cur.rowcount:
        logger.info(f"Чистка журнала: удалено {cur.rowcount} записей старше {cutoff}")
    return cur.rowcount


async def get_daily_stats(group_id: int) -> Dict[str, Any]:
    now_msk = datetime.datetime.now(TIMEZONE)
    date_str = now_msk.strftime("%Y-%m-%d")

    cur_total = await _conn.execute(
        "SELECT COUNT(*), MAX(created_at) FROM daily_events WHERE group_id = ? AND date_msk = ?",
        (group_id, date_str)
    )
    total_count, last_time = await cur_total.fetchone()

    top_by_cat: Dict[str, List[Any]] = {}
    for cat in ("comment", "like", "message"):
        cur = await _conn.execute("""
            SELECT actor_id, COUNT(*) as cnt
            FROM daily_events
            WHERE group_id = ? AND date_msk = ? AND category = ?
            GROUP BY actor_id
            ORDER BY cnt DESC
            LIMIT 10
        """, (group_id, date_str, cat))
        top_by_cat[cat] = await cur.fetchall()

    return {
        "date": now_msk.strftime("%d.%m.%Y"),
        "total": total_count or 0,
        "last_time": last_time or "—",
        "top": top_by_cat,
    }
