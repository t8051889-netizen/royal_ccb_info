import os
import datetime
import aiosqlite
import pytz
from typing import Optional, List, Dict, Any

DATA_DIR = "/data" if os.path.isdir("/data") and os.access("/data", os.W_OK) else "."
DB_PATH = os.path.join(DATA_DIR, "callback_hub.db")
TIMEZONE = pytz.timezone("Europe/Moscow")


async def init_db() -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("PRAGMA journal_mode=WAL;")

        # Подключённые сообщества участников
        await db.execute("""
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
                created_at TEXT NOT NULL
            )
        """)

        # Дополнительные получатели уведомлений (другие админы или беседы)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS recipients (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                group_id INTEGER NOT NULL,
                peer_id INTEGER NOT NULL,
                UNIQUE(group_id, peer_id)
            )
        """)

        # Журнал событий за день (для статистики активности как на скриншоте)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS daily_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                group_id INTEGER NOT NULL,
                actor_id INTEGER NOT NULL,
                category TEXT NOT NULL,
                date_msk TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
        """)
        await db.commit()


async def add_or_update_server(
    group_id: int,
    owner_id: int,
    group_name: str,
    confirm_code: str,
    secret_key: str = ""
) -> None:
    now_str = datetime.datetime.now(TIMEZONE).strftime("%Y-%m-%d %H:%M:%S")
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            INSERT INTO servers (group_id, owner_id, group_name, confirm_code, secret_key, created_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(group_id) DO UPDATE SET
                owner_id = excluded.owner_id,
                group_name = excluded.group_name,
                confirm_code = excluded.confirm_code,
                secret_key = excluded.secret_key
        """, (group_id, owner_id, group_name, confirm_code, secret_key, now_str))

        await db.execute(
            "INSERT OR IGNORE INTO recipients (group_id, peer_id) VALUES (?, ?)",
            (group_id, owner_id)
        )
        await db.commit()


async def get_server(group_id: int) -> Optional[Dict[str, Any]]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM servers WHERE group_id = ?", (group_id,))
        row = await cur.fetchone()
        return dict(row) if row else None


async def get_user_servers(owner_id: int) -> List[Dict[str, Any]]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM servers WHERE owner_id = ? ORDER BY created_at ASC",
            (owner_id,)
        )
        return [dict(r) for r in await cur.fetchall()]


async def delete_server(group_id: int, owner_id: int) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "DELETE FROM servers WHERE group_id = ? AND owner_id = ?",
            (group_id, owner_id)
        )
        if cur.rowcount > 0:
            await db.execute("DELETE FROM recipients WHERE group_id = ?", (group_id,))
            await db.execute("DELETE FROM daily_events WHERE group_id = ?", (group_id,))
            await db.commit()
            return True
        return False


async def toggle_server_filter(group_id: int, field: str) -> Optional[int]:
    allowed = {"notify_likes", "notify_comments", "notify_messages", "notify_members", "notify_wall"}
    if field not in allowed:
        return None
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(f"SELECT {field} FROM servers WHERE group_id = ?", (group_id,))
        row = await cur.fetchone()
        if not row:
            return None
        new_val = 0 if row[0] else 1
        await db.execute(f"UPDATE servers SET {field} = ? WHERE group_id = ?", (new_val, group_id))
        await db.commit()
        return new_val


async def get_recipients(group_id: int) -> List[int]:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT peer_id FROM recipients WHERE group_id = ?", (group_id,))
        return [r[0] for r in await cur.fetchall()]


async def add_recipient(group_id: int, peer_id: int) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT OR IGNORE INTO recipients (group_id, peer_id) VALUES (?, ?)",
            (group_id, peer_id)
        )
        await db.commit()


async def record_daily_event(group_id: int, actor_id: int, category: str) -> None:
    if actor_id <= 0:
        return
    now_msk = datetime.datetime.now(TIMEZONE)
    date_str = now_msk.strftime("%Y-%m-%d")
    time_str = now_msk.strftime("%H:%M:%S")
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO daily_events (group_id, actor_id, category, date_msk, created_at) VALUES (?, ?, ?, ?, ?)",
            (group_id, actor_id, category, date_str, time_str)
        )
        await db.commit()


async def get_daily_stats(group_id: int) -> Dict[str, Any]:
    now_msk = datetime.datetime.now(TIMEZONE)
    date_str = now_msk.strftime("%Y-%m-%d")
    async with aiosqlite.connect(DB_PATH) as db:
        cur_total = await db.execute(
            "SELECT COUNT(*), MAX(created_at) FROM daily_events WHERE group_id = ? AND date_msk = ?",
            (group_id, date_str)
        )
        total_count, last_time = await cur_total.fetchone()

        top_by_cat: Dict[str, List[tuple]] = {}
        for cat in ("comment", "like", "message"):
            cur = await db.execute("""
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
