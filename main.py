import asyncio
import json
import logging
import os
import re
import secrets
import time
from aiohttp import web
from vkbottle import Keyboard, KeyboardButtonColor, Callback
from vkbottle.bot import Bot, Message, MessageEvent
from vkbottle_types.events import GroupEventType

import database as db

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logging.getLogger("aiosqlite").setLevel(logging.WARNING)
logging.getLogger("vkbottle").setLevel(logging.WARNING)
logger = logging.getLogger("CallbackHubBot")

BOT_TOKEN = os.getenv("BOT_TOKEN")
CLUB_GROUP = os.getenv("CLUB_GROUP", "royaladv")
PUBLIC_URL = os.getenv("PUBLIC_URL", "").rstrip("/")
PORT = int(os.getenv("PORT", "8000"))
SUPER_ADMINS = [524426501]

# Поля фильтров, которые разрешено переключать с кнопок (защита от подмены payload)
ALLOWED_FILTER_FIELDS = {"notify_likes", "notify_comments", "notify_messages", "notify_members", "notify_wall"}

# TTL-кэш имён пользователей и проверки членства в клубе
NAME_CACHE_TTL = 86400  # сутки
CLUB_MEMBER_TTL = 600   # 10 минут

user_name_cache: dict[int, tuple[str, float]] = {}
club_member_cache: dict[int, tuple[bool, float]] = {}
club_group_id: int = 0

if not BOT_TOKEN:
    raise RuntimeError("BOT_TOKEN не задан — добавьте переменную окружения BOT_TOKEN в настройках контейнера")
if not PUBLIC_URL:
    raise RuntimeError("PUBLIC_URL не задан — добавьте переменную окружения PUBLIC_URL в настройках контейнера")

bot = Bot(token=BOT_TOKEN)


def new_random_id() -> int:
    return secrets.randbits(31)


def actor_md(actor_id: int, name: str) -> str:
    """Кликабельная ссылка на страницу: [id123|Имя] или [club123|Название]."""
    safe = name.replace("[", "(").replace("]", ")").replace("|", "/")
    if actor_id > 0:
        return f"[id{actor_id}|{safe}]"
    return f"[club{abs(actor_id)}|{safe}]"


async def get_actor_name(actor_id: int) -> str:
    if actor_id == 0:
        return "Пользователь"
    cached = user_name_cache.get(actor_id)
    if cached and time.monotonic() - cached[1] < NAME_CACHE_TTL:
        return cached[0]
    try:
        if actor_id > 0:
            users = await bot.api.users.get(user_ids=[actor_id])
            if users:
                full = f"{users[0].first_name} {users[0].last_name}"
                user_name_cache[actor_id] = (full, time.monotonic())
                return full
        else:
            groups = await bot.api.groups.get_by_id(group_id=abs(actor_id))
            if groups:
                user_name_cache[actor_id] = (groups[0].name, time.monotonic())
                return groups[0].name
    except Exception:
        pass
    return f"id{actor_id}" if actor_id > 0 else f"club{abs(actor_id)}"


async def get_actor_markdown(actor_id: int) -> str:
    """Достаёт имя (с кэшем) и оборачивает в кликабельную ссылку VK."""
    return actor_md(actor_id, await get_actor_name(actor_id))


async def is_club_member(user_id: int) -> bool:
    if user_id in SUPER_ADMINS or club_group_id == 0:
        return True
    cached = club_member_cache.get(user_id)
    if cached and time.monotonic() - cached[1] < CLUB_MEMBER_TTL:
        return cached[0]
    result = True
    try:
        res = await bot.api.groups.is_member(group_id=club_group_id, user_id=user_id)
        result = bool(res)
    except Exception as e:
        logger.warning(f"Ошибка проверки подписки на клуб {club_group_id}: {e}")
    club_member_cache[user_id] = (result, time.monotonic())
    return result


async def resolve_group_info(raw_link: str) -> tuple[int, str] | None:
    clean = raw_link.strip()
    if clean.lstrip("-").isdigit():
        gid = abs(int(clean))
        groups = await bot.api.groups.get_by_id(group_id=gid)
        if groups:
            return groups[0].id, groups[0].name
        return None

    screen = re.sub(r"^https?://(?:m\.)?vk\.(?:com|ru)/", "", clean).split("?")[0].split("/")[0]
    m = re.match(r"^(club|public|event)(\d+)$", screen)
    if m:
        groups = await bot.api.groups.get_by_id(group_id=int(m.group(2)))
        if groups:
            return groups[0].id, groups[0].name
        return None

    res = await bot.api.utils.resolve_screen_name(screen_name=screen)
    # group — сообщество, page — публичная страница, event — встреча
    if res and res.type.value in ("group", "page", "event"):
        groups = await bot.api.groups.get_by_id(group_id=res.object_id)
        if groups:
            return groups[0].id, groups[0].name
    return None


def get_callback_endpoint() -> str:
    if PUBLIC_URL:
        return PUBLIC_URL if PUBLIC_URL.endswith("/callback") else f"{PUBLIC_URL}/callback"
    return "https://ВАШ_ДОМЕН_BOTHOST/callback"  # сюда не дойдём: старт без PUBLIC_URL запрещён


def build_server_keyboard(srv: dict) -> str:
    gid = srv["group_id"]
    kb = Keyboard(inline=True)
    kb.add(
        Callback(f"{'✅' if srv['notify_likes'] else '❌'} Лайки", payload={"cmd": "toggle", "gid": gid, "f": "notify_likes"}),
        color=KeyboardButtonColor.PRIMARY if srv["notify_likes"] else KeyboardButtonColor.SECONDARY,
    )
    kb.add(
        Callback(f"{'✅' if srv['notify_comments'] else '❌'} Комменты", payload={"cmd": "toggle", "gid": gid, "f": "notify_comments"}),
        color=KeyboardButtonColor.PRIMARY if srv["notify_comments"] else KeyboardButtonColor.SECONDARY,
    )
    kb.row()
    kb.add(
        Callback(f"{'✅' if srv['notify_messages'] else '❌'} Сообщения", payload={"cmd": "toggle", "gid": gid, "f": "notify_messages"}),
        color=KeyboardButtonColor.PRIMARY if srv["notify_messages"] else KeyboardButtonColor.SECONDARY,
    )
    kb.add(
        Callback(f"{'✅' if srv['notify_members'] else '❌'} Подписчики", payload={"cmd": "toggle", "gid": gid, "f": "notify_members"}),
        color=KeyboardButtonColor.PRIMARY if srv["notify_members"] else KeyboardButtonColor.SECONDARY,
    )
    kb.row()
    kb.add(Callback("📊 Статистика за день", payload={"cmd": "stats", "gid": gid}), color=KeyboardButtonColor.POSITIVE)
    kb.add(Callback("🗑 Отключить", payload={"cmd": "del_srv", "gid": gid}), color=KeyboardButtonColor.NEGATIVE)
    return kb.get_json()


def format_server_card(srv: dict) -> str:
    return (
        f"⚙️ Настройки сервера: {srv['group_name']} (club{srv['group_id']})\n"
        f"🔑 Код подтверждения: {srv['confirm_code']}\n"
        f"🌐 URL сервера: {get_callback_endpoint()}\n\n"
        f"Нажмите на кнопки ниже, чтобы настроить фильтры уведомлений или посмотреть рейтинг активности за сегодня:"
    )


def build_stats_text(srv: dict, st: dict) -> str:
    lines = [
        f"📊 Статистика за сегодня ({st['date']}) — {srv['group_name']}:",
        f"📥 Получено событий: {st['total']}",
        f"🕒 Последнее событие: {st['last_time']}\n",
    ]
    cat_titles = {"comment": "💬 Комментарии:", "like": "❤️ Лайки:", "message": "✉️ Сообщения:"}
    for cat, title in cat_titles.items():
        rows = st["top"].get(cat, [])
        lines.append(title)
        if not rows:
            lines.append("   пока нет")
        else:
            for idx, (act_id, cnt) in enumerate(rows, 1):
                lines.append(f"   #{idx}: [id{act_id}|_] — {cnt} раз(а)")
        lines.append("")
    return "\n".join(lines).strip()


async def stats_text_with_names(srv: dict) -> str:
    st = await db.get_daily_stats(srv["group_id"])
    text = build_stats_text(srv, st)
    # подставляем имена вместо "_", чтобы не звать API для людей, которых нет в топе
    for act_id, _cnt in [row for cat in st["top"].values() for row in cat]:
        nm = await get_actor_name(act_id)
        text = text.replace(f"[id{act_id}|_]", f"[id{act_id}|{nm}]", 1)
    return text


async def send_notification(text: str, peer_ids: list[int]) -> None:
    for r_peer in peer_ids:
        try:
            await bot.api.messages.send(
                peer_id=r_peer,
                message=text[:4000],
                random_id=new_random_id(),
                dont_parse_links=1,
            )
        except Exception as send_err:
            logger.warning(f"Не удалось отправить уведомление получателю {r_peer}: {send_err}")


# ==============================================================================
# ОБРАБОТКА СОБЫТИЙ CALLBACK API (фоново, чтобы VK не дожидался ответа)
# ==============================================================================
async def process_event(srv: dict, ev_type: str, obj: dict) -> None:
    group_id = srv["group_id"]
    g_name = srv["group_name"]
    notify_text = None

    # Лайки (поставил / убрал)
    if ev_type in ("like_add", "like_remove"):
        liker_id = int(obj.get("liker_id", 0))
        o_type = obj.get("object_type", "post")
        o_owner = int(obj.get("object_owner_id", -group_id))
        o_id = int(obj.get("object_id", 0))
        item_url = f"https://vk.com/{o_type}{o_owner}_{o_id}" if o_type in ("clip", "video", "photo", "market") \
            else f"https://vk.com/wall{o_owner}_{o_id}"
        type_labels = {
            "post": "запись", "clip": "клип", "video": "видео",
            "photo": "фотографию", "comment": "комментарий", "market": "товар",
        }
        label = type_labels.get(o_type, "объект")

        if ev_type == "like_add":
            await db.record_daily_event(group_id, liker_id, "like")
            if srv["notify_likes"]:
                actor = await get_actor_markdown(liker_id)
                notify_text = f"❤️ {g_name}: {actor} поставил(а) лайк на {label} {item_url}"
        elif srv["notify_likes"]:
            actor = await get_actor_markdown(liker_id)
            notify_text = f"🤍 {g_name}: {actor} убрал(а) лайк на {label} {item_url}"

    # Комментарии (стена, видео/клипы, фото, товары)
    elif ev_type in ("wall_reply_new", "video_comment_new", "photo_comment_new", "market_comment_new"):
        from_id = int(obj.get("from_id", 0))
        if from_id != -group_id:
            await db.record_daily_event(group_id, from_id, "comment")
            if srv["notify_comments"]:
                actor = await get_actor_markdown(from_id)
                c_id = int(obj.get("id", 0))
                c_text = (obj.get("text") or "").strip()
                if ev_type == "wall_reply_new":
                    p_id = int(obj.get("post_id", 0))
                    link = f"vk.com/wall-{group_id}_{p_id}?reply={c_id}"
                    notify_text = f"💬 {g_name}: {actor} оставил(а) комментарий под записью.\n{link}"
                elif ev_type == "video_comment_new":
                    v_id = int(obj.get("video_id", 0))
                    link = f"vk.com/video-{group_id}_{v_id}?reply={c_id}"
                    notify_text = f"📹 {g_name}: {actor} оставил(а) комментарий под видео.\n{link}"
                elif ev_type == "photo_comment_new":
                    ph_id = int(obj.get("photo_id", 0))
                    link = f"vk.com/photo-{group_id}_{ph_id}?reply={c_id}"
                    notify_text = f"🖼 {g_name}: {actor} оставил(а) комментарий под фото.\n{link}"
                else:
                    m_id = int(obj.get("item_id", 0))
                    link = f"vk.com/market-{group_id}_{m_id}?reply={c_id}"
                    notify_text = f"🛍 {g_name}: {actor} оставил(а) комментарий к товару.\n{link}"
                if c_text:
                    notify_text += f"\n{c_text[:500]}"

    # Входящие сообщения в сообщество
    elif ev_type == "message_new":
        msg_obj = obj.get("message") or obj
        from_id = int(msg_obj.get("from_id", 0))
        peer_id = int(msg_obj.get("peer_id", from_id))
        if from_id > 0:
            await db.record_daily_event(group_id, from_id, "message")
            if srv["notify_messages"]:
                actor = await get_actor_markdown(from_id)
                cmid = msg_obj.get("conversation_message_id") or msg_obj.get("id") or ""
                m_text = (msg_obj.get("text") or "").strip()
                att_names = []
                att_map = {"sticker": "Стикер", "story": "История", "photo": "Фото",
                           "video": "Видео", "audio_message": "Голосовое", "wall": "Запись"}
                for a in (msg_obj.get("attachments") or []):
                    t_a = a.get("type", "")
                    if t_a in att_map and att_map[t_a] not in att_names:
                        att_names.append(att_map[t_a])
                att_suffix = f" [{' и '.join(att_names)}]" if att_names else ""
                gim_link = f"https://vk.com/gim{group_id}?msgid={cmid}&sel={peer_id}"
                notify_text = f"✉️ {g_name}: {actor} написал(а) сообщение.\n{gim_link}\n{m_text}{att_suffix}".strip()

    # Вступление и выход участников
    elif ev_type in ("group_join", "group_leave"):
        u_id = int(obj.get("user_id", 0))
        if srv["notify_members"] and u_id > 0:
            actor = await get_actor_markdown(u_id)
            if ev_type == "group_join":
                notify_text = f"💚 {g_name}: {actor} вступил(а) в группу."
            else:
                notify_text = f"💔 {g_name}: {actor} вышел(ла) из группы."

    # Предложенные записи
    elif ev_type == "wall_post_new" and obj.get("post_type") == "suggest":
        from_id = int(obj.get("from_id", 0))
        p_id = int(obj.get("id", 0))
        if srv["notify_wall"]:
            actor = await get_actor_markdown(from_id)
            notify_text = f"📝 {g_name}: {actor} предложил(а) запись: https://vk.com/wall-{group_id}_{p_id}"

    if notify_text:
        recipients = await db.get_recipients(group_id)
        if recipients:
            await send_notification(notify_text, recipients)


async def _safe_process_event(srv: dict, ev_type: str, obj: dict) -> None:
    try:
        await process_event(srv, ev_type, obj)
    except Exception as e:
        logger.exception(f"Ошибка обработки события {ev_type} для {srv['group_id']}: {e}")


async def handle_vk_callback(request: web.Request) -> web.Response:
    try:
        data = await request.json()
    except Exception:
        return web.Response(text="bad json", status=400)

    ev_type = data.get("type")
    group_id = abs(int(data.get("group_id", 0)))
    obj = data.get("object") or {}

    logger.info(f"Callback: type={ev_type}, group={group_id}")

    srv = await db.get_server(group_id)
    if not srv:
        return web.Response(text="ok")

    # Подтверждение сервера — всегда синхронно и первой проверкой
    if ev_type == "confirmation":
        await db.mark_server_confirmed(group_id)
        return web.Response(text=srv["confirm_code"])

    if srv.get("secret_key") and data.get("secret") != srv["secret_key"]:
        return web.Response(text="invalid secret", status=403)

    # Владелец сервера должен состоять в основном клубе
    if not await is_club_member(srv["owner_id"]):
        return web.Response(text="ok")

    # Вся обработка — в фоне, VK получает ответ мгновенно
    asyncio.create_task(_safe_process_event(srv, ev_type, obj))
    return web.Response(text="ok")


# ==============================================================================
# КОМАНДЫ И КНОПКИ УПРАВЛЕНИЯ ДЛЯ УЧАСТНИКОВ КЛУБА
# ==============================================================================
@bot.on.message()
async def handle_bot_messages(message: Message):
    uid = message.from_id
    if uid < 0:
        return

    text = (message.text or "").strip()
    lower = text.lower()
    is_private = message.peer_id == uid

    # Привязка группового чата к серверу (команда /сюда [ID_группы])
    if not is_private and lower.startswith("/сюда "):
        parts = text.split()
        if len(parts) >= 2 and parts[1].lstrip("-").isdigit():
            gid = abs(int(parts[1]))
            srv = await db.get_server(gid)
            if srv and srv["owner_id"] == uid:
                await db.add_recipient(gid, message.peer_id)
                await message.answer(
                    f"✅ Этот чат подключён как получатель уведомлений для сообщества «{srv['group_name']}»!"
                )
        return

    if not is_private:
        return

    if not await is_club_member(uid):
        await message.answer(
            f"⛔ Доступ к Callback API боту открыт только для участников нашего сообщества!\n"
            f"Вступите в группу https://vk.ru/{CLUB_GROUP} и напишите /start снова. ❤️",
            dont_parse_links=1,
        )
        return

    if lower in ("/start", "начать", "/help", "/команды", "команды"):
        await message.answer(
            "🔔 Добро пожаловать в Callback API Бот клуба!\n\n"
            "Я буду мгновенно присылать вам уведомления о лайках, комментариях, сообщениях, "
            "новых подписчиках и предложенных постах в ваших сообществах.\n\n"
            "📌 Как подключить своё сообщество (за 1 минуту):\n"
            "1. Откройте в своей группе: Управление → Работа с API → Callback API.\n"
            "2. Скопируйте «Строку, которую должен вернуть сервер» (например, 707342c4).\n"
            "3. Отправьте мне команду:\n"
            "   /подключить [ссылка_на_группу] [строка_подтверждения]\n"
            "   (пример: /подключить https://vk.com/my_club 707342c4)\n"
            "4. Вставьте выданный мной адрес сервера в поле URL в настройках ВК и нажмите «Подтвердить».\n"
            "5. Во вкладке «Типы событий» отметьте галочками нужные уведомления.\n\n"
            "🛠 Доступные команды:\n"
            "• /подключить [ссылка] [код] — подключить сообщество\n"
            "• /мои_группы — управление фильтрами и статистика за день\n"
            "• /стата — быстрая статистика активности за сегодня по вашим группам\n"
            "• /сюда [ID_группы] — написать в беседе, чтобы дублировать уведомления туда",
            dont_parse_links=1,
        )
        return

    if lower.startswith("/подключить "):
        parts = text.split()
        if len(parts) < 3:
            await message.answer(
                "❌ Укажите ссылку на вашу группу и строку подтверждения:\n"
                "/подключить https://vk.com/my_club код_подтверждения",
                dont_parse_links=1,
            )
            return

        group_info = await resolve_group_info(parts[1])
        if not group_info:
            await message.answer("❌ Не удалось распознать сообщество ВК. Проверьте ссылку.")
            return

        gid, gname = group_info
        confirm_code = parts[2].strip()
        secret_key = parts[3].strip() if len(parts) >= 4 else ""

        existing = await db.get_server(gid)
        # Перехват разрешён, только если группу подключили, но она ни разу не подтвердилась в VK
        if existing and existing["owner_id"] != uid and uid not in SUPER_ADMINS:
            if existing.get("confirmed", 1):
                await message.answer("⚠️ Это сообщество уже подключено другим участником.")
                return

        await db.add_or_update_server(gid, uid, gname, confirm_code, secret_key)
        srv = await db.get_server(gid)
        await message.answer(
            f"✅ Сообщество «{gname}» (club{gid}) сохранено!\n\n"
            f"1️⃣ Скопируйте этот адрес и вставьте в поле Адрес (URL) в настройках Callback API вашей группы:\n"
            f"{get_callback_endpoint()}\n\n"
            f"2️⃣ Нажмите кнопку «Подтвердить» в настройках ВК, а затем отметьте нужные галочки во вкладке «Типы событий».",
            keyboard=build_server_keyboard(srv),
            dont_parse_links=1,
        )
        return

    if lower in ("/мои_группы", "/группы", "мои группы"):
        servers = await db.get_user_servers(uid)
        if not servers:
            await message.answer("У вас пока нет подключённых сообществ. Используйте /подключить [ссылка] [код].")
            return
        for srv in servers:
            await message.answer(format_server_card(srv), keyboard=build_server_keyboard(srv), dont_parse_links=1)
        return

    if lower in ("/стата", "/статистика", "статистика"):
        servers = await db.get_user_servers(uid)
        if not servers:
            await message.answer("У вас пока нет подключённых сообществ.")
            return
        for srv in servers:
            await message.answer(await stats_text_with_names(srv), dont_parse_links=1)
        return


@bot.on.raw_event(GroupEventType.MESSAGE_EVENT, dataclass=MessageEvent)
async def handle_callbacks(event: MessageEvent):
    payload = event.object.payload or {}
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except json.JSONDecodeError:
            return
    if not isinstance(payload, dict):
        return

    cmd = payload.get("cmd")
    uid = event.object.user_id
    gid = int(payload.get("gid", 0))
    srv = await db.get_server(gid)

    if not srv or (srv["owner_id"] != uid and uid not in SUPER_ADMINS):
        await bot.api.messages.send_message_event_answer(
            event_id=event.object.event_id,
            user_id=uid,
            peer_id=event.object.peer_id,
            event_data=json.dumps({"type": "show_snackbar", "text": "⛔ Нет доступа к этому серверу."}),
        )
        return

    if cmd == "toggle":
        field = payload.get("f", "")
        if field not in ALLOWED_FILTER_FIELDS:
            await bot.api.messages.send_message_event_answer(
                event_id=event.object.event_id,
                user_id=uid,
                peer_id=event.object.peer_id,
                event_data=json.dumps({"type": "show_snackbar", "text": "⚠️ Неизвестный фильтр."}),
            )
            return
        await db.toggle_server_filter(gid, field)
        updated_srv = await db.get_server(gid)
        await bot.api.messages.send_message_event_answer(
            event_id=event.object.event_id,
            user_id=uid,
            peer_id=event.object.peer_id,
            event_data=json.dumps({"type": "show_snackbar", "text": "✅ Фильтр обновлён!"}),
        )
        await bot.api.messages.edit(
            peer_id=event.object.peer_id,
            conversation_message_id=event.object.conversation_message_id,
            message=format_server_card(updated_srv),
            keyboard=build_server_keyboard(updated_srv),
            dont_parse_links=1,
        )
        return

    if cmd == "stats":
        await bot.api.messages.send_message_event_answer(
            event_id=event.object.event_id,
            user_id=uid,
            peer_id=event.object.peer_id,
            event_data=json.dumps({"type": "show_snackbar", "text": "📊 Сводка сформирована!"}),
        )
        await bot.api.messages.send(
            peer_id=event.object.peer_id,
            message=await stats_text_with_names(srv),
            random_id=new_random_id(),
            dont_parse_links=1,
        )
        return

    if cmd == "del_srv":
        await db.delete_server(gid, uid, force=(uid in SUPER_ADMINS))
        await bot.api.messages.send_message_event_answer(
            event_id=event.object.event_id,
            user_id=uid,
            peer_id=event.object.peer_id,
            event_data=json.dumps({"type": "show_snackbar", "text": "🗑 Сообщество отключено."}),
        )
        # Пустая inline-клавиатура снимает старые кнопки с сообщения
        empty_kb = Keyboard(inline=True).get_json()
        await bot.api.messages.edit(
            peer_id=event.object.peer_id,
            conversation_message_id=event.object.conversation_message_id,
            message=f"🗑 Сообщество «{srv['group_name']}» отключено от уведомлений.",
            keyboard=empty_kb,
        )
        return


# ==============================================================================
# ОДНОВРЕМЕННЫЙ ЗАПУСК ВЕБ-СЕРВЕРА CALLBACK API И LONG POLL БОТА
# ==============================================================================
async def cleanup_loop():
    """Раз в час удаляет записи журнала старше трёх дней."""
    while True:
        await asyncio.sleep(3600)
        try:
            await db.cleanup_old_events()
        except Exception:
            logger.exception("Ошибка чистки журнала событий")


async def start_all():
    global club_group_id
    await db.init_db()

    try:
        res = await bot.api.utils.resolve_screen_name(screen_name=CLUB_GROUP)
        if res and res.type.value == "group":
            club_group_id = res.object_id
            logger.info(f"Основной клуб для проверки доступа: {CLUB_GROUP} (id={club_group_id})")
    except Exception as e:
        logger.error(f"Не удалось определить ID клуба {CLUB_GROUP}: {e}")

    app = web.Application()
    app.router.add_get("/", lambda req: web.Response(text="Callback API Bot is running"))
    app.router.add_post("/callback", handle_vk_callback)
    app.router.add_post("/", handle_vk_callback)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    logger.info(f"HTTP-сервер Callback API запущен на порту {PORT}")

    asyncio.create_task(cleanup_loop())

    try:
        await bot.run_polling()
    finally:
        await runner.cleanup()
        await db.close_db()


if __name__ == "__main__":
    asyncio.run(start_all())
