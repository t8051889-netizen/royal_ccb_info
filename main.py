"""
Callback Hub — личный радар активности сообществ ВКонтакте.

Подключение «в 1 клик»: пользователь присылает ссылку на сообщество,
жмёт кнопку, разрешает доступ в окне VK — VK возвращает ключ на служебную
blank.html (Implicit Flow), пользователь копирует адрес страницы и присылает
его боту. Бот сам создаёт Callback-сервер, включает события и забирает
код подтверждения.
"""
import asyncio
import datetime
import json
import logging
import os
import re
import secrets
import time
import urllib.parse

import aiohttp
from aiohttp import web

from vkbottle import GroupEventType
from vkbottle.bot import Bot, Message, MessageEvent

import database as db

logging.basicConfig(
    level=logging.INFO,
    format="%(levelname)s:%(name)s:%(message)s",
)
logger = logging.getLogger("CallbackHubBot")

# ---------- Конфигурация ----------

BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
PUBLIC_URL = os.environ.get("PUBLIC_URL", "").rstrip("/")
PORT = int(os.environ.get("PORT", "3000"))
CLUB_GROUP = os.environ.get("CLUB_GROUP", "")
VK_CLIENT_ID = int(os.environ.get("VK_CLIENT_ID", "0"))
VK_CLIENT_SECRET = os.environ.get("VK_CLIENT_SECRET", "")
SUPER_ADMINS = [
    int(x) for x in os.environ.get("SUPER_ADMINS", "").split(",") if x.strip().isdigit()
]

if not BOT_TOKEN:
    raise SystemExit("Не задана переменная окружения BOT_TOKEN")
if not PUBLIC_URL:
    raise SystemExit("Не задана переменная окружения PUBLIC_URL")
if not CLUB_GROUP:
    raise SystemExit("Не задана переменная окружения CLUB_GROUP")
if not VK_CLIENT_ID:
    logger.warning("VK_CLIENT_ID не задан — кнопка «Подключить в 1 клик» работать не будет, только ручной /подключить")
if VK_CLIENT_ID and not VK_CLIENT_SECRET:
    logger.warning("VK_CLIENT_SECRET не задан — обмен кода на ключ не сработает, кнопка «1 клик» сломается")

bot = Bot(token=BOT_TOKEN)

CLUB_ID = 0
# VK ограничивает название Callback-сервера 14 символами — «Callback Hub» укладывается
CB_SERVER_TITLE = "Callback Hub"
VK_API = "https://api.vk.ru/method"
VK_OAUTH_AUTHORIZE = "https://oauth.vk.ru/authorize"
VK_OAUTH_TOKEN = "https://oauth.vk.ru/access_token"
PENDING_TTL = 600  # секунд на прохождение авторизации

_pending: dict = {}   # user_id -> {"gid": int, "gname": str, "ts": float}
_name_cache: dict = {}


def get_callback_endpoint() -> str:
    return f"{PUBLIC_URL}/callback"


# ---------- VK API ----------

async def vk_raw(method: str, token: str, **params):
    params.setdefault("v", "5.199")
    params["access_token"] = token
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(f"{VK_API}/{method}", data=params,
                                    timeout=aiohttp.ClientTimeout(total=15)) as resp:
                data = await resp.json(content_type=None)
    except Exception as e:
        logger.error(f"VK API {method}: {e}")
        return None, {"error_code": -1, "error_msg": str(e)}
    if "error" in data:
        return None, data["error"]
    return data.get("response"), None


async def vk_send(peer_id: int, text: str, keyboard: str = None) -> None:
    params = {
        "peer_id": peer_id,
        "message": text,
        "random_id": secrets.randbelow(2 ** 31),
        "dont_parse_links": 1,
    }
    if keyboard:
        params["keyboard"] = keyboard
    _, err = await vk_raw("messages.send", BOT_TOKEN, **params)
    if err:
        logger.warning(f"Не отправлено сообщение peer {peer_id}: {err}")


async def resolve_group_info(query: str):
    """Ссылка/shortname/id -> (group_id, name) или None."""
    q = query.strip().rstrip("/")
    for prefix in ("https://vk.ru/", "https://vk.com/", "http://vk.ru/", "http://vk.com/",
                   "vk.ru/", "vk.com/", "https://m.vk.ru/", "https://m.vk.com/"):
        if q.lower().startswith(prefix.lower()):
            q = q[len(prefix):]
            break
    q = q.split("?")[0].split("#")[0].strip("/")
    if q.lower().startswith("club"):
        q = q[4:]
    if not q:
        return None
    resp, err = await vk_raw("groups.getById", BOT_TOKEN, group_id=q, fields="members_count")
    if err or not resp or not (resp.get("groups") or []):
        return None
    g = resp["groups"][0]
    return g["id"], g["name"]


async def get_actor_name(actor_id: int) -> str:
    if actor_id in _name_cache:
        return _name_cache[actor_id]
    try:
        if actor_id > 0:
            r, _ = await vk_raw("users.get", BOT_TOKEN, user_ids=actor_id)
            name = f"{r[0]['first_name']} {r[0]['last_name']}" if r else "Неизвестный"
        elif actor_id < 0:
            r, _ = await vk_raw("groups.getById", BOT_TOKEN, group_id=-actor_id)
            groups = (r or {}).get("groups") or []
            name = groups[0]["name"] if groups else "Сообщество"
        else:
            name = "Неизвестный"
    except Exception:
        name = "Неизвестный"
    if len(_name_cache) > 2000:
        _name_cache.clear()
    _name_cache[actor_id] = name
    return name


def actor_md(actor_id: int, name: str) -> str:
    """Кликабельная ссылка VK: [id123|Имя] / [club123|Название]."""
    safe = str(name).replace("[", "(").replace("]", ")").replace("|", "/")
    if actor_id > 0:
        return f"[id{actor_id}|{safe}]"
    return f"[club{abs(actor_id)}|{safe}]"


async def get_actor_markdown(actor_id: int) -> str:
    return actor_md(actor_id, await get_actor_name(actor_id))


# ---------- Подключение сообщества (общий поток) ----------

async def connect_community(gid: int, gname: str, owner_id: int, token: str):
    """Создаёт Callback-сервер в VK и возвращает (ok, текст_ответа, srv)."""
    # 1. Проверяем права ключа на это сообщество
    resp, err = await vk_raw("groups.getCallbackServers", token, group_id=gid)
    if err or resp is None:
        ecode = (err or {}).get("error_code", 0)
        if ecode == 15:
            return False, (
                "⛔ Ключ не подходит: у него нет права «Управление сообществом» для этого сообщества.\n"
                "Создайте ключ: Управление → Дополнительно → Работа с API → Ключи доступа "
                "и повторите попытку."
            ), None
        return False, f"❌ VK вернул ошибку {ecode} при проверке ключа. Попробуйте позже.", None

    # 2. Наш сервер (если был) или новый
    # VK возвращает {"count": N, "items": [...]}, поэтому достаём список items
    if isinstance(resp, dict):
        items = resp.get("items")
        if items is None and isinstance(resp.get("response"), dict):
            items = resp["response"].get("items")
        items = items or []
    elif isinstance(resp, list):
        items = resp
    else:
        items = []
    logger.info(f"getCallbackServers club{gid}: найдено серверов {len(items)}")
    server_id = None
    for s in items:
        # ищем и по названию, и по адресу — чтобы обновить свой сервер, а не плодить дубликаты
        if isinstance(s, dict) and (s.get("title") == CB_SERVER_TITLE
                                    or s.get("url") == get_callback_endpoint()):
            server_id = s.get("server_id")
            break
    secret_key = secrets.token_hex(16)
    if server_id:
        _, e_err = await vk_raw("groups.editCallbackServer", token, group_id=gid,
                                server_id=server_id, url=get_callback_endpoint(),
                                title=CB_SERVER_TITLE, secret_key=secret_key)
        if e_err:
            logger.error(f"editCallbackServer club{gid}: полный ответ VK: {e_err}")
            return False, (f"❌ Не удалось обновить Callback-сервер: "
                           f"{e_err.get('error_msg') or e_err.get('error_code')}."), None
    else:
        a_resp, a_err = await vk_raw("groups.addCallbackServer", token, group_id=gid,
                                     url=get_callback_endpoint(), title=CB_SERVER_TITLE,
                                     secret_key=secret_key)
        if a_err:
            logger.error(f"addCallbackServer club{gid}: полный ответ VK: {a_err}")
            return False, (f"❌ Не удалось создать Callback-сервер: "
                           f"{a_err.get('error_msg') or a_err.get('error_code')}."), None
        server_id = a_resp.get("server_id")

    # 3. Включаем события (галочки «Типов событий» VK проставит сам)
    _, s_err = await vk_raw(
        "groups.setCallbackSettings", token, group_id=gid, server_id=server_id,
        api_version="5.199",
        message_new=1, message_event=1,
        photo_comment_new=1, video_comment_new=1, market_comment_new=1,
        wall_reply_new=1, wall_post_new=1,
        like_add=1, like_remove=1,
        group_join=1, group_leave=1,
        message_allow=0, message_deny=0,
    )
    if s_err:
        logger.warning(f"setCallbackSettings club{gid}: ошибка {s_err.get('error_code')} "
                       f"— галочки можно донастроить вручную")

    # 4. Код подтверждения — забираем из VK сами
    c_resp, c_err = await vk_raw("groups.getCallbackConfirmationCode", token, group_id=gid)
    confirm_code = (c_resp or {}).get("code") if c_resp else None
    if c_err or not confirm_code:
        return False, (
            "⚠️ Сервер создан, но код подтверждения получить не удалось. "
            "Возьмите его в настройках сообщества (Callback API) и подключите вручную:\n"
            "/подключить [ссылка] [код]"
        ), None

    await db.add_or_update_server(gid, owner_id, gname, confirm_code, secret_key,
                                  community_token=token)
    await db.set_server_api_id(gid, server_id)
    await db.set_confirmed(gid, 1)
    srv = await db.get_server(gid)
    text = (
        f"✅ Готово! Сообщество «{gname}» (club{gid}) подключено в 1 клик.\n\n"
        f"🌐 Сервер: {get_callback_endpoint()}\n"
        f"🔑 Код подтверждения получен автоматически.\n\n"
        "Поставьте лайк любому посту сообщества — уведомление придёт сразу. "
        "Кнопками на сообщении включайте/выключайте нужные оповещения."
    )
    return True, text, srv


# ---------- Вебхук Callback API ----------

async def handle_vk_callback(request: web.Request) -> web.Response:
    try:
        data = await request.json()
    except Exception:
        return web.Response(text="ok")
    ev_type = data.get("type")
    group_id = data.get("group_id")
    obj = data.get("object") or {}
    logger.info(f"Callback: type={ev_type}, group={group_id}")

    if ev_type == "confirmation":
        srv = await db.get_server(group_id or 0)
        if srv and srv.get("confirm_code"):
            await db.set_confirmed(group_id, 1)
            return web.Response(text=srv["confirm_code"])
        return web.Response(text="ok")

    srv = await db.get_server(group_id or 0)
    if not srv:
        return web.Response(text="ok")
    if srv.get("secret_key") and data.get("secret") != srv["secret_key"]:
        logger.warning(f"Callback club{group_id}: неверный secret — событие проигнорировано")
        return web.Response(text="ok")

    if not srv.get("confirmed", 0):
        await db.set_confirmed(group_id, 1)
        logger.info(f"Callback club{group_id}: сервер подтверждён по secret автоматически")

    asyncio.create_task(_safe_process_event(group_id, ev_type, obj))
    return web.Response(text="ok")


async def _safe_process_event(group_id: int, ev_type: str, obj: dict) -> None:
    try:
        await _process_event(group_id, ev_type, obj)
    except Exception:
        logger.exception(f"Ошибка обработки события {ev_type} для club{group_id}")


def _build_item_url(ev_type: str, obj: dict) -> str:
    try:
        if ev_type in ("like_add", "like_remove"):
            owner = obj.get("owner_id")
            item = obj.get("item_id")
            t = obj.get("object_type", "post")
            base = {"post": "wall", "photo": "photo", "video": "video", "market": "market"}.get(t, "wall")
            return f"https://vk.ru/{base}{owner}_{item}"
        if ev_type == "wall_reply_new":
            return f"https://vk.ru/wall{obj.get('owner_id')}_{obj.get('post_id')}"
        if ev_type == "photo_comment_new":
            return f"https://vk.ru/photo{obj.get('photo_owner_id', obj.get('owner_id'))}_{obj.get('photo_id')}"
        if ev_type == "video_comment_new":
            return f"https://vk.ru/video{obj.get('video_owner_id', obj.get('owner_id'))}_{obj.get('video_id')}"
        if ev_type == "market_comment_new":
            return f"https://vk.ru/market{obj.get('market_owner_id', obj.get('owner_id'))}_{obj.get('item_id')}"
        if ev_type == "wall_post_new":
            return f"https://vk.ru/wall{obj.get('owner_id', obj.get('from_id'))}_{obj.get('id')}"
    except Exception:
        pass
    return ""


async def _process_event(group_id: int, ev_type: str, obj: dict) -> None:
    srv = await db.get_server(group_id)
    if not srv or not srv.get("confirmed", 0):
        return
    gname = srv.get("name") or f"club{group_id}"
    notify_peer = srv.get("notify_peer") or srv["owner_id"]
    actor_id = 0
    item_url = _build_item_url(ev_type, obj)
    notify_text = None
    journal_text = ""

    if ev_type in ("like_add", "like_remove"):
        actor_id = obj.get("liker_id", 0)
        label = {"post": "пост", "comment": "комментарий", "photo": "фото",
                 "video": "видео", "market": "товар"}.get(obj.get("object_type", "post"),
                                                           obj.get("object_type", "пост"))
        if actor_id > 0:
            actor = await get_actor_markdown(actor_id)
            if ev_type == "like_add":
                journal_text = f"лайк на {label}"
                if srv["notify_likes"]:
                    notify_text = f"❤️ {gname}: {actor} поставил(а) лайк на {label} {item_url}".strip()
            else:
                journal_text = f"лайк снят с {label}"
                if srv["notify_likes"]:
                    notify_text = f"🤍 {gname}: {actor} убрал(а) лайк с {label} {item_url}".strip()

    elif ev_type.endswith("_comment_new"):
        actor_id = obj.get("from_id", 0)
        ctext = (obj.get("text") or "").strip()
        journal_text = f"комментарий: {ctext[:60]}"
        if srv["notify_comments"] and actor_id > 0:
            actor = await get_actor_markdown(actor_id)
            notify_text = f"💬 {gname}: {actor} оставил(а) комментарий: «{ctext[:100]}» {item_url}".strip()

    elif ev_type == "message_new":
        msg = obj.get("message") or obj
        actor_id = msg.get("from_id", 0)
        mtext = (msg.get("text") or "").strip()
        journal_text = f"сообщение: {mtext[:60]}"
        if srv["notify_messages"] and actor_id > 0:
            actor = await get_actor_markdown(actor_id)
            notify_text = f"✉️ {gname}: {actor} написал(а): «{mtext[:100]}»"

    elif ev_type in ("group_join", "group_leave"):
        actor_id = obj.get("user_id", 0)
        journal_text = "подписка" if ev_type == "group_join" else "отписка"
        if srv["notify_members"] and actor_id > 0:
            actor = await get_actor_markdown(actor_id)
            if ev_type == "group_join":
                notify_text = f"🎉 {gname}: {actor} вступил(а) в сообщество!"
            else:
                notify_text = f"👋 {gname}: {actor} отписался(ась)"

    elif ev_type == "wall_post_new":
        actor_id = obj.get("from_id", 0)
        ptext = (obj.get("text") or "").strip()
        journal_text = f"запись: {ptext[:60]}"
        if srv["notify_wall"] and actor_id > 0:
            actor = await get_actor_markdown(actor_id)
            notify_text = f"📝 {gname}: {actor} добавил(а) запись: «{ptext[:100]}» {item_url}".strip()

    await db.add_event(group_id, ev_type, actor_id, journal_text, item_url)

    if notify_text:
        await vk_send(notify_peer, notify_text)


# ---------- Статистика ----------

async def build_stats_text(srv: dict) -> str:
    rows = await db.get_today_events(srv["group_id"])
    today = datetime.date.today().strftime("%d.%m.%Y")
    lines = [f"📊 Статистика за сегодня ({today}) — {srv.get('name') or 'club' + str(srv['group_id'])}:",
             f"📥 Получено событий: {len(rows)}"]
    if rows:
        last = rows[-1]
        last_actor = await get_actor_markdown(last["actor_id"]) if last["actor_id"] else "—"
        lines.append(f"🕒 Последнее событие: {last['type']} от {last_actor}")
    else:
        lines.append("🕒 Последнее событие: —")

    buckets = {"comments": [], "likes": [], "messages": [], "members": []}
    for r in rows:
        t = r["type"]
        if "comment" in t:
            buckets["comments"].append(r)
        elif "like" in t:
            buckets["likes"].append(r)
        elif t == "message_new":
            buckets["messages"].append(r)
        elif t in ("group_join", "group_leave"):
            buckets["members"].append(r)

    sections = [("💬 Комментарии:", buckets["comments"]),
                ("❤️ Лайки:", buckets["likes"]),
                ("✉️ Сообщения:", buckets["messages"]),
                ("👥 Подписки/отписки:", buckets["members"])]
    for title, items in sections:
        lines.append("")
        lines.append(title)
        if not items:
            lines.append("   пока нет")
        else:
            for it in items[-5:]:
                actor = await get_actor_markdown(it["actor_id"]) if it["actor_id"] else "—"
                extra = f" — {it['text']}" if it["text"] else ""
                lines.append(f"   {actor}{extra}")
    return "\n".join(lines)


# ---------- Клавиатуры ----------

def _cb(label: str, cmd: str, color: str, gid: int = 0) -> dict:
    payload = {"cmd": cmd}
    if gid:
        payload["gid"] = gid
    return {
        "action": {"type": "text", "label": label,
                   "payload": json.dumps(payload, ensure_ascii=False)},
        "color": color,
    }


def kb_main() -> str:
    return json.dumps({"one_time": True, "buttons": [
        [_cb("🔗 Подключить сообщество", "connect", "primary")],
        [_cb("⚙️ Мои группы", "my", "secondary")],
        [_cb("📊 Статистика за день", "stats_all", "secondary")],
    ]}, ensure_ascii=False)


def build_oauth_link(gid: int) -> str:
    """Implicit Flow: VK вернёт ключ на служебную blank.html — без настроек приложения."""
    params = {
        "client_id": VK_CLIENT_ID,
        "display": "page",
        "redirect_uri": "https://oauth.vk.com/blank.html",
        "scope": "manage",
        "response_type": "token",
        "group_ids": gid,
        "v": "5.199",
        "state": str(gid),
    }
    return VK_OAUTH_AUTHORIZE + "?" + urllib.parse.urlencode(params)


def kb_connect(gid: int, gname: str) -> str:
    buttons = []
    if VK_CLIENT_ID:
        buttons.append([{
            "action": {"type": "open_link", "label": "✅ Подключить в 1 клик",
                       "link": build_oauth_link(gid)},
        }])
    buttons.append([_cb(f"⚙️ {gname[:25]}", "noop", "secondary", gid)])
    return json.dumps({"one_time": True, "buttons": buttons}, ensure_ascii=False)


def kb_server(srv: dict) -> str:
    gid = srv["group_id"]

    def flag(flag_value: int, label: str, cmd: str) -> dict:
        return _cb((f"✅ {label}" if flag_value else f"❌ {label}"), cmd,
                   "positive" if flag_value else "secondary", gid)

    return json.dumps({"inline": True, "buttons": [
        [_cb("📊 Статистика за день", "stats", "secondary", gid)],
        [flag(srv["notify_likes"], "Лайки", "t_likes"),
         flag(srv["notify_comments"], "Комменты", "t_comments")],
        [flag(srv["notify_messages"], "Сообщения", "t_messages"),
         flag(srv["notify_members"], "Подписчики", "t_members")],
        [_cb("🗑 Отключить", "off", "negative", gid)],
    ]}, ensure_ascii=False)


# ---------- OAuth: обмен кода на ключ (запасной путь) ----------

RESULT_PAGE = """<!doctype html>
<html lang="ru"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Подключение сообщества</title>
<style>
body{font-family:-apple-system,Arial,sans-serif;background:#f2f3f5;display:flex;
justify-content:center;align-items:center;min-height:100vh;margin:0}
.card{background:#fff;border-radius:12px;padding:28px;max-width:420px;text-align:center;
box-shadow:0 2px 12px rgba(0,0,0,.08);white-space:pre-wrap}
.ok{color:#4bb34b;font-size:20px;font-weight:600}
.err{color:#e64646;font-size:16px}
</style></head><body><div class="card"><div class="__CLS__">__TITLE__</div>__MSG__</div></body></html>"""


def _render_result(ok: bool, title: str, msg: str) -> web.Response:
    html = (RESULT_PAGE
            .replace("__CLS__", "ok" if ok else "err")
            .replace("__TITLE__", title)
            .replace("__MSG__", msg))
    return web.Response(text=html, content_type="text/html")


async def oauth_callback(request: web.Request) -> web.Response:
    """VK перебрасывает сюда с ?code=...&state=<gid> — обмениваем код на ключ и подключаем."""
    code = request.query.get("code")
    try:
        gid = int(request.query.get("state") or 0)
    except ValueError:
        gid = 0
    if not code:
        return _render_result(False, "Ошибка", "Код авторизации не получен. Начните подключение заново в боте.")

    async with aiohttp.ClientSession() as s:
        async with s.get(VK_OAUTH_TOKEN, params={
            "client_id": VK_CLIENT_ID,
            "client_secret": VK_CLIENT_SECRET,
            "redirect_uri": f"{PUBLIC_URL}/oauth",
            "code": code,
        }, timeout=aiohttp.ClientTimeout(total=15)) as r:
            res = await r.json(content_type=None)

    token = res.get("access_token")
    uid = res.get("user_id")
    if not token:
        detail = res.get("error_description") or str(res)
        logger.error(f"OAuth обмен кода не удался: {res}")
        return _render_result(False, "Ошибка", f"VK не выдал ключ доступа:\n{detail}")

    p = _pending.pop(uid, None)
    if p and gid and p["gid"] != gid:
        p = None
    if not p:
        return _render_result(False, "Сессия истекла",
                              "Отправьте боту ссылку на сообщество ещё раз и повторите подключение.")

    ok, msg, srv = await connect_community(p["gid"], p["gname"], uid, token)
    if ok:
        await vk_send(uid, msg, kb_server(srv))
        return _render_result(True, "Готово!", "Ключ получен, Callback-сервер настроен.\nВернитесь в сообщения бота — там подтверждение и кнопки.")
    _pending[uid] = p
    await vk_send(uid, msg)
    return _render_result(False, "Не удалось подключить", msg)


# ---------- Обработка сообщений ----------

WELCOME = (
    "Привет! На связи твой личный радар активности 🔔\n\n"
    "Я слежу за всем, что происходит в сообществе, и мгновенно присылаю уведомления "
    "о новых подписчиках, лайках, комментариях и сообщениях.\n\n"
    "Нажми «🔗 Подключить сообщество» или «⚙️ Мои группы» на клавиатуре ниже, "
    "чтобы добавить группу и выбрать, какие оповещения ты хочешь получать! 👇"
)

GATE = (
    "⛔ Доступ к Callback API боту открыт только для участников нашего сообщества!\n"
    "Вступите в группу {club_link} и напишите /start снова. ❤️"
)

HELP_CONNECT = (
    "🔌 Подключение Callback API.\n\n"
    "1️⃣ Отправьте мне ссылку на ваше сообщество — я выдам кнопку «Подключить в 1 клик».\n\n"
    "2️⃣ Нажмите кнопку и в окне ВКонтакте нажмите «Разрешить».\n\n"
    "3️⃣ Откроется пустая страница — скопируйте весь адрес из строки браузера "
    "и отправьте мне одним сообщением. Я подключу сообщество сам.\n\n"
    "ℹ️ Если страница предупреждает «не копируйте данные» — это стандартная подстраховка: "
    "здесь вы передаёте ключ собственному боту.\n\n"
    "Ручной путь: /подключить [ссылка] [ключ vk1...]"
)


async def is_club_member(uid: int) -> bool:
    r, e = await vk_raw("groups.isMember", BOT_TOKEN, group_id=CLUB_ID, user_id=uid)
    if e or r is None:
        return False
    return bool(r.get("member") if isinstance(r, dict) else r)


async def handle_button(uid: int, peer: int, cmd: str, gid: int) -> None:
    if cmd == "noop":
        return
    if cmd == "connect":
        await vk_send(peer, HELP_CONNECT)
        return
    if cmd == "my":
        servers = await db.get_servers_by_owner(uid)
        if not servers:
            await vk_send(peer, "У вас пока нет подключённых сообществ.", kb_main())
            return
        for srv in servers:
            await vk_send(peer, f"⚙️ Сообщество: {srv['name']} (club{srv['group_id']})\n"
                                f"🌐 Сервер: {get_callback_endpoint()}", kb_server(srv))
        return
    if cmd == "stats_all":
        servers = await db.get_servers_by_owner(uid)
        if not servers:
            await vk_send(peer, "У вас пока нет подключённых сообществ.", kb_main())
            return
        for srv in servers:
            await vk_send(peer, await build_stats_text(srv))
        return
    if cmd in ("t_likes", "t_comments", "t_messages", "t_members", "stats", "off") and gid:
        srv = await db.get_server(gid)
        if not srv:
            await vk_send(peer, "❌ Сообщество не найдено. Возможно, оно было отключено.")
            return
        if srv["owner_id"] != uid and uid not in SUPER_ADMINS:
            await vk_send(peer, "⚠️ Управлять этим сообществом может только его владелец.")
            return
        if cmd == "stats":
            await vk_send(peer, await build_stats_text(srv))
            return
        if cmd == "off":
            if srv.get("community_token") and srv.get("api_server_id"):
                _, d_err = await vk_raw("groups.deleteCallbackServer", srv["community_token"],
                                        group_id=gid, server_id=srv["api_server_id"])
                if d_err:
                    logger.warning(f"deleteCallbackServer club{gid}: {d_err.get('error_code')}")
            await db.delete_server(gid, uid, force=(uid in SUPER_ADMINS))
            await vk_send(peer, f"🗑 Сообщество «{srv['name']}» отключено, Callback-сервер удалён из VK.")
            return
        field = {"t_likes": "notify_likes", "t_comments": "notify_comments",
                 "t_messages": "notify_messages", "t_members": "notify_members"}[cmd]
        new_val = 0 if srv[field] else 1
        await db.set_notify_flag(gid, field, new_val)
        srv = await db.get_server(gid)
        await vk_send(peer, f"⚙️ {srv['name']}: оповещение {'включено ✅' if new_val else 'выключено ❌'}",
                      kb_server(srv))
        return
    await vk_send(peer, "Неизвестная команда кнопки")


@bot.on.message()
async def on_message(message: Message):
    uid = message.from_id
    peer = message.peer_id
    text = (message.text or "").strip()
    lower = text.lower()

    # Нажатие текстовой кнопки: приходит message_new с payload
    raw_payload = getattr(message, "payload", None)
    if not raw_payload:
        try:
            raw_payload = message.get_payload_json()
        except Exception:
            raw_payload = None
    if raw_payload:
        try:
            payload = json.loads(raw_payload) if isinstance(raw_payload, str) else raw_payload
        except Exception:
            payload = {}
        if isinstance(payload, dict) and payload.get("cmd"):
            logger.info(f"Нажата кнопка от user {uid}: cmd={payload.get('cmd')}, gid={payload.get('gid')}")
            await handle_button(uid, peer, str(payload.get("cmd", "")), int(payload.get("gid") or 0))
            return

    if not text:
        return

    # Нормализация команды: срезаем случайные пробелы в первом слове («/ start» -> «/start»)
    tokens = text.split()
    head = tokens[0].lower().replace(" ", "") if tokens else ""

    if head in ("/start", "start", "начать"):
        if not await is_club_member(uid):
            await vk_send(peer, GATE.format(club_link=f"https://vk.ru/{CLUB_GROUP}"))
            return
        await vk_send(peer, WELCOME, kb_main())
        return

    if head in ("/помощь", "/help", "помощь"):
        await vk_send(peer, HELP_CONNECT, kb_main())
        return

    if head == "/подключить":
        if len(tokens) < 3:
            await vk_send(peer, HELP_CONNECT)
            return
        group_info = await resolve_group_info(tokens[1])
        if not group_info:
            await vk_send(peer, "❌ Не удалось распознать сообщество ВК. Проверьте ссылку.")
            return
        gid, gname = group_info
        arg = tokens[2].strip()

        existing = await db.get_server(gid)
        if existing and existing["owner_id"] != uid and uid not in SUPER_ADMINS:
            await vk_send(peer, "⚠️ Это сообщество уже подключено другим участником.")
            return

        if arg.lower().startswith("vk1"):
            await vk_send(peer, "⏳ Подключаю сообщество…")
            ok, msg, srv = await connect_community(gid, gname, uid, arg)
            await vk_send(peer, msg, kb_server(srv) if ok else None)
        else:
            # Ручной путь: короткий код подтверждения
            secret_key = secrets.token_hex(16)
            await db.add_or_update_server(gid, uid, gname, arg, secret_key)
            await db.set_confirmed(gid, 0)
            srv = await db.get_server(gid)
            await vk_send(peer, (
                f"✅ Сообщество «{gname}» (club{gid}) добавлено.\n"
                f"Теперь в настройках сообщества: Работа с API → Callback API → вставьте адрес\n"
                f"{get_callback_endpoint()}\nи нажмите «Подтвердить»."
            ), kb_server(srv))
        return

    if head == "/сюда":
        if uid not in SUPER_ADMINS:
            await vk_send(peer, "⛔ Команда доступна только супер-админам.")
            return
        await db.set_notify_peer_for_owner(uid, peer)
        await vk_send(peer, "✅ Уведомления ваших сообществ теперь приходят в этот чат.")
        return

    if head in ("/стата", "/stats"):
        servers = await db.get_servers_by_owner(uid)
        if not servers:
            await vk_send(peer, "У вас пока нет подключённых сообществ.", kb_main())
            return
        for srv in servers:
            await vk_send(peer, await build_stats_text(srv))
        return

    # Ключ со blank.html (Implicit Flow) — проверяем ДО распознавания ссылок на сообщества
    m_tok = re.search(r"access_token_(\d+)=([A-Za-z0-9_.~-]+)", text)
    if m_tok:
        logger.info(f"Получен ключ со blank.html от user {uid}: gid={m_tok.group(1)}")
        gid = int(m_tok.group(1))
        token = m_tok.group(2)

        existing = await db.get_server(gid)
        if existing and existing["owner_id"] != uid and uid not in SUPER_ADMINS:
            await vk_send(peer, "⚠️ Это сообщество уже подключено другим участником.")
            return

        r, _ = await vk_raw("groups.getById", BOT_TOKEN, group_id=gid, fields="members_count")
        gname = "club" + str(gid)
        try:
            gname = r["groups"][0]["name"]
        except Exception:
            pass

        await vk_send(peer, "⏳ Подключаю сообщество…")
        ok, msg, srv = await connect_community(gid, gname, uid, token)
        await vk_send(peer, msg, kb_server(srv) if ok else None)
        _pending.pop(uid, None)
        return

    # OAuth-адреса — не сообщения о сообществах, не пытаемся их распознать
    if "oauth.vk" in lower:
        await vk_send(peer, "Это адрес для браузера 🙂 Сначала откройте ссылку из сообщения бота, "
                            "нажмите «Разрешить», скопируйте адрес пустой страницы — и вот его пришлите мне.")
        return

    # Ссылка на сообщество -> кнопка «Подключить в 1 клик»
    if ("vk.com/" in lower or "vk.ru/" in lower) and not lower.startswith("/"):
        logger.info(f"Распознана ссылка от user {uid}: {text[:100]}")
        group_info = await resolve_group_info(text)
        if not group_info:
            await vk_send(peer, "❌ Не удалось распознать сообщество ВК. Проверьте ссылку.")
            return
        gid, gname = group_info
        existing = await db.get_server(gid)
        if existing and existing["owner_id"] != uid and uid not in SUPER_ADMINS:
            await vk_send(peer, "⚠️ Это сообщество уже подключено другим участником.")
            return
        _pending[uid] = {"gid": gid, "gname": gname, "ts": time.time()}
        members = "неизвестно"
        r, _ = await vk_raw("groups.getById", BOT_TOKEN, group_id=gid, fields="members_count")
        try:
            members = f"{r['groups'][0]['members_count']} подписчиков"
        except Exception:
            pass
        await vk_send(peer, (
            f"🔗 Сообщество найдено: «{gname}» (club{gid})\n"
            f"👥 {members}\n\n"
            "Нажмите кнопку ниже и подтвердите доступ в окне ВКонтакте — "
            "я сам настрою сервер и включу все уведомления за 2 секунды 👇"
        ), kb_connect(gid, gname))
        return


# ---------- Callback-кнопки (запасной путь) ----------

@bot.on.raw_event(GroupEventType.MESSAGE_EVENT, dataclass=MessageEvent)
async def on_callback(event: MessageEvent):
    try:
        payload = event.payload
        if isinstance(payload, str):
            payload = json.loads(payload or "{}")
        if not isinstance(payload, dict):
            return
        await handle_button(event.user_id, event.peer_id,
                            str(payload.get("cmd", "")), int(payload.get("gid") or 0))
    except Exception:
        logger.exception("Ошибка обработки callback-кнопки")


# ---------- Запуск ----------

async def resolve_club_id() -> None:
    global CLUB_ID
    r, e = await vk_raw("groups.getById", BOT_TOKEN, group_id=CLUB_GROUP)
    if e or not r or not (r.get("groups") or []):
        raise SystemExit(f"Не удалось определить клуб {CLUB_GROUP}: {e}")
    CLUB_ID = r["groups"][0]["id"]
    logger.info(f"Основной клуб для проверки доступа: {CLUB_GROUP} (id={CLUB_ID})")


async def cleanup_loop() -> None:
    while True:
        await asyncio.sleep(6 * 3600)
        try:
            await db.prune_events(7)
        except Exception:
            logger.exception("Ошибка фоновой чистки журнала")
        now = time.time()
        for uid in list(_pending):
            if now - _pending[uid]["ts"] > PENDING_TTL:
                _pending.pop(uid, None)


async def main() -> None:
    await db.init_db()
    await resolve_club_id()

    app = web.Application()
    app.router.add_post("/callback", handle_vk_callback)
    app.router.add_get("/oauth", oauth_callback)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    logger.info(f"HTTP-сервер Callback API запущен на порту {PORT}")

    asyncio.create_task(cleanup_loop())
    await bot.run_polling()


if __name__ == "__main__":
    asyncio.run(main())
