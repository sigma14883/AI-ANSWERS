import asyncio
import base64
import hashlib
import ipaddress
import logging
import os
import re
import socket
import sqlite3
import ssl
import time
import uuid
from collections import defaultdict
from html import escape
from urllib.parse import urlsplit

import aiohttp
from aiogram import Bot, Dispatcher, F
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import Command, CommandStart
from aiogram.types import (BufferedInputFile, BusinessConnection, CallbackQuery,
                           CopyTextButton, InlineKeyboardButton,
                           InlineKeyboardMarkup, Message)
from cryptography.fernet import Fernet, InvalidToken

BOT_TOKEN = os.environ["BOT_TOKEN"]
SECRET = os.environ["SECRET"]
DB_PATH = os.getenv("DB_PATH", "/data/bot.db")
CA_FILE = os.getenv("GIGACHAT_CA_FILE", "russian_root_ca.crt")
GIGA = "https://gigachat.devices.sberbank.ru/api/v1"

PREFIX = "🤖 Ответ ИИ:\n"
OWNER_MARK = "[лично владелец] "
CONTEXT = 12   # сколько сообщений видит модель
KEEP = 40      # сколько храним на чат
DELAY = 7
PROMPT_LIMIT = 2000
MODEL_NAMES = re.compile(r"giga[\s-]?chat|гига[\s-]?чат\w*", re.IGNORECASE)
SYSTEM_PROMPT = os.getenv(
    "SYSTEM_PROMPT",
    "Ты ИИ-автоответчик владельца аккаунта. Отвечай от первого лица, кратко и "
    "дружелюбно, с учётом переписки. Не выдумывай факты и не давай обещаний. "
    "Не выдавай себя за живого человека.",
)

# id: (название, адрес, модель по умолчанию)
PROVIDERS = {
    "gigachat": ("GigaChat", GIGA, "GigaChat"),
    "groq": ("Groq", "https://api.groq.com/openai/v1", "openai/gpt-oss-120b"),
    "openrouter": ("OpenRouter", "https://openrouter.ai/api/v1", ""),
    "deepseek": ("DeepSeek", "https://api.deepseek.com/v1", "deepseek-flash"),
    "openai": ("OpenAI", "https://api.openai.com/v1", ""),
    "custom": ("Свой адрес", "", ""),
}

fernet = Fernet(base64.urlsafe_b64encode(hashlib.sha256(SECRET.encode()).digest()))
os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
db = sqlite3.connect(DB_PATH)
db.execute("CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, "
           "api_key BLOB, enabled INTEGER DEFAULT 1, connected INTEGER DEFAULT 0)")
columns = [c[1] for c in db.execute("PRAGMA table_info(users)")]
for column in ("prompt", "provider", "base_url", "model"):
    if column not in columns:
        db.execute(f"ALTER TABLE users ADD COLUMN {column} TEXT")
db.execute("CREATE TABLE IF NOT EXISTS messages (n INTEGER PRIMARY KEY AUTOINCREMENT, "
           "owner INTEGER, chat INTEGER, role TEXT, text BLOB)")
db.execute("CREATE TABLE IF NOT EXISTS muted (owner INTEGER, chat INTEGER, "
           "PRIMARY KEY (owner, chat))")
db.commit()

dp = Dispatcher()
pending: dict[tuple, asyncio.Task] = {}
locks = defaultdict(asyncio.Lock)
tokens: dict[int, tuple] = {}
state: dict[int, dict] = {}  # пошаговая настройка


class BotError(Exception):
    """Понятная пользователю ошибка."""


# ---------- база ----------
def set_field(uid, field, value):
    assert field in ("api_key", "enabled", "connected", "prompt",
                     "provider", "base_url", "model")
    with db:
        db.execute("INSERT OR IGNORE INTO users (id) VALUES (?)", (uid,))
        db.execute(f"UPDATE users SET {field}=? WHERE id=?", (value, uid))


def get_user(uid) -> dict:
    row = db.execute("SELECT api_key, enabled, connected, prompt, provider, base_url, "
                     "model FROM users WHERE id=?", (uid,)).fetchone()
    row = row or (None, 1, 0, None, None, None, None)
    key = None
    if row[0]:
        try:
            key = fernet.decrypt(row[0]).decode()
        except InvalidToken:
            logging.warning("Ключ не расшифрован: изменился SECRET?")
    provider = row[4] or "gigachat"
    return {"key": key, "enabled": bool(row[1]), "connected": bool(row[2]),
            "prompt": row[3] or SYSTEM_PROMPT, "provider": provider,
            "base_url": row[5] or PROVIDERS[provider][1],
            "model": row[6] or PROVIDERS[provider][2]}


def remember(owner, chat, role, text):
    with db:
        db.execute("INSERT INTO messages (owner, chat, role, text) VALUES (?,?,?,?)",
                   (owner, chat, role, fernet.encrypt(text[:4000].encode())))
        db.execute("DELETE FROM messages WHERE owner=? AND chat=? AND n NOT IN "
                   "(SELECT n FROM messages WHERE owner=? AND chat=? "
                   "ORDER BY n DESC LIMIT ?)", (owner, chat, owner, chat, KEEP))


def history(owner, chat, limit=CONTEXT) -> list:
    rows = db.execute("SELECT role, text FROM messages WHERE owner=? AND chat=? "
                      "ORDER BY n DESC LIMIT ?", (owner, chat, limit)).fetchall()
    result = []
    for role, blob in reversed(rows):
        try:
            text = fernet.decrypt(blob).decode()
        except InvalidToken:
            continue
        # подряд идущие сообщения одной стороны склеиваем
        if result and result[-1]["role"] == role:
            result[-1]["content"] += "\n" + text
        else:
            result.append({"role": role, "content": text})
    return result


def forget(owner, chat):
    with db:
        db.execute("DELETE FROM messages WHERE owner=? AND chat=?", (owner, chat))


def is_muted(owner, chat) -> bool:
    return bool(db.execute("SELECT 1 FROM muted WHERE owner=? AND chat=?",
                           (owner, chat)).fetchone())


def mute(owner, chat, value: bool):
    with db:
        if value:
            db.execute("INSERT OR IGNORE INTO muted VALUES (?,?)", (owner, chat))
        else:
            db.execute("DELETE FROM muted WHERE owner=? AND chat=?", (owner, chat))


# ---------- нейросети ----------
async def check_url(url: str):
    """Только https и только внешние адреса: защита сервера от чужих ссылок."""
    parts = urlsplit(url)
    if parts.scheme != "https" or not parts.hostname:
        raise BotError("Нужен адрес, начинающийся с https://")
    try:
        infos = await asyncio.get_running_loop().getaddrinfo(
            parts.hostname, parts.port or 443, type=socket.SOCK_STREAM)
    except OSError:
        raise BotError("Адрес не найден")
    if any(not ipaddress.ip_address(i[4][0]).is_global for i in infos):
        raise BotError("Внутренние адреса запрещены")


def giga_ssl():
    ctx = ssl.create_default_context()
    ctx.load_verify_locations(CA_FILE)
    return ctx


async def fail(r):
    if r.status >= 300:
        body = (await r.text())[:200]
        raise BotError(f"Ошибка провайдера: HTTP {r.status}. {body}")


async def giga_token(session, uid, key) -> str:
    value, expires, used = tokens.get(uid, ("", 0, ""))
    if used == key and time.time() < expires - 60:
        return value
    async with session.post(
        "https://ngw.devices.sberbank.ru:9443/api/v2/oauth",
        headers={"Authorization": f"Basic {key}", "RqUID": str(uuid.uuid4())},
        data={"scope": "GIGACHAT_API_PERS"}, ssl=giga_ssl(),
    ) as r:
        await fail(r)
        data = await r.json(content_type=None)
    tokens[uid] = (data["access_token"], data["expires_at"] / 1000, key)
    return data["access_token"]


async def auth(session, uid, user):
    """(заголовки, настройка SSL) для провайдера пользователя."""
    if user["provider"] == "gigachat":
        token = await giga_token(session, uid, user["key"])
        return {"Authorization": f"Bearer {token}"}, giga_ssl()
    await check_url(user["base_url"])
    return {"Authorization": f"Bearer {user['key']}"}, True


async def complete(uid, user, messages, **extra) -> str:
    timeout = aiohttp.ClientTimeout(total=120)
    async with locks[uid], aiohttp.ClientSession(timeout=timeout) as session:
        headers, ssl_ctx = await auth(session, uid, user)
        async with session.post(
            user["base_url"].rstrip("/") + "/chat/completions", headers=headers,
            json={"model": user["model"], "messages": messages, **extra},
            ssl=ssl_ctx, allow_redirects=False,
        ) as r:
            await fail(r)
            data = await r.json(content_type=None)
    try:
        answer = (data["choices"][0]["message"]["content"] or "").strip()
    except (KeyError, IndexError, TypeError):
        raise BotError("Провайдер прислал непонятный ответ. Проверьте адрес и модель.")
    if not answer:
        raise BotError("Модель прислала пустой ответ")
    return answer


async def draw(uid, user, prompt) -> bytes:
    """Картинка через встроенную функцию GigaChat или /images/generations."""
    timeout = aiohttp.ClientTimeout(total=180)
    async with locks[uid], aiohttp.ClientSession(timeout=timeout) as session:
        headers, ssl_ctx = await auth(session, uid, user)
        base = user["base_url"].rstrip("/")
        if user["provider"] == "gigachat":
            async with session.post(
                base + "/chat/completions", headers=headers, ssl=ssl_ctx,
                json={"model": user["model"], "function_call": "auto",
                      "messages": [{"role": "user", "content": "Нарисуй: " + prompt}]},
            ) as r:
                await fail(r)
                data = await r.json(content_type=None)
            content = data["choices"][0]["message"]["content"]
            found = re.search(r'<img src="([^"]+)"', content)
            if not found:
                raise BotError("Картинка не получилась. Попробуйте другое описание.")
            async with session.get(f"{base}/files/{found[1]}/content",
                                   headers=headers, ssl=ssl_ctx) as r:
                await fail(r)
                return await r.read()
        image_model = os.getenv("IMAGE_MODEL", "")
        body = {"prompt": prompt, **({"model": image_model} if image_model else {})}
        async with session.post(base + "/images/generations", headers=headers,
                                json=body, allow_redirects=False) as r:
            if r.status in (400, 404, 405):
                raise BotError("Этот провайдер не умеет рисовать. Подключите GigaChat.")
            await fail(r)
            item = (await r.json(content_type=None))["data"][0]
        if item.get("b64_json"):
            return base64.b64decode(item["b64_json"])
        await check_url(item["url"])
        async with session.get(item["url"], allow_redirects=False) as r:
            await fail(r)
            return await r.read()


def error_text(e) -> str:
    if isinstance(e, BotError):
        return str(e)
    logging.error("Ошибка: %s", type(e).__name__)
    return "Не получилось связаться с нейросетью. Попробуйте позже."


# ---------- интерфейс ----------
def btn(text, data):
    return InlineKeyboardButton(text=text, callback_data=data)


def kb(*rows):
    return InlineKeyboardMarkup(inline_keyboard=[list(r) for r in rows])


HELP = (
    "<b>Команды в любом подключённом чате</b>\n"
    "<code>.q вопрос</code>: спросить ИИ, ответ уйдёт в чат\n"
    "<code>.gen описание</code>: нарисовать картинку в чат\n"
    "<code>.tr язык текст</code>: перевести и отправить\n"
    "<code>.sum</code>: пересказ переписки (только вам)\n"
    "<code>.off</code> / <code>.on</code>: автоответ в этом чате\n"
    "<code>.clear</code>: забыть историю этого чата\n"
    "<code>.help</code>: эта справка\n\n"
    "Здесь, в боте, работают <code>.q</code> и <code>.gen</code>, а настройки в /menu."
)
WELCOME = (
    "👋 <b>ИИ-автоответчик</b>\n\n"
    "Отвечаю на личные сообщения с учётом переписки, ответы помечены «🤖 Ответ ИИ».\n\n"
    "<b>Шаг 1 из 2.</b> Подключите нейросеть.\n"
    "🔒 Ключ и история хранятся зашифрованными. Сообщения чатов передаются "
    "выбранному вами провайдеру."
)
SETUP_BUTTON = [btn("🔑 Подключить нейросеть", "providers")]


def providers_kb():
    return kb(*[[btn(name, "p:" + pid)] for pid, (name, _, _) in PROVIDERS.items()],
              [btn("Отмена", "menu")])


def menu(uid):
    u = get_user(uid)
    text = ("⚙️ <b>Управление</b>\n\n"
            f"Нейросеть: {escape(PROVIDERS[u['provider']][0])} "
            f"<code>{escape(u['model'])}</code>\n"
            f"Ключ: {'✅' if u['key'] else '❌'}  "
            f"Подключение: {'✅' if u['connected'] else '❌'}\n"
            f"Автоответы: {'🟢 включены' if u['enabled'] else '🔴 выключены'}")
    markup = kb(
        [btn("⏸ Выключить" if u["enabled"] else "▶️ Включить", "toggle")],
        [btn("🧠 Сменить нейросеть", "providers"), btn("🗑 Удалить ключ", "delkey")],
        [btn("📝 Системный промпт", "prompt")],
        [btn("📖 Подключение", "guide"), btn("❓ Команды", "help")],
    )
    return text, markup


async def guide(bot: Bot):
    name = "@" + (await bot.me()).username
    text = ("✅ <b>Нейросеть подключена</b>\n\n<b>Шаг 2 из 2</b>\n"
            "1️⃣ Скопируйте имя бота\n"
            "2️⃣ Настройки Telegram → <b>Автоматизация чатов</b>\n"
            f"3️⃣ Вставьте <code>{escape(name)}</code>\n"
            "4️⃣ Выберите чаты и исключения\n"
            "5️⃣ Разрешите <b>отвечать на сообщения</b>\n"
            "6️⃣ Нажмите «Проверить»\n\n"
            "Чтобы бот стирал ваши команды из чата, можно разрешить и удаление "
            "сообщений. Это необязательно: право широкое.")
    markup = kb(
        [InlineKeyboardButton(text="📋 Скопировать имя бота",
                              copy_text=CopyTextButton(text=name))],
        [btn("🔄 Проверить подключение", "check")],
        [btn("⚙️ Управление", "menu")])
    return text, markup


def prompt_view(uid):
    text = ("📝 <b>Системный промпт</b>\n\n<blockquote expandable>"
            f"{escape(get_user(uid)['prompt'][:PROMPT_LIMIT])}</blockquote>")
    return text, kb([btn("✏️ Изменить", "editprompt")],
                    [btn("♻️ Стандартный", "resetprompt")],
                    [btn("⬅️ Назад", "menu")])


async def show(call: CallbackQuery, text, markup=None):
    try:
        await call.message.edit_text(text, reply_markup=markup, parse_mode="HTML")
    except TelegramBadRequest as e:
        if "not modified" not in str(e):
            raise


@dp.message(CommandStart(), F.chat.type == "private")
@dp.message(Command("menu"), F.chat.type == "private")
async def start(message: Message, bot: Bot):
    uid = message.from_user.id
    state.pop(uid, None)
    u = get_user(uid)
    if not u["key"]:
        text, markup = WELCOME, kb(SETUP_BUTTON)
    elif not u["connected"]:
        text, markup = await guide(bot)
    else:
        text, markup = menu(uid)
    await message.answer(text, reply_markup=markup, parse_mode="HTML")


@dp.message(Command("help"), F.chat.type == "private")
async def help_command(message: Message):
    await message.answer(HELP, parse_mode="HTML")


@dp.callback_query()
async def buttons(call: CallbackQuery, bot: Bot):
    uid, action = call.from_user.id, call.data
    state.pop(uid, None)
    u = get_user(uid)
    if action == "providers":
        await show(call, "🧠 <b>Выберите провайдера</b>", providers_kb())
    elif action.startswith("p:") and action[2:] in PROVIDERS:
        pid = action[2:]
        _, url, model = PROVIDERS[pid]
        step = "url" if pid == "custom" else "key"
        state[uid] = {"step": step, "provider": pid, "base_url": url, "model": model}
        await call.message.answer(
            "🌐 Отправьте адрес API, совместимого с OpenAI (https://.../v1)."
            if step == "url" else "🔑 Отправьте API-ключ следующим сообщением.",
            reply_markup=kb([btn("Отмена", "menu")]))
    elif action == "delkey":
        set_field(uid, "api_key", None)
        tokens.pop(uid, None)
        await show(call, "🗑 Ключ удалён.", kb(SETUP_BUTTON))
    elif action == "help":
        await show(call, HELP, kb([btn("⬅️ Назад", "menu")]))
    elif action == "prompt":
        await show(call, *prompt_view(uid))
    elif action == "editprompt":
        state[uid] = {"step": "prompt"}
        await call.message.answer(f"✏️ Отправьте новый промпт (до {PROMPT_LIMIT} символов).",
                                  reply_markup=kb([btn("Отмена", "prompt")]))
    elif action == "resetprompt":
        set_field(uid, "prompt", None)
        await show(call, *prompt_view(uid))
    elif not u["key"]:
        await show(call, WELCOME, kb(SETUP_BUTTON))
    elif action == "check":
        if not u["connected"]:
            await call.answer("Пока не вижу подключения. Проверьте шаги.", show_alert=True)
            return
        await show(call, "🎉 <b>Всё готово!</b>\n\n" + HELP,
                   kb([btn("⚙️ Управление", "menu")]))
    elif action == "guide":
        await show(call, *await guide(bot))
    else:
        if action == "toggle":
            set_field(uid, "enabled", int(not u["enabled"]))
        await show(call, *menu(uid))
    await call.answer()


async def finish_setup(message: Message, bot: Bot, data: dict):
    uid = message.from_user.id
    user = {k: data[k] for k in ("provider", "base_url", "model", "key")}
    note = await message.answer("⏳ Проверяю...")
    try:
        await complete(uid, user, [{"role": "user", "content": "Ответь словом: ок"}])
    except Exception as e:
        await note.edit_text("❌ " + error_text(e) + "\nНачните заново: /menu",
                             parse_mode=None)
        state.pop(uid, None)
        return
    state.pop(uid, None)
    set_field(uid, "api_key", fernet.encrypt(user["key"].encode()))
    for field in ("provider", "base_url", "model"):
        set_field(uid, field, user[field])
    u = get_user(uid)
    text, markup = menu(uid) if u["connected"] else await guide(bot)
    await note.edit_text(text, reply_markup=markup, parse_mode="HTML")


async def setup_step(message: Message, bot: Bot, data: dict):
    uid = message.from_user.id
    value = message.text.strip()
    step = data["step"]
    if step == "prompt":
        if len(value) > PROMPT_LIMIT:
            await message.answer(f"Слишком длинно: {len(value)} из {PROMPT_LIMIT}.")
            return
        state.pop(uid, None)
        set_field(uid, "prompt", value)
        text, markup = prompt_view(uid)
        await message.answer(text, reply_markup=markup, parse_mode="HTML")
    elif step == "url":
        try:
            await check_url(value)
        except BotError as e:
            await message.answer(str(e))
            return
        data.update(base_url=value.rstrip("/"), step="key")
        await message.answer("🔑 Теперь отправьте API-ключ (если не нужен, напишите none).")
    elif step == "key":
        try:
            await message.delete()
        except TelegramBadRequest:
            await message.answer("Не смог удалить ключ, удалите сообщение сами.")
        data["key"] = value
        if data["provider"] == "gigachat":
            await finish_setup(message, bot, data)
            return
        data["step"] = "model"
        hint = (f" или <code>-</code>, чтобы взять <code>{escape(data['model'])}</code>"
                if data["model"] else "")
        await message.answer(f"Напишите название модели{hint}.", parse_mode="HTML")
    elif step == "model":
        if value == "-" and not data["model"]:
            await message.answer("Для этого провайдера нужно название модели.")
            return
        if value != "-":
            data["model"] = value
        await finish_setup(message, bot, data)


# ---------- команды с точкой ----------
def parse_command(text):
    found = re.match(r"^\.(gen|q|tr|sum|off|on|clear|help)(?:\s+(.*))?$",
                     text or "", re.DOTALL | re.IGNORECASE)
    return (found[1].lower(), (found[2] or "").strip()) if found else None


def chunks(text, size=3900):
    return [text[i:i + size] for i in range(0, len(text), size)]


async def run_command(bot: Bot, owner: int, chat: int, private_to: int,
                      name: str, arg: str, connection: str | None):
    """connection=None: команда вызвана в чате с самим ботом."""
    async def tell(text, **kwargs):
        await bot.send_message(private_to, text, **kwargs)

    async def post(text):
        for part in chunks(PREFIX + text):
            await bot.send_message(chat, part, business_connection_id=connection,                                   parse_mode=None)

    try:
        if name == "help":
            return await tell(HELP, parse_mode="HTML")
        if name in ("on", "off"):
            mute(owner, chat, name == "off")
            return await tell("🔇 Автоответ в этом чате выключен" if name == "off"
                              else "🔊 Автоответ в этом чате включён")
        if name == "clear":
            forget(owner, chat)
            return await tell("🧹 История чата забыта")
        user = get_user(owner)
        if not user["key"]:
            return await tell("Сначала подключите нейросеть: /menu")
        if name in ("q", "gen", "tr") and not arg:
            return await tell(f"Добавьте текст после .{name}")
        if name == "gen":
            image = await draw(owner, user, arg[:1000])
            await bot.send_photo(chat, BufferedInputFile(image, "image.jpg"),
                                 caption="🤖 Сгенерировано ИИ",
                                 business_connection_id=connection)
            remember(owner, chat, "assistant", f"(отправлена картинка: {arg[:200]})")
        elif name == "q":
            past = history(owner, chat)
            answer = await complete(owner, user, [
                {"role": "system", "content": "Ты полезный ИИ-помощник. Отвечай по "
                 "существу на языке вопроса. Переписка дана как контекст."},
                *past, {"role": "user", "content": arg}])
            await post(answer.replace(OWNER_MARK, ""))
            remember(owner, chat, "assistant", f"(вопрос: {arg})\n{answer}")
        elif name == "tr":
            language, _, text = arg.partition(" ")
            if not text:
                return await tell("Пример: .tr английский привет, как дела?")
            answer = await complete(owner, user, [{"role": "user", "content":
                f"Переведи на {language}. Верни только перевод:\n{text}"}])
            await post(answer)
            remember(owner, chat, "assistant", answer)
        elif name == "sum":
            past = history(owner, chat, KEEP)
            if not past:
                return await tell("История этого чата пока пустая")
            dialog = "\n".join(
                f"{'Собеседник' if m['role'] == 'user' else 'Я'}: {m['content']}"
                for m in past)
            answer = await complete(owner, user, [{"role": "user", "content":
                "Кратко перескажи переписку и отметь, что ждёт моего ответа:\n" + dialog}])
            for part in chunks("📋 " + answer):
                await tell(part, parse_mode=None)
    except Exception as e:
        await tell("❌ " + error_text(e), parse_mode=None)


@dp.message(F.chat.type == "private", F.text)
async def private_text(message: Message, bot: Bot):
    uid = message.from_user.id
    if data := state.get(uid):
        await setup_step(message, bot, data)
    elif (command := parse_command(message.text)) and command[0] in ("q", "gen", "help"):
        await run_command(bot, uid, message.chat.id, uid, *command, None)
    else:
        await message.answer("Меню: /menu, команды: /help")


# ---------- бизнес-сообщения ----------
def can_reply(conn: BusinessConnection) -> bool:
    return bool(conn.is_enabled and conn.rights and conn.rights.can_reply)


@dp.business_connection()
async def on_connection(conn: BusinessConnection, bot: Bot):
    ok = can_reply(conn)
    set_field(conn.user.id, "connected", int(ok))
    try:
        await bot.send_message(
            conn.user_chat_id,
            "🎉 Бот подключён! Команды: /help" if ok else
            "⚠️ Бот отключён или ему не разрешено отвечать.")
    except Exception:
        logging.info("Не удалось уведомить пользователя")


async def reply_later(message: Message, owner: int):
    await asyncio.sleep(DELAY)
    chat = message.chat.id
    user = get_user(owner)
    if not user["key"] or not user["enabled"] or is_muted(owner, chat):
        return
    system = (user["prompt"] + f"\nСообщения с пометкой «{OWNER_MARK.strip()}» владелец "
              "написал сам. Учитывай их, но пометку никогда не пиши. Если собеседник "
              "прислал несколько сообщений подряд, ответь на все одним.")
    try:
        extra = {"max_tokens": 1500} if user["provider"] == "gigachat" else {}
        answer = await complete(owner, user, [
            {"role": "system", "content": system}, *history(owner, chat)], **extra)
        answer = answer.replace(OWNER_MARK.strip(), "").strip()
        if user["provider"] == "gigachat":
            answer = MODEL_NAMES.sub("ИИ-помощник", answer)
        for part in chunks(PREFIX + answer):
            await message.answer(part, parse_mode=None)
        remember(owner, chat, "assistant", answer)
    except Exception as e:
        logging.error("Не удалось ответить: %s", error_text(e)[:60])


@dp.business_message()
async def on_business_message(message: Message, bot: Bot):
    if message.sender_business_bot:
        return
    conn = await bot.get_business_connection(message.business_connection_id)
    owner, chat = conn.user.id, message.chat.id
    set_field(owner, "connected", int(can_reply(conn)))
    mine = message.from_user.id == owner
    text = message.text or message.caption
    key = (owner, chat)

    command = parse_command(text) if mine else None
    if command:
        if command[0] in ("q", "gen", "tr") and (task := pending.pop(key, None)):
            task.cancel()
        try:  # сработает, только если выдано право на удаление
            await bot.delete_business_messages(conn.id, [message.message_id])
        except Exception:
            pass
        if can_reply(conn):
            await run_command(bot, owner, chat, conn.user_chat_id, *command, conn.id)
        return

    if task := pending.pop(key, None):
        task.cancel()
    if not get_user(owner)["key"] or not text:
        return
    remember(owner, chat, "assistant" if mine else "user",
             OWNER_MARK + text if mine else text)
    if (not mine and can_reply(conn) and not message.from_user.is_bot
            and not text.startswith(PREFIX.strip())):
        pending[key] = asyncio.create_task(reply_later(message, owner))


async def main():
    logging.basicConfig(level=logging.INFO)
    await dp.start_polling(Bot(BOT_TOKEN))


if __name__ == "__main__":
    asyncio.run(main())

      