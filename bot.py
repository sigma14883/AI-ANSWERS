import asyncio
import base64
import hashlib
import logging
import os
import sqlite3
import ssl
import time
import uuid
from collections import defaultdict, deque
from html import escape

import aiohttp
from aiogram import Bot, Dispatcher, F
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import Command, CommandStart
from aiogram.types import (BusinessConnection, CallbackQuery, CopyTextButton,
                           InlineKeyboardButton, InlineKeyboardMarkup, Message)
from cryptography.fernet import Fernet, InvalidToken

BOT_TOKEN = os.environ["BOT_TOKEN"]
SECRET = os.environ["SECRET"]  # длинная случайная строка, не менять после запуска
DB_PATH = os.getenv("DB_PATH", "/data/bot.db")
CA_FILE = os.getenv("GIGACHAT_CA_FILE")
CA_CERT = os.getenv("GIGACHAT_CA_CERT")
MODEL = os.getenv("LLM_MODEL", "GigaChat")

PREFIX = "🤖 Ответ ИИ:\n"
HISTORY_SIZE = 10
DELAY = 7
PROMPT_LIMIT = 2000
SYSTEM_PROMPT = os.getenv(
    "SYSTEM_PROMPT",
    "Ты автоответчик владельца аккаунта. Отвечай кратко, вежливо, по-русски, "
    "с учётом переписки. Не выдумывай факты о владельце, не давай обещаний и "
    "не назначай встречи от его имени. Если нужен его ответ, скажи, что он "
    "ответит позже.",
)

fernet = Fernet(base64.urlsafe_b64encode(hashlib.sha256(SECRET.encode()).digest()))
os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
db = sqlite3.connect(DB_PATH)
db.execute("CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, "
           "api_key BLOB, enabled INTEGER DEFAULT 1, connected INTEGER DEFAULT 0)")
if "prompt" not in [c[1] for c in db.execute("PRAGMA table_info(users)")]:
    db.execute("ALTER TABLE users ADD COLUMN prompt TEXT")
db.commit()

dp = Dispatcher()
history = defaultdict(lambda: deque(maxlen=HISTORY_SIZE))  # (owner, chat)
pending: dict[tuple, asyncio.Task] = {}
locks = defaultdict(asyncio.Lock)  # один запрос за раз на каждый ключ
tokens: dict[int, tuple] = {}
waiting_key: set[int] = set()
waiting_prompt: set[int] = set()


# ---------- база ----------
def set_field(user_id: int, field: str, value):
    assert field in ("api_key", "enabled", "connected", "prompt")
    with db:
        db.execute("INSERT OR IGNORE INTO users (id) VALUES (?)", (user_id,))
        db.execute(f"UPDATE users SET {field}=? WHERE id=?", (value, user_id))


def get_user(user_id: int):
    """(ключ или None, включён, подключён)"""
    row = db.execute("SELECT api_key, enabled, connected FROM users WHERE id=?",
                     (user_id,)).fetchone()
    if not row:
        return None, True, False
    key = None
    if row[0]:
        try:
            key = fernet.decrypt(row[0]).decode()
        except InvalidToken:
            logging.warning("Ключ не расшифрован: изменился SECRET?")
    return key, bool(row[1]), bool(row[2])


def get_prompt(user_id: int) -> str:
    row = db.execute("SELECT prompt FROM users WHERE id=?", (user_id,)).fetchone()
    return (row and row[0]) or SYSTEM_PROMPT


# ---------- GigaChat ----------
def giga_ssl():
    ctx = ssl.create_default_context()
    if CA_FILE:
        ctx.load_verify_locations(CA_FILE)
    if CA_CERT:
        ctx.load_verify_locations(cadata=CA_CERT)
    return ctx


async def get_token(session, user_id: int, key: str) -> str:
    value, expires = tokens.get(user_id, ("", 0))
    if time.time() < expires - 60:
        return value
    async with session.post(
        "https://ngw.devices.sberbank.ru:9443/api/v2/oauth",
        headers={"Authorization": f"Basic {key}", "RqUID": str(uuid.uuid4())},
        data={"scope": "GIGACHAT_API_PERS"},
        ssl=giga_ssl(),
    ) as r:
        r.raise_for_status()
        data = await r.json(content_type=None)
    tokens[user_id] = (data["access_token"], data["expires_at"] / 1000)
    return data["access_token"]


async def ask_llm(user_id: int, key: str, messages: list) -> str:
    timeout = aiohttp.ClientTimeout(total=90)
    async with locks[user_id], aiohttp.ClientSession(timeout=timeout) as session:
        token = await get_token(session, user_id, key)
        async with session.post(
            "https://gigachat.devices.sberbank.ru/api/v1/chat/completions",
            headers={"Authorization": f"Bearer {token}"},
            json={"model": MODEL, "messages": messages, "max_tokens": 500},
            ssl=giga_ssl(),
        ) as r:
            r.raise_for_status()
            data = await r.json(content_type=None)
    return data["choices"][0]["message"]["content"].strip()


# ---------- интерфейс ----------
def btn(text, data):
    return InlineKeyboardButton(text=text, callback_data=data)


def kb(*rows):
    return InlineKeyboardMarkup(inline_keyboard=[list(r) for r in rows])


WELCOME = (
    "👋 <b>ИИ-автоответчик</b>\n\n"
    "Отвечаю на ваши личные сообщения с учётом переписки. "
    "Каждый ответ помечен «🤖 Ответ ИИ».\n\n"
    "<b>Шаг 1 из 2.</b> Добавьте свой ключ GigaChat.\n\n"
    "<blockquote>Где взять: developers.sber.ru/studio → вход по Сбер ID → "
    "проект GigaChat API → Authorization Key</blockquote>\n"
    "🔒 Ключ хранится в зашифрованном виде, сообщение с ним я удалю. "
    "Сообщения ваших чатов передаются в GigaChat."
)


async def guide(bot: Bot):
    name = "@" + (await bot.me()).username
    text = (
        "✅ <b>Ключ принят</b>\n\n"
        "<b>Шаг 2 из 2. Подключите меня</b>\n\n"
        f"1️⃣ Нажмите «Скопировать имя бота»\n"
        "2️⃣ Откройте Настройки Telegram → <b>Автоматизация чатов</b>\n"
        f"3️⃣ Вставьте <code>{escape(name)}</code>\n"
        "4️⃣ Выберите доступные чаты и исключения\n"
        "5️⃣ Разрешите <b>отвечать на сообщения</b>\n"
        "6️⃣ Вернитесь и нажмите «Проверить»"
    )
    markup = kb(
        [InlineKeyboardButton(text="📋 Скопировать имя бота",
                              copy_text=CopyTextButton(text=name))],
        [btn("🔄 Проверить подключение", "check")],
        [btn("⚙️ Управление", "menu")],
    )
    return text, markup


def menu(user_id: int):
    key, enabled, connected = get_user(user_id)
    text = ("⚙️ <b>Управление</b>\n\n"
            f"Ключ: {'✅ добавлен' if key else '❌ нет'}\n"
            f"Подключение: {'✅ есть' if connected else '❌ нет'}\n"
            f"Автоответы: {'🟢 включены' if enabled else '🔴 выключены'}")
    markup = kb(
        [btn("⏸ Выключить" if enabled else "▶️ Включить", "toggle")],
        [btn("🔑 Сменить ключ", "addkey"), btn("🗑 Удалить ключ", "delkey")],
        [btn("📝 Системный промпт", "prompt")],
        [btn("📖 Инструкция", "guide")],
    )
    return text, markup


def prompt_view(user_id: int):
    current = get_prompt(user_id)
    text = ("📝 <b>Системный промпт</b>\n"
            "Он задаёт стиль и правила ответов.\n\n"
            f"<blockquote expandable>{escape(current[:PROMPT_LIMIT])}</blockquote>")
    markup = kb(
        [btn("✏️ Изменить", "editprompt")],
        [btn("♻️ Вернуть стандартный", "resetprompt")],
        [btn("⬅️ Назад", "menu")],
    )
    return text, markup


async def show(call: CallbackQuery, text: str, markup=None):
    try:
        await call.message.edit_text(text, reply_markup=markup, parse_mode="HTML")
    except TelegramBadRequest as e:
        if "not modified" not in str(e):
            raise


@dp.message(CommandStart(), F.chat.type == "private")
@dp.message(Command("menu"), F.chat.type == "private")
async def start(message: Message, bot: Bot):
    uid = message.from_user.id
    waiting_key.discard(uid)
    waiting_prompt.discard(uid)
    key, _, connected = get_user(uid)
    if not key:
        text, markup = WELCOME, kb([btn("🔑 Добавить API-ключ", "addkey")])
    elif not connected:
        text, markup = await guide(bot)
    else:
        text, markup = menu(uid)
    await message.answer(text, reply_markup=markup, parse_mode="HTML")


@dp.callback_query()
async def buttons(call: CallbackQuery, bot: Bot):
    uid = call.from_user.id
    key, enabled, connected = get_user(uid)
    action = call.data
    if action != "editprompt":
        waiting_prompt.discard(uid)
    if action != "addkey":
        waiting_key.discard(uid)
    if action == "addkey":
        waiting_key.add(uid)
        await call.message.answer(
            "🔑 Отправьте Authorization Key следующим сообщением.",
            reply_markup=kb([btn("Отмена", "cancel")]))
    elif action == "cancel":
        await show(call, "Отменено. Чтобы начать заново: /start")
    elif action == "delkey":
        set_field(uid, "api_key", None)
        tokens.pop(uid, None)
        await show(call, "🗑 Ключ удалён.", kb([btn("🔑 Добавить API-ключ", "addkey")]))
    elif not key:
        await show(call, WELCOME, kb([btn("🔑 Добавить API-ключ", "addkey")]))
    elif action == "prompt":
        await show(call, *prompt_view(uid))
    elif action == "editprompt":
        waiting_prompt.add(uid)
        await call.message.answer(
            f"✏️ Отправьте новый промпт одним сообщением (до {PROMPT_LIMIT} символов).",
            reply_markup=kb([btn("Отмена", "prompt")]))
    elif action == "resetprompt":
        set_field(uid, "prompt", None)
        await show(call, *prompt_view(uid))
    elif action == "check":
        if connected:
            await show(call, "🎉 <b>Всё готово!</b> Напишите себе со второго аккаунта.",
                       kb([btn("⚙️ Управление", "menu")]))
        else:
            await call.answer("Пока не вижу подключения. Проверьте шаги и разрешение отвечать.",
                              show_alert=True)
            return
    elif action == "guide":
        await show(call, *await guide(bot))
    else:
        if action == "toggle":
            set_field(uid, "enabled", int(not enabled))
        await show(call, *menu(uid))
    await call.answer()


@dp.message(F.chat.type == "private", F.text)
async def receive_key(message: Message, bot: Bot):
    uid = message.from_user.id
    if uid in waiting_prompt:
        prompt = message.text.strip()
        if len(prompt) > PROMPT_LIMIT:
            await message.answer(f"Слишком длинно: {len(prompt)} из {PROMPT_LIMIT}. Сократите.")
            return
        waiting_prompt.discard(uid)
        set_field(uid, "prompt", prompt)
        text, markup = prompt_view(uid)
        await message.answer("✅ Сохранено\n\n" + text, reply_markup=markup, parse_mode="HTML")
        return
    if uid not in waiting_key:
        await message.answer("Нажмите /start")
        return
    key = message.text.strip()
    try:
        await message.delete()
    except TelegramBadRequest:
        await message.answer("Не смог удалить сообщение с ключом, удалите его сами.")
    try:
        tokens.pop(uid, None)
        timeout = aiohttp.ClientTimeout(total=30)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            await get_token(session, uid, key)
    except aiohttp.ClientResponseError as e:
        logging.warning("Проверка ключа: HTTP %s", e.status)
        await message.answer("❌ Сбер не принял ключ. Проверьте и отправьте ещё раз.")
        return
    except Exception as e:
        logging.warning("Проверка ключа: %s", type(e).__name__)
        await message.answer("⚠️ Не удалось связаться со Сбером. Попробуйте позже.")
        return
    waiting_key.discard(uid)
    set_field(uid, "api_key", fernet.encrypt(key.encode()))
    text, markup = await guide(bot)
    await message.answer(text, reply_markup=markup, parse_mode="HTML")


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
            "🎉 Бот подключён!" if ok else
            "⚠️ Бот отключён или ему не разрешено отвечать на сообщения.")
    except Exception:
        logging.info("Не удалось уведомить пользователя")


async def reply_later(message: Message, owner: int):
    await asyncio.sleep(DELAY)
    chat = (owner, message.chat.id)
    key, enabled, _ = get_user(owner)
    if not key or not enabled:
        return
    try:
        messages = [{"role": "system", "content": get_prompt(owner)}, *history[chat]]
        answer = (await ask_llm(owner, key, messages))[:3900]
        await message.answer(PREFIX + answer, parse_mode=None)
        history[chat].append({"role": "assistant", "content": answer})
    except Exception as e:
        logging.error("Не удалось ответить: %s", type(e).__name__)


@dp.business_message()
async def on_business_message(message: Message, bot: Bot):
    conn = await bot.get_business_connection(message.business_connection_id)
    if message.sender_business_bot:
        return
    owner = conn.user.id
    set_field(owner, "connected", int(can_reply(conn)))
    chat = (owner, message.chat.id)
    incoming = message.from_user.id == message.chat.id

    if task := pending.pop(chat, None):
        task.cancel()

    key, enabled, _ = get_user(owner)
    text = message.text or message.caption
    if not key or not enabled or not text:
        return
    history[chat].append({"role": "user" if incoming else "assistant", "content": text})
    # PREFIX: чтобы два автоответчика не переписывались бесконечно
    if (incoming and can_reply(conn) and not message.from_user.is_bot
            and not text.startswith(PREFIX.strip())):
        pending[chat] = asyncio.create_task(reply_later(message, owner))


async def main():
    logging.basicConfig(level=logging.INFO)
    await dp.start_polling(Bot(BOT_TOKEN))


if __name__ == "__main__":
    asyncio.run(main())
