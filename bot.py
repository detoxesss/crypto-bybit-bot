"""Крипто-бот: живые цены BTC, ETH, SOL, TON с Bybit прямо в Telegram.

Запуск: положи токен бота в token.txt рядом с этим файлом и запусти start.bat.
"""
import asyncio
import json
import logging
import os
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import aiohttp
from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from aiogram.filters import Command, CommandObject, CommandStart
from aiogram.types import (BotCommand, CallbackQuery, InlineKeyboardButton,
                           InlineKeyboardMarkup, Message)

BASE = Path(__file__).resolve().parent
COINS = ["BTC", "ETH", "SOL", "TON"]
SYMBOLS = {c: f"{c}USDT" for c in COINS}
REST_URL = "https://api.bybit.com"
WS_URL = "wss://stream.bybit.com/v5/public/spot"
LIVE_SECONDS = 5 * 60   # сколько живёт табло после нажатия
TICK = 3                # как часто обновлять табло, секунд
ALERTS_FILE = BASE / "alerts.json"
BARS = "▁▂▃▄▅▆▇█"

log = logging.getLogger("cryptobot")


@dataclass
class Ticker:
    price: float
    change: float    # изменение за 24 ч, %
    high: float
    low: float
    turnover: float  # оборот за 24 ч, $
    ts: float        # когда пришло
    move: int = 0    # куда сдвинулась цена с прошлого обновления: 1, -1, 0


prices: dict[str, Ticker] = {}
live: dict[int, tuple[int, float]] = {}   # chat_id -> (message_id, live до какого времени)
alerts: list[dict] = []


# ---------- данные с Bybit ----------

def put_ticker(d: dict) -> None:
    sym = d.get("symbol", "")
    coin = sym[:-4] if sym.endswith("USDT") else sym
    if coin not in SYMBOLS:
        return
    try:
        price = float(d["lastPrice"])
        old = prices.get(coin)
        move = 0 if old is None else (1 if price > old.price else -1 if price < old.price else old.move)
        prices[coin] = Ticker(
            price=price,
            change=float(d.get("price24hPcnt", 0)) * 100,
            high=float(d.get("highPrice24h", price)),
            low=float(d.get("lowPrice24h", price)),
            turnover=float(d.get("turnover24h", 0)),
            ts=time.time(),
            move=move,
        )
    except (KeyError, ValueError, TypeError) as e:
        log.debug("bad ticker %s: %s", d, e)


async def ws_feed(session: aiohttp.ClientSession) -> None:
    """Поток цен в реальном времени. Переподключается сам, если связь упала."""
    while True:
        try:
            async with session.ws_connect(WS_URL, heartbeat=None) as ws:
                await ws.send_json({"op": "subscribe",
                                    "args": [f"tickers.{s}" for s in SYMBOLS.values()]})
                log.info("Поток Bybit подключён")

                async def pinger():
                    while True:
                        await asyncio.sleep(20)
                        await ws.send_json({"op": "ping"})

                ping_task = asyncio.create_task(pinger())
                try:
                    async for msg in ws:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            data = json.loads(msg.data)
                            if str(data.get("topic", "")).startswith("tickers."):
                                payload = data.get("data")
                                for item in payload if isinstance(payload, list) else [payload]:
                                    if isinstance(item, dict):
                                        put_ticker(item)
                        elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
                finally:
                    ping_task.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("Поток Bybit оборвался: %s. Переподключаюсь…", e)
        await asyncio.sleep(5)


async def rest_refresh(session: aiohttp.ClientSession) -> None:
    """Запасной путь: забрать цены обычным запросом, если поток молчит."""
    for sym in SYMBOLS.values():
        async with session.get(f"{REST_URL}/v5/market/tickers",
                               params={"category": "spot", "symbol": sym},
                               timeout=aiohttp.ClientTimeout(total=8)) as r:
            if r.status != 200:
                raise RuntimeError(f"Bybit ответил {r.status}")
            j = await r.json(content_type=None)
            for item in (j.get("result") or {}).get("list") or []:
                put_ticker(item)


async def klines(session: aiohttp.ClientSession, coin: str) -> list[float]:
    """Цены закрытия по часам за последние 24 часа, от старых к новым."""
    async with session.get(f"{REST_URL}/v5/market/kline",
                           params={"category": "spot", "symbol": SYMBOLS[coin],
                                   "interval": "60", "limit": "24"},
                           timeout=aiohttp.ClientTimeout(total=8)) as r:
        j = await r.json(content_type=None)
    rows = (j.get("result") or {}).get("list") or []
    return [float(row[4]) for row in reversed(rows)]


# ---------- оформление ----------

def fp(p: float) -> str:
    if p >= 100:
        s = f"{p:,.2f}"
    elif p >= 1:
        s = f"{p:,.4f}"
    else:
        s = f"{p:.6f}"
    return s.replace(",", " ")


def big(n: float) -> str:
    for div, suf in ((1e9, " млрд"), (1e6, " млн"), (1e3, " тыс")):
        if n >= div:
            return f"{n / div:.1f}{suf}"
    return f"{n:.0f}"


def spark(vals: list[float]) -> str:
    if not vals:
        return ""
    lo, hi = min(vals), max(vals)
    if hi == lo:
        return BARS[3] * len(vals)
    return "".join(BARS[round((v - lo) / (hi - lo) * 7)] for v in vals)


def board_text(until: float) -> str:
    rows = []
    for c in COINS:
        t = prices.get(c)
        if t is None:
            rows.append(f"⚪ {c:<3} {'загрузка…':>12}")
            continue
        dot = "🟢" if t.move > 0 else "🔴" if t.move < 0 else "⚪"
        arrow = "▲" if t.change >= 0 else "▼"
        rows.append(f"{dot} {c:<3} {fp(t.price):>12} $  {arrow} {abs(t.change):.2f}%")
    now = datetime.now().strftime("%H:%M:%S")
    left = int(until - time.time())
    status = (f"🔴 LIVE · {now} · ещё {left // 60}:{left % 60:02d}" if left > 0
              else f"⏸ Пауза · последние цены на {now}")
    return ("<b>Крипта на Bybit</b>\n"
            f"<pre>{chr(10).join(rows)}</pre>\n"
            "🟢/🔴 — куда цена сдвинулась только что, ▲/▼ — за сутки\n"
            f"{status}")


def board_kb(paused: bool = False) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=c, callback_data=f"coin:{c}") for c in COINS],
        [InlineKeyboardButton(text="▶️ Live ещё 5 минут" if paused else "🔄 Продлить live",
                              callback_data="live"),
         InlineKeyboardButton(text="🔔 Алерты", callback_data="alerts")],
    ])


# ---------- алерты ----------

def load_alerts() -> None:
    global alerts
    try:
        alerts = json.loads(ALERTS_FILE.read_text("utf-8"))
    except (FileNotFoundError, ValueError):
        alerts = []


def save_alerts() -> None:
    ALERTS_FILE.write_text(json.dumps(alerts, ensure_ascii=False, indent=1), "utf-8")


async def check_alerts(bot: Bot) -> None:
    fired = []
    for a in alerts:
        t = prices.get(a["coin"])
        if t and ((a["up"] and t.price >= a["target"]) or (not a["up"] and t.price <= a["target"])):
            fired.append(a)
    for a in fired:
        alerts.remove(a)
        word = "поднялся до" if a["up"] else "опустился до"
        try:
            await bot.send_message(a["chat"], f"🔔 <b>{a['coin']}</b> {word} {fp(a['target'])} $\n"
                                              f"Сейчас: {fp(prices[a['coin']].price)} $")
        except Exception as e:
            log.warning("Не смог отправить алерт: %s", e)
    if fired:
        save_alerts()


def alerts_text(chat: int) -> str:
    mine = [a for a in alerts if a["chat"] == chat]
    head = ("<b>Алерты</b>\nБот напишет, когда цена дойдёт до нужной отметки.\n"
            "Поставить: <code>/alert BTC 110000</code>\n"
            "Удалить: <code>/delalert 1</code>\n\n")
    if not mine:
        return head + "Сейчас алертов нет."
    lines = [f"{i}. {a['coin']} {'≥' if a['up'] else '≤'} {fp(a['target'])} $"
             for i, a in enumerate(mine, 1)]
    return head + "\n".join(lines)


# ---------- команды ----------

dp = Dispatcher()
http: aiohttp.ClientSession | None = None


async def send_board(message: Message) -> None:
    until = time.time() + LIVE_SECONDS
    sent = await message.answer(board_text(until), reply_markup=board_kb())
    old = live.get(message.chat.id)
    live[message.chat.id] = (sent.message_id, until)
    if old:  # старое табло ставим на паузу, чтобы не обновлять два сразу
        try:
            await message.bot.edit_message_reply_markup(chat_id=message.chat.id, message_id=old[0],
                                                        reply_markup=board_kb(paused=True))
        except TelegramBadRequest:
            pass


@dp.message(CommandStart())
async def cmd_start(message: Message) -> None:
    await message.answer("Привет! Здесь живые цены с Bybit. Табло ниже само обновляется "
                         f"каждые {TICK} секунды, 5 минут. Нажми на монету — пришлю график за сутки.")
    await send_board(message)


@dp.message(Command("live"))
async def cmd_live(message: Message) -> None:
    await send_board(message)


async def coin_details(coin: str) -> str:
    t = prices.get(coin)
    if t is None:
        return f"По {coin} ещё нет данных, попробуй через пару секунд."
    try:
        chart = spark(await klines(http, coin))
    except Exception as e:
        log.warning("kline %s: %s", coin, e)
        chart = ""
    arrow = "▲" if t.change >= 0 else "▼"
    text = (f"<b>{coin}/USDT</b> — {fp(t.price)} $\n"
            f"За сутки: {arrow} {t.change:+.2f}%\n"
            f"Макс. за 24 ч: {fp(t.high)} $\n"
            f"Мин. за 24 ч: {fp(t.low)} $\n"
            f"Оборот за 24 ч: {big(t.turnover)} $")
    if chart:
        text += f"\n\nГрафик за 24 часа (по часам):\n<code>{chart}</code>"
    return text


@dp.message(Command("price", "btc", "eth", "sol", "ton"))
async def cmd_price(message: Message, command: CommandObject) -> None:
    coin = command.command.upper() if command.command != "price" else (command.args or "").strip().upper()
    if coin not in SYMBOLS:
        await message.answer("Напиши так: <code>/price BTC</code> (есть BTC, ETH, SOL, TON)")
        return
    await message.answer(await coin_details(coin))


@dp.message(Command("alert"))
async def cmd_alert(message: Message, command: CommandObject) -> None:
    parts = (command.args or "").replace(",", ".").split()
    if len(parts) != 2 or parts[0].upper() not in SYMBOLS:
        await message.answer("Напиши так: <code>/alert BTC 110000</code>")
        return
    coin = parts[0].upper()
    try:
        target = float(parts[1].replace(" ", ""))
    except ValueError:
        await message.answer("Цена должна быть числом, например <code>/alert TON 7.5</code>")
        return
    t = prices.get(coin)
    if t is None:
        await message.answer("Ещё нет текущей цены, попробуй через пару секунд.")
        return
    alerts.append({"chat": message.chat.id, "coin": coin, "target": target, "up": target > t.price})
    save_alerts()
    word = "поднимется до" if target > t.price else "опустится до"
    await message.answer(f"✅ Напишу, когда {coin} {word} {fp(target)} $ (сейчас {fp(t.price)} $)")


@dp.message(Command("alerts"))
async def cmd_alerts(message: Message) -> None:
    await message.answer(alerts_text(message.chat.id))


@dp.message(Command("delalert"))
async def cmd_delalert(message: Message, command: CommandObject) -> None:
    mine = [a for a in alerts if a["chat"] == message.chat.id]
    try:
        a = mine[int((command.args or "").strip()) - 1]
    except (ValueError, IndexError):
        await message.answer("Напиши номер из списка /alerts, например <code>/delalert 1</code>")
        return
    alerts.remove(a)
    save_alerts()
    await message.answer(f"Удалил алерт {a['coin']} {fp(a['target'])} $")


@dp.message(Command("help"))
async def cmd_help(message: Message) -> None:
    await message.answer("<b>Что умею</b>\n"
                         "/live — живое табло цен\n"
                         "/btc, /eth, /sol, /ton — подробно по монете и график за сутки\n"
                         "/alert BTC 110000 — написать, когда цена дойдёт до отметки\n"
                         "/alerts — мои алерты\n"
                         "/delalert 1 — удалить алерт")


@dp.callback_query(F.data.startswith("coin:"))
async def cb_coin(cq: CallbackQuery) -> None:
    await cq.answer()
    await cq.message.answer(await coin_details(cq.data.split(":", 1)[1]))


@dp.callback_query(F.data == "live")
async def cb_live(cq: CallbackQuery) -> None:
    until = time.time() + LIVE_SECONDS
    chat = cq.message.chat.id
    old = live.get(chat)
    if old and old[0] != cq.message.message_id:
        try:
            await cq.bot.edit_message_reply_markup(chat_id=chat, message_id=old[0],
                                                   reply_markup=board_kb(paused=True))
        except TelegramBadRequest:
            pass
    live[chat] = (cq.message.message_id, until)
    await cq.answer("Live включён на 5 минут")


@dp.callback_query(F.data == "alerts")
async def cb_alerts(cq: CallbackQuery) -> None:
    await cq.answer()
    await cq.message.answer(alerts_text(cq.message.chat.id))


# ---------- фоновое обновление ----------

async def updater(bot: Bot) -> None:
    while True:
        await asyncio.sleep(TICK)
        try:
            if len(prices) < len(COINS) or time.time() - min(t.ts for t in prices.values()) > 10:
                await rest_refresh(http)
        except Exception as e:
            log.warning("Не получилось обновить цены: %s", e)
        await check_alerts(bot)

        now = time.time()
        for chat, (mid, until) in list(live.items()):
            expired = now >= until
            try:
                await bot.edit_message_text(board_text(until), chat_id=chat, message_id=mid,
                                            reply_markup=board_kb(paused=expired))
            except TelegramRetryAfter as e:
                await asyncio.sleep(e.retry_after)
            except TelegramBadRequest as e:
                if "not modified" not in str(e):
                    live.pop(chat, None)   # сообщение удалили или оно слишком старое
            except TelegramForbiddenError:
                live.pop(chat, None)       # бота заблокировали
            except Exception as e:
                log.warning("edit: %s", e)
            if expired:
                live.pop(chat, None)


async def start_health_server():
    """На сервере (Render) нужен открытый порт, иначе сервис считается упавшим."""
    port = int(os.getenv("PORT") or 0)
    if not port:
        return None
    from aiohttp import web

    async def health(_request):
        fresh = bool(prices) and time.time() - min(t.ts for t in prices.values()) < 30
        return web.Response(text="ok" if fresh else "starting")

    app = web.Application()
    app.router.add_get("/", health)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", port).start()
    log.info("Health-сервер на порту %s", port)
    return runner


async def self_ping() -> None:
    """Render усыпляет бесплатный сервис через 15 минут тишины — будим себя каждые 10."""
    url = os.getenv("RENDER_EXTERNAL_URL")
    if not url:
        return
    while True:
        await asyncio.sleep(600)
        try:
            async with http.get(url, timeout=aiohttp.ClientTimeout(total=20)) as r:
                await r.read()
        except Exception as e:
            log.warning("self-ping: %s", e)


def read_token() -> str:
    token = os.getenv("BOT_TOKEN", "").strip()
    f = BASE / "token.txt"
    if not token and f.exists():
        token = f.read_text("utf-8").strip()
    if not token or ":" not in token:
        print("\nНет токена. Открой файл token.txt рядом с bot.py, вставь туда токен "
              "от @BotFather и сохрани.\n")
        sys.exit(1)
    return token


async def main() -> None:
    global http
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    load_alerts()
    bot = Bot(read_token(), default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    http = aiohttp.ClientSession()
    health = await start_health_server()
    await bot.set_my_commands([
        BotCommand(command="live", description="Живое табло цен"),
        BotCommand(command="btc", description="Bitcoin подробно"),
        BotCommand(command="eth", description="Ethereum подробно"),
        BotCommand(command="sol", description="Solana подробно"),
        BotCommand(command="ton", description="Toncoin подробно"),
        BotCommand(command="alerts", description="Мои алерты"),
        BotCommand(command="help", description="Что умеет бот"),
    ])
    tasks = [asyncio.create_task(ws_feed(http)), asyncio.create_task(updater(bot)),
             asyncio.create_task(self_ping())]
    me = await bot.get_me()
    print(f"\nБот @{me.username} запущен. Пока это окно открыто — он работает. Закрыть: Ctrl+C\n")

    # Второй бот — рандомайзер — крутится в этом же процессе, если задан его токен.
    pollers = [dp.start_polling(bot)]
    rnd_token = os.getenv("RANDOM_BOT_TOKEN", "").strip()
    rnd_bot = None
    if rnd_token:
        import random_bot
        rnd_bot = Bot(rnd_token, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
        await rnd_bot.set_my_commands([
            BotCommand(command="coin", description="Орёл или решка"),
            BotCommand(command="number", description="Число от 1 до 10"),
        ])
        pollers.append(random_bot.dp.start_polling(rnd_bot, handle_signals=False))
    try:
        await asyncio.gather(*pollers)
    finally:
        if rnd_bot:
            await rnd_bot.session.close()
        for t in tasks:
            t.cancel()
        if health:
            await health.cleanup()
        await http.close()
        await bot.session.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
