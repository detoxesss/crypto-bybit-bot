"""Рандомайзер: орёл или решка и случайное число от 1 до 10."""
import asyncio
import random

from aiogram import Dispatcher, F
from aiogram.filters import Command, CommandStart
from aiogram.types import (CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup,
                           KeyboardButton, Message, ReplyKeyboardMarkup)

rng = random.SystemRandom()   # честный случай, без предсказуемого seed
dp = Dispatcher()

COIN_BTN = "🪙 Орёл или решка"
NUM_BTN = "🎲 Число 1–10"

menu = ReplyKeyboardMarkup(keyboard=[[KeyboardButton(text=COIN_BTN), KeyboardButton(text=NUM_BTN)]],
                           resize_keyboard=True, is_persistent=True)


def again(kind: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔁 Ещё раз",
                                                                       callback_data=kind)]])


def coin_text() -> str:
    return "🦅 <b>Орёл!</b>" if rng.random() < 0.5 else "🪙 <b>Решка!</b>"


def num_text() -> str:
    return f"🎲 Выпало: <b>{rng.randint(1, 10)}</b>"


async def roll(message: Message, kind: str) -> None:
    sent = await message.answer("🪙 Подбрасываю…" if kind == "coin" else "🎲 Кручу…")
    await asyncio.sleep(0.8)
    await sent.edit_text(coin_text() if kind == "coin" else num_text(), reply_markup=again(kind))


@dp.message(CommandStart())
async def start(message: Message) -> None:
    await message.answer("Привет! Я рандомайзер. Жми кнопку внизу:\n"
                         "🪙 — орёл или решка\n🎲 — случайное число от 1 до 10",
                         reply_markup=menu)


@dp.message(Command("coin"))
@dp.message(F.text == COIN_BTN)
async def coin(message: Message) -> None:
    await roll(message, "coin")


@dp.message(Command("number"))
@dp.message(F.text == NUM_BTN)
async def number(message: Message) -> None:
    await roll(message, "num")


@dp.callback_query(F.data.in_({"coin", "num"}))
async def cb_again(cq: CallbackQuery) -> None:
    await cq.answer()
    await roll(cq.message, cq.data)


@dp.message()
async def other(message: Message) -> None:
    await message.answer("Жми кнопку внизу 👇", reply_markup=menu)
