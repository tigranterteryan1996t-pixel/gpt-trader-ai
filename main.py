
import os
import time
import logging
import requests
import pandas as pd
import telebot

TOKEN = os.getenv("BOT_TOKEN")
API_KEY = os.getenv("TWELVE_DATA_API_KEY")

if not TOKEN or not API_KEY:
    raise ValueError("Missing BOT_TOKEN or TWELVE_DATA_API_KEY")

bot = telebot.TeleBot(TOKEN)

logging.basicConfig(level=logging.INFO)

SYMBOL = "EUR/USD"
CHECK_INTERVAL = 60
last_signal = None

INTERVALS = ["1min", "5min", "15min"]


def get_data(interval):
    url = "https://api.twelvedata.com/time_series"

    params = {
        "symbol": SYMBOL,
        "interval": interval,
        "outputsize": 150,
        "apikey": API_KEY
    }

    response = requests.get(url, params=params, timeout=20)
    response.raise_for_status()

    data = response.json()

    if "values" not in data:
        raise ValueError(data.get("message", "Market data unavailable"))

    df = pd.DataFrame(data["values"])
    df = df.iloc[::-1].reset_index(drop=True)

    for col in ["open", "high", "low", "close"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df = df.dropna().reset_index(drop=True)

    if len(df) < 60:
        raise ValueError("Not enough candles")

    return df


def calculate_indicators(df):
    close = df["close"]

    df["ema9"] = close.ewm(span=9, adjust=False).mean()
    df["ema20"] = close.ewm(span=20, adjust=False).mean()
    df["ema50"] = close.ewm(span=50, adjust=False).mean()

    delta = close.diff()

    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = gain.ewm(
        alpha=1/14,
        adjust=False,
        min_periods=14
    ).mean()

    avg_loss = loss.ewm(
        alpha=1/14,
        adjust=False,
        min_periods=14
    ).mean()

    rs = avg_gain / avg_loss.replace(0, 1e-10)
    df["rsi"] = 100 - (100 / (1 + rs))

    ema12 = close.ewm(span=12, adjust=False).mean()
    ema26 = close.ewm(span=26, adjust=False).mean()

    df["macd"] = ema12 - ema26
    df["macd_signal"] = df["macd"].ewm(
        span=9,
        adjust=False
    ).mean()

    previous_close = close.shift(1)

    tr = pd.concat([
        df["high"] - df["low"],
        (df["high"] - previous_close).abs(),
        (df["low"] - previous_close).abs()
    ], axis=1).max(axis=1)

    df["atr"] = tr.ewm(
        alpha=1/14,
        adjust=False
    ).mean()

    return df


def analyze_market():
    frames = {}

    for interval in INTERVALS:
        frames[interval] = calculate_indicators(
            get_data(interval)
        )

    one = frames["1min"].iloc[-1]
    five = frames["5min"].iloc[-1]
    fifteen = frames["15min"].iloc[-1]

    price = float(one["close"])
    atr = float(one["atr"])
    rsi = float(one["rsi"])

    buy_conditions = [
        five["ema20"] > five["ema50"],
        fifteen["ema20"] > fifteen["ema50"],
        one["ema9"] > one["ema20"],
        one["macd"] > one["macd_signal"],
        50 < rsi < 68
    ]

    sell_conditions = [
        five["ema20"] < five["ema50"],
        fifteen["ema20"] < fifteen["ema50"],
        one["ema9"] < one["ema20"],
        one["macd"] < one["macd_signal"],
        32 < rsi < 50
    ]

    buy_score = sum(buy_conditions)
    sell_score = sum(sell_conditions)

    decision = "WAIT"
    entry = price
    stop_loss = None
    take_profit = None

    if buy_score == 5:
        decision = "BUY"
        stop_loss = price - (1.5 * atr)
        take_profit = price + (2.0 * atr)

    elif sell_score == 5:
        decision = "SELL"
        stop_loss = price + (1.5 * atr)
        take_profit = price - (2.0 * atr)

    return {
        "decision": decision,
        "price": price,
        "rsi": rsi,
        "atr": atr,
        "entry": entry,
        "sl": stop_loss,
        "tp": take_profit,
        "score": max(buy_score, sell_score),
        "time": str(frames["1min"].iloc[-1]["datetime"])
    }


@bot.message_handler(commands=["start"])
def start(message):
    bot.reply_to(
        message,
        "Բարի գալուստ GPT Trader AI! 🤖\n\n"
        "EUR/USD Scalping Demo համակարգ։\n\n"
        "/signal - Վերլուծություն\n"
        "/status - Բոտի կարգավիճակ"
    )


@bot.message_handler(commands=["signal", "eurusd"])
def signal(message):
    try:
        result = analyze_market()

        if result["decision"] == "WAIT":
            text = (
                "📊 GPT Trader AI\n\n"
                "Շուկա՝ EUR/USD\n"
                "Որոշում՝ WAIT ⏳\n"
                f"Գին՝ {result['price']:.5f}\n"
                f"RSI՝ {result['rsi']:.2f}\n"
                f"Հաստատում՝ {result['score']}/5\n\n"
                "Հստակ ազդանշան չկա։"
            )
        else:
            text = (
                "📊 GPT Trader AI\n\n"
                "Շուկա՝ EUR/USD\n"
                f"Ազդանշան՝ {result['decision']}\n\n"
                f"Entry՝ {result['entry']:.5f}\n"
                f"Stop Loss՝ {result['sl']:.5f}\n"
                f"Take Profit՝ {result['tp']:.5f}\n"
                f"RSI՝ {result['rsi']:.2f}\n"
                f"Հաստատում՝ {result['score']}/5\n\n"
                "⚠️ Demo ազդանշան է։"
            )

        bot.reply_to(message, text)

    except Exception as error:
        logging.exception("Analysis error")
        bot.reply_to(
            message,
            "Տվյալները ստանալ չհաջողվեց։ Փորձիր ավելի ուշ։"
        )


@bot.message_handler(commands=["status"])
def status(message):
    bot.reply_to(
        message,
        "GPT Trader AI աշխատում է։\n"
        "Շուկա՝ EUR/USD\n"
        "Ռեժիմ՝ Demo"
    )


@bot.message_handler(func=lambda message: True)
def fallback(message):
    bot.reply_to(message, "Գրիր /help կամ /signal։")


print("GPT Trader AI started")

bot.remove_webhook()
bot.infinity_polling(
    skip_pending=True,
    timeout=30,
    long_polling_timeout=25
)
