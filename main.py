
import os
import requests
import pandas as pd
import telebot

TOKEN = os.getenv("BOT_TOKEN")
API_KEY = os.getenv("TWELVE_DATA_API_KEY")

if not TOKEN:
    raise ValueError("BOT_TOKEN is missing")

if not API_KEY:
    raise ValueError("TWELVE_DATA_API_KEY is missing")

bot = telebot.TeleBot(TOKEN)

PAIRS = {
    "EUR/USD": "EUR/USD",
    "GBP/USD": "GBP/USD",
    "XAU/USD": "XAU/USD"
}

def get_market_data(symbol):
    url = "https://api.twelvedata.com/time_series"

    params = {
        "symbol": symbol,
        "interval": "1h",
        "outputsize": 100,
        "apikey": API_KEY
    }

    response = requests.get(url, params=params, timeout=20)
    response.raise_for_status()

    data = response.json()

    if "values" not in data:
        raise ValueError(data.get("message", "Market data unavailable"))

    df = pd.DataFrame(data["values"])
    df["close"] = pd.to_numeric(df["close"])
    df = df.iloc[::-1].reset_index(drop=True)

    if len(df) < 50:
        raise ValueError("Not enough market data")

    return df

def analyze_market(symbol):
    df = get_market_data(symbol)

    close = df["close"]

    df["ema20"] = close.ewm(span=20, adjust=False).mean()
    df["ema50"] = close.ewm(span=50, adjust=False).mean()

    delta = close.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = gain.ewm(
        alpha=1/14, adjust=False, min_periods=14
    ).mean()

    avg_loss = loss.ewm(
        alpha=1/14, adjust=False, min_periods=14
    ).mean()

    rs = avg_gain / avg_loss.replace(0, float("nan"))
    df["rsi"] = 100 - (100 / (1 + rs))

    ema12 = close.ewm(span=12, adjust=False).mean()
    ema26 = close.ewm(span=26, adjust=False).mean()

    macd = ema12 - ema26
    signal_line = macd.ewm(span=9, adjust=False).mean()

    last = df.iloc[-1]
    previous = df.iloc[-2]

    price = float(last["close"])
    rsi = float(last["rsi"])

    bullish = (
        last["ema20"] > last["ema50"]
        and macd.iloc[-1] > signal_line.iloc[-1]
    )

    bearish = (
        last["ema20"] < last["ema50"]
        and macd.iloc[-1] < signal_line.iloc[-1]
    )

    if bullish and 50 <= rsi < 70:
        decision = "BUY"
    elif bearish and 30 < rsi <= 50:
        decision = "SELL"
    else:
        decision = "WAIT"

    return {
        "price": price,
        "rsi": rsi,
        "ema20": float(last["ema20"]),
        "ema50": float(last["ema50"]),
        "macd": float(macd.iloc[-1]),
        "signal": decision,
        "time": str(last["datetime"])
    }

@bot.message_handler(commands=["start"])
def start(message):
    bot.reply_to(
        message,
        "Բարի գալուստ GPT Trader AI! 🤖\n\n"
        "Իրական Forex տվյալների վերլուծություն։\n"
        "Գրիր /help՝ հրամանների համար։"
    )

@bot.message_handler(commands=["help"])
def help_command(message):
    bot.reply_to(
        message,
        "/start - Սկսել\n"
        "/signal - EUR/USD վերլուծություն\n"
        "/eurusd - EUR/USD\n"
        "/gbpusd - GBP/USD\n"
        "/xauusd - XAU/USD"
    )

def send_analysis(message, symbol):
    try:
        result = analyze_market(symbol)

        text = (
            f"📊 GPT Trader AI\n\n"
            f"Շուկա՝ {symbol}\n"
            f"Գին՝ {result['price']}\n"
            f"RSI: {result['rsi']:.2f}\n"
            f"EMA 20: {result['ema20']:.5f}\n"
            f"EMA 50: {result['ema50']:.5f}\n"
            f"MACD: {result['macd']:.6f}\n\n"
            f"Որոշում՝ {result['signal']}\n"
            f"Ժամանակ՝ {result['time']}\n\n"
            "⚠️ Վերլուծական ազդանշան է, "
            "ոչ ֆինանսական երաշխիք։ Demo ռեժիմ։"
        )

        bot.reply_to(message, text)

    except Exception as error:
        print("ANALYSIS ERROR:", repr(error))
        bot.reply_to(
            message,
            "Շուկայական տվյալները ստանալ չհաջողվեց։ "
            "Փորձիր մի փոքր ուշ։"
        )

@bot.message_handler(commands=["signal", "eurusd"])
def eurusd(message):
    send_analysis(message, "EUR/USD")

@bot.message_handler(commands=["gbpusd"])
def gbpusd(message):
    send_analysis(message, "GBP/USD")

@bot.message_handler(commands=["xauusd"])
def xauusd(message):
    send_analysis(message, "XAU/USD")

@bot.message_handler(func=lambda message: True)
def fallback(message):
    bot.reply_to(message, "Գրիր /help՝ հրամանները տեսնելու համար։")

print("GPT Trader AI starting...")

bot.remove_webhook()
bot.infinity_polling(
    skip_pending=True,
    timeout=30,
    long_polling_timeout=25
)
