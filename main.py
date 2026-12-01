 
import os
import time
import json
import logging
import threading
from collections import deque
from urllib.parse import quote

import requests
import pandas as pd
import telebot
import websocket

# =========================
# SETTINGS
# =========================

TOKEN = os.getenv("BOT_TOKEN")
API_KEY = os.getenv("TWELVE_DATA_API_KEY")

if not TOKEN or not API_KEY:
    raise ValueError("Missing BOT_TOKEN or TWELVE_DATA_API_KEY")

bot = telebot.TeleBot(TOKEN)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

SYMBOL = "EUR/USD"
INTERVALS = ["1min", "5min", "15min"]

EXPIRY_SECONDS = 5
SIGNAL_COOLDOWN = 20
MOMENTUM_THRESHOLD = 0.00003
TIE_THRESHOLD = 0.000005

telegram_chat_id = None
latest_tick = None

# Ավտոմատ ազդանշանները սկզբում անջատված են
auto_enabled = False

ticks = deque(maxlen=2000)
pending_signals = []

wins = 0
losses = 0
ties = 0

data_lock = threading.Lock()


# =========================
# MARKET DATA
# =========================

def get_data(interval):
    url = "https://api.twelvedata.com/time_series"

    params = {
        "symbol": SYMBOL,
        "interval": interval,
        "outputsize": 150,
        "apikey": API_KEY
    }

    response = requests.get(
        url,
        params=params,
        timeout=20
    )

    response.raise_for_status()
    data = response.json()

    if "values" not in data:
        raise ValueError(
            data.get("message", "Market data unavailable")
        )

    df = pd.DataFrame(data["values"])
    df = df.iloc[::-1].reset_index(drop=True)

    for col in ["open", "high", "low", "close"]:
        df[col] = pd.to_numeric(
            df[col],
            errors="coerce"
        )

    df = df.dropna().reset_index(drop=True)

    if len(df) < 60:
        raise ValueError("Not enough candles")

    return df


# =========================
# TECHNICAL INDICATORS
# =========================

def calculate_indicators(df):
    close = df["close"]

    df["ema9"] = close.ewm(
        span=9,
        adjust=False
    ).mean()

    df["ema20"] = close.ewm(
        span=20,
        adjust=False
    ).mean()

    df["ema50"] = close.ewm(
        span=50,
        adjust=False
    ).mean()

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

    ema12 = close.ewm(
        span=12,
        adjust=False
    ).mean()

    ema26 = close.ewm(
        span=26,
        adjust=False
    ).mean()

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

    buy = [
        five["ema20"] > five["ema50"],
        fifteen["ema20"] > fifteen["ema50"],
        one["ema9"] > one["ema20"],
        one["macd"] > one["macd_signal"],
        50 < rsi < 68
    ]

    sell = [
        five["ema20"] < five["ema50"],
        fifteen["ema20"] < fifteen["ema50"],
        one["ema9"] < one["ema20"],
        one["macd"] < one["macd_signal"],
        32 < rsi < 50
    ]

    buy_score = sum(buy)
    sell_score = sum(sell)

    decision = "WAIT"
    sl = None
    tp = None

    if buy_score == 5:
        decision = "BUY"
        sl = price - 1.5 * atr
        tp = price + 2.0 * atr

    elif sell_score == 5:
        decision = "SELL"
        sl = price + 1.5 * atr
        tp = price - 2.0 * atr

    return {
        "decision": decision,
        "price": price,
        "rsi": rsi,
        "entry": price,
        "sl": sl,
        "tp": tp,
        "score": max(buy_score, sell_score)
    }


# =========================
# WEBSOCKET
# =========================

def on_ws_open(ws):
    logging.info("Twelve Data WebSocket connected")

    ws.send(json.dumps({
        "action": "subscribe",
        "params": {
            "symbols": SYMBOL
        }
    }))

    def heartbeat():
        while ws.sock and ws.sock.connected:
            time.sleep(10)

            try:
                if ws.sock and ws.sock.connected:
                    ws.send(json.dumps({
                        "action": "heartbeat"
                    }))
            except Exception:
                logging.exception("Heartbeat failed")
                break

    threading.Thread(
        target=heartbeat,
        daemon=True
    ).start()


def on_ws_message(ws, message):
    global latest_tick

    try:
        event = json.loads(message)

        if (
            event.get("event") == "price"
            and event.get("symbol") == SYMBOL
        ):
            price = float(event["price"])
            received_at = time.monotonic()

            with data_lock:
                latest_tick = {
                    "price": price,
                    "received_at": received_at,
                    "time": time.time()
                }

                ticks.append({
                    "price": price,
                    "received_at": received_at
                })

            logging.info(
                "EUR/USD live price: %.5f",
                price
            )

        else:
            logging.info(
                "WebSocket message: %s",
                event
            )

    except Exception:
        logging.exception("Message processing error")


def on_ws_error(ws, error):
    logging.error("WebSocket error: %s", error)


def on_ws_close(ws, status_code, message):
    logging.warning(
        "WebSocket closed: %s %s",
        status_code,
        message
    )


def websocket_worker():
    url = (
        "wss://ws.twelvedata.com/v1/quotes/price?apikey="
        + quote(API_KEY, safe="")
    )

    while True:
        try:
            ws = websocket.WebSocketApp(
                url,
                on_open=on_ws_open,
                on_message=on_ws_message,
                on_error=on_ws_error,
                on_close=on_ws_close
            )

            ws.run_forever(
                ping_interval=20,
                ping_timeout=10
            )

        except Exception:
            logging.exception("WebSocket connection failed")

        logging.info("Reconnecting in 5 seconds")
        time.sleep(5)


# =========================
# AUTOMATIC 5-SECOND DEMO
# =========================

def automatic_signal_worker():
    global wins, losses, ties

    last_signal_time = 0

    while True:
        time.sleep(0.2)

        if telegram_chat_id is None:
            continue

        now = time.monotonic()

        with data_lock:
            current = latest_tick
            history = list(ticks)

        if current is None or len(history) < 2:
            continue

        # Ստուգել արդեն ուղարկված ազդանշանների արդյունքները
        remaining = []

        for item in pending_signals:
            if now < item["deadline"]:
                remaining.append(item)
                continue

            if current["received_at"] < item["deadline"]:
                remaining.append(item)
                continue

            start_price = item["entry"]
            end_price = current["price"]

            difference = end_price - start_price

            if abs(difference) <= TIE_THRESHOLD:
                result = "TIE"
                ties += 1

            elif (
                item["direction"] == "BUY"
                and difference > 0
            ):
                result = "WIN"
                wins += 1

            elif (
                item["direction"] == "SELL"
                and difference < 0
            ):
                result = "WIN"
                wins += 1

            else:
                result = "LOSS"
                losses += 1

            try:
                bot.send_message(
                    telegram_chat_id,
                    "📊 5 ՎԱՅՐԿՅԱՆԻ ԱՐԴՅՈՒՆՔ\n\n"
                    f"Ուղղություն՝ {item['direction']}\n"
                    f"Մուտքի գին՝ {start_price:.5f}\n"
                    f"Վերջնական գին՝ {end_price:.5f}\n"
                    f"Արդյունք՝ {result}\n\n"
                    f"WIN՝ {wins} | LOSS՝ {losses} | TIE՝ {ties}"
                )

            except Exception:
                logging.exception("Could not send result")

        pending_signals[:] = remaining

        # Եթե ավտոմատ ռեժիմն անջատված է՝ նոր ազդանշան չուղարկել
        if not auto_enabled:
            continue

        if now - last_signal_time < SIGNAL_COOLDOWN:
            continue

        old_ticks = [
            item for item in history
            if item["received_at"] <= now - 3
        ]

        if not old_ticks:
            continue

        reference = old_ticks[-1]
        age = now - reference["received_at"]

        if age > 5:
            continue

        old_price = reference["price"]
        current_price = current["price"]

        movement = current_price - old_price

        if abs(movement) < MOMENTUM_THRESHOLD:
            continue

        direction = "BUY" if movement > 0 else "SELL"
        entry_price = current_price

        signal_item = {
            "direction": direction,
            "entry": entry_price,
            "deadline": now + EXPIRY_SECONDS
        }

        pending_signals.append(signal_item)
        last_signal_time = now

        try:
            bot.send_message(
                telegram_chat_id,
                "🚨 GPT TRADER AI — DEMO\n\n"
                f"Շուկա՝ {SYMBOL}\n"
                f"Ազդանշան՝ {direction}\n"
                f"Մուտքի գին՝ {entry_price:.5f}\n"
                f"Տևողություն՝ {EXPIRY_SECONDS} վայրկյան\n\n"
                "Արդյունքը կստուգվի 5 վայրկյանից։\n"
                "⚠️ Փորձնական ազդանշան է, ոչ թե շահույթի երաշխիք։"
            )

        except Exception:
            logging.exception("Could not send automatic signal")


# =========================
# TELEGRAM COMMANDS
# =========================

@bot.message_handler(commands=["start"])
def start(message):
    global telegram_chat_id

    telegram_chat_id = message.chat.id

    bot.reply_to(
        message,
        "Բարի գալուստ GPT Trader AI! 🤖\n\n"
        "EUR/USD ուղիղ գների համակարգը միացված է։\n"
        "Ավտոմատ ազդանշանները սկզբում անջատված են։\n\n"
        "/price - Ուղիղ գին\n"
        "/signal - Տեխնիկական վերլուծություն\n"
        "/status - Կարգավիճակ\n"
        "/stats - Վիճակագրություն\n"
        "/pause - Անջատել ավտոմատ ազդանշանները\n"
        "/resume - Միացնել ավտոմատ ազդանշանները"
    )


@bot.message_handler(commands=["pause"])
def pause_command(message):
    global auto_enabled

    auto_enabled = False

    bot.reply_to(
        message,
        "⏸ Ավտոմատ ազդանշաններն անջատված են։\n"
        "Գրիր /resume՝ միացնելու համար։"
    )


@bot.message_handler(commands=["resume"])
def resume_command(message):
    global auto_enabled

    auto_enabled = True

    bot.reply_to(
        message,
        "▶️ Ավտոմատ Demo ազդանշանները միացված են։\n"
        "⚠️ Սա փորձնական ռեժիմ է, շահույթի երաշխիք չկա։"
    )


@bot.message_handler(commands=["price"])
def price_command(message):
    with data_lock:
        current = latest_tick

    if current is None:
        bot.reply_to(
            message,
            "Սպասում եմ EUR/USD-ի առաջին ուղիղ գնին։"
        )
        return

    bot.reply_to(
        message,
        f"📡 EUR/USD՝ {current['price']:.5f}\n"
        f"Ժամանակ՝ {time.strftime('%H:%M:%S')}"
    )


@bot.message_handler(commands=["signal", "eurusd"])
def signal(message):
    try:
        result = analyze_market()

        if result["decision"] == "WAIT":
            reply = (
                "📊 GPT Trader AI\n\n"
                "Շուկա՝ EUR/USD\n"
                "Որոշում՝ WAIT ⏳\n"
                f"Գին՝ {result['price']:.5f}\n"
                f"RSI՝ {result['rsi']:.2f}\n"
                f"Հաստատում՝ {result['score']}/5\n"
                "Հստակ ազդանշան չկա։"
            )

        else:
            reply = (
                "📊 GPT Trader AI\n\n"
                "Շուկա՝ EUR/USD\n"
                f"Ազդանշան՝ {result['decision']}\n"
                f"Entry՝ {result['entry']:.5f}\n"
                f"Stop Loss՝ {result['sl']:.5f}\n"
                f"Take Profit՝ {result['tp']:.5f}\n"
                f"RSI՝ {result['rsi']:.2f}\n"
                f"Հաստատում՝ {result['score']}/5\n"
                "⚠️ Demo ազդանշան է։"
            )

        bot.reply_to(message, reply)

    except Exception:
        logging.exception("Analysis error")

        bot.reply_to(
            message,
            "Տվյալները ստանալ չհաջողվեց։ Փորձիր ավելի ուշ։"
        )


@bot.message_handler(commands=["status"])
def status(message):
    with data_lock:
        current = latest_tick

    if current is None:
        info = "Ուղիղ գին՝ դեռ չի ստացվել"
    else:
        info = f"Վերջին գին՝ {current['price']:.5f}"

    mode = (
        "Միացված ▶️"
        if auto_enabled
        else "Անջատված ⏸"
    )

    bot.reply_to(
        message,
        "GPT Trader AI աշխատում է։\n"
        "Շուկա՝ EUR/USD\n"
        "Ռեժիմ՝ Demo\n"
        f"Ավտոմատ ազդանշաններ՝ {mode}\n"
        + info
    )


@bot.message_handler(commands=["stats"])
def stats(message):
    total = wins + losses + ties
    decisive = wins + losses

    if decisive == 0:
        accuracy = 0
    else:
        accuracy = wins / decisive * 100

    bot.reply_to(
        message,
        "📈 DEMO ՎԻՃԱԿԱԳՐՈՒԹՅՈՒՆ\n\n"
        f"WIN՝ {wins}\n"
        f"LOSS՝ {losses}\n"
        f"TIE՝ {ties}\n"
        f"Ընդհանուր՝ {total}\n"
        f"WIN տոկոս՝ {accuracy:.1f}%\n"
        "Հաշվարկ՝ WIN / (WIN + LOSS)"
    )


@bot.message_handler(func=lambda message: True)
def fallback(message):
    bot.reply_to(
        message,
        "Գրիր /price, /signal, /status, /stats, "
        "/pause կամ /resume։"
    )


# =========================
# START BOT
# =========================

print("GPT Trader AI started")

threading.Thread(
    target=websocket_worker,
    daemon=True
).start()

threading.Thread(
    target=automatic_signal_worker,
    daemon=True
).start()

bot.remove_webhook()

bot.infinity_polling(
    skip_pending=True,
    timeout=30,
    long_polling_timeout=25
)
