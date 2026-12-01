
import os
import time
import json
import sqlite3
import logging
import threading
from collections import deque
from urllib.parse import quote

import requests
import pandas as pd
import telebot
import websocket


# ==========================================
# GPT TRADER AI PRO
# ==========================================

TOKEN = os.getenv("BOT_TOKEN")
API_KEY = os.getenv("TWELVE_DATA_API_KEY")
DB_PATH = os.getenv("DB_PATH", "trader.db")

if not TOKEN or not API_KEY:
    raise ValueError("Missing BOT_TOKEN or TWELVE_DATA_API_KEY")

bot = telebot.TeleBot(TOKEN)

SYMBOL = "EUR/USD"
INTERVALS = ["1min", "5min", "15min"]

EXPIRY_SECONDS = 60
SIGNAL_COOLDOWN = 60
MIN_SCORE = 4
TIE_THRESHOLD = 0.00001

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

data_lock = threading.Lock()
db_lock = threading.Lock()

latest_tick = None
ticks = deque(maxlen=3000)

telegram_chat_id = None
auto_enabled = False
last_signal_time = 0


# ==========================================
# DATABASE
# ==========================================

def db_connect():
    conn = sqlite3.connect(DB_PATH, timeout=20)
    conn.row_factory = sqlite3.Row
    return conn


def init_database():
    with db_lock:
        conn = db_connect()

        conn.execute("""
            CREATE TABLE IF NOT EXISTS signals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at REAL NOT NULL,
                direction TEXT NOT NULL,
                entry REAL NOT NULL,
                deadline REAL NOT NULL,
                score INTEGER NOT NULL,
                status TEXT DEFAULT 'PENDING',
                exit_price REAL,
                result_time REAL
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT
            )
        """)

        conn.commit()

        row = conn.execute(
            "SELECT value FROM settings WHERE key='chat_id'"
        ).fetchone()

        conn.close()
        return int(row["value"]) if row else None


def save_chat_id(chat_id):
    with db_lock:
        conn = db_connect()
        conn.execute("""
            INSERT OR REPLACE INTO settings (key, value)
            VALUES ('chat_id', ?)
        """, (str(chat_id),))
        conn.commit()
        conn.close()


def save_signal(direction, entry, score):
    created = time.time()
    deadline = created + EXPIRY_SECONDS

    with db_lock:
        conn = db_connect()
        cur = conn.execute("""
            INSERT INTO signals
            (created_at, direction, entry, deadline, score)
            VALUES (?, ?, ?, ?, ?)
        """, (created, direction, entry, deadline, score))

        signal_id = cur.lastrowid
        conn.commit()
        conn.close()

    return signal_id, deadline


def get_pending_signals():
    with db_lock:
        conn = db_connect()
        rows = conn.execute("""
            SELECT * FROM signals
            WHERE status='PENDING'
            ORDER BY id
        """).fetchall()
        conn.close()

    return [dict(row) for row in rows]


def finish_signal(signal_id, status, exit_price=None):
    with db_lock:
        conn = db_connect()
        conn.execute("""
            UPDATE signals
            SET status=?, exit_price=?, result_time=?
            WHERE id=? AND status='PENDING'
        """, (status, exit_price, time.time(), signal_id))
        conn.commit()
        conn.close()


def get_statistics():
    with db_lock:
        conn = db_connect()
        rows = conn.execute("""
            SELECT status, COUNT(*) AS total
            FROM signals
            GROUP BY status
        """).fetchall()
        conn.close()

    result = {
        "WIN": 0,
        "LOSS": 0,
        "TIE": 0,
        "PENDING": 0,
        "NO_DATA": 0
    }

    for row in rows:
        result[row["status"]] = row["total"]

    return result


def get_recent_history(limit=10):
    with db_lock:
        conn = db_connect()
        rows = conn.execute("""
            SELECT direction, entry, exit_price, score,
                   status, created_at
            FROM signals
            ORDER BY id DESC
            LIMIT ?
        """, (limit,)).fetchall()
        conn.close()

    return [dict(row) for row in rows]


# ==========================================
# MARKET DATA
# ==========================================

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
            df[col], errors="coerce"
        )

    df = df.dropna().reset_index(drop=True)

    if len(df) < 60:
        raise ValueError("Not enough candle data")

    return df


# ==========================================
# INDICATORS
# ==========================================

def calculate_indicators(df):
    df = df.copy()
    close = df["close"]

    df["ema9"] = close.ewm(
        span=9, adjust=False
    ).mean()

    df["ema20"] = close.ewm(
        span=20, adjust=False
    ).mean()

    df["ema50"] = close.ewm(
        span=50, adjust=False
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
        span=12, adjust=False
    ).mean()

    ema26 = close.ewm(
        span=26, adjust=False
    ).mean()

    df["macd"] = ema12 - ema26

    df["macd_signal"] = df["macd"].ewm(
        span=9, adjust=False
    ).mean()

    previous_close = close.shift(1)

    tr = pd.concat([
        df["high"] - df["low"],
        (df["high"] - previous_close).abs(),
        (df["low"] - previous_close).abs()
    ], axis=1).max(axis=1)

    df["atr"] = tr.ewm(
        alpha=1/14, adjust=False
    ).mean()

    return df


# ==========================================
# SMART MARKET ANALYSIS
# ==========================================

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
    rsi = float(one["rsi"])
    atr = float(one["atr"])

    values = [
        price, rsi, atr,
        float(one["ema9"]),
        float(one["ema20"]),
        float(one["macd"]),
        float(one["macd_signal"]),
        float(five["ema20"]),
        float(five["ema50"]),
        float(fifteen["ema20"]),
        float(fifteen["ema50"])
    ]

    if not all(pd.notna(v) for v in values):
        raise ValueError("Invalid indicator values")

    buy_checks = [
        five["ema20"] > five["ema50"],
        fifteen["ema20"] > fifteen["ema50"],
        one["ema9"] > one["ema20"],
        one["macd"] > one["macd_signal"],
        50 < rsi < 68
    ]

    sell_checks = [
        five["ema20"] < five["ema50"],
        fifteen["ema20"] < fifteen["ema50"],
        one["ema9"] < one["ema20"],
        one["macd"] < one["macd_signal"],
        32 < rsi < 50
    ]

    buy_score = sum(buy_checks)
    sell_score = sum(sell_checks)

    decision = "WAIT"
    score = max(buy_score, sell_score)

    if (
        buy_score >= MIN_SCORE
        and five["ema20"] > five["ema50"]
        and fifteen["ema20"] > fifteen["ema50"]
    ):
        decision = "BUY"
        score = buy_score

    elif (
        sell_score >= MIN_SCORE
        and five["ema20"] < five["ema50"]
        and fifteen["ema20"] < fifteen["ema50"]
    ):
        decision = "SELL"
        score = sell_score

    sl = None
    tp = None

    if decision == "BUY":
        sl = price - 1.5 * atr
        tp = price + 2.0 * atr

    elif decision == "SELL":
        sl = price + 1.5 * atr
        tp = price - 2.0 * atr

    return {
        "decision": decision,
        "score": score,
        "confidence": score * 20,
        "price": price,
        "rsi": rsi,
        "atr": atr,
        "sl": sl,
        "tp": tp,
        "buy_score": buy_score,
        "sell_score": sell_score
    }


# ==========================================
# WEBSOCKET LIVE PRICE
# ==========================================

def on_ws_open(ws):
    logging.info("WebSocket connected")

    ws.send(json.dumps({
        "action": "subscribe",
        "params": {"symbols": SYMBOL}
    }))


def on_ws_message(ws, message):
    global latest_tick

    try:
        event = json.loads(message)

        if (
            event.get("event") == "price"
            and event.get("symbol") == SYMBOL
        ):
            price = float(event["price"])
            now = time.time()

            with data_lock:
                latest_tick = {
                    "price": price,
                    "time": now
                }

                ticks.append({
                    "price": price,
                    "time": now
                })

            logging.info("EUR/USD %.5f", price)

    except Exception:
        logging.exception("WebSocket message error")


def on_ws_error(ws, error):
    logging.error("WebSocket error: %s", error)


def on_ws_close(ws, code, message):
    logging.warning("WebSocket closed: %s %s", code, message)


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


# ==========================================
# SIGNAL RESULT WORKER
# ==========================================

def check_pending_results():
    with data_lock:
        current = latest_tick

    if current is None:
        return

    for item in get_pending_signals():
        if current["time"] < item["deadline"]:
            continue

        difference = current["price"] - item["entry"]

        if abs(difference) <= TIE_THRESHOLD:
            result = "TIE"

        elif (
            item["direction"] == "BUY"
            and difference > 0
        ):
            result = "WIN"

        elif (
            item["direction"] == "SELL"
            and difference < 0
        ):
            result = "WIN"

        else:
            result = "LOSS"

        finish_signal(
            item["id"],
            result,
            current["price"]
        )

        stats = get_statistics()

        if telegram_chat_id:
            try:
                bot.send_message(
                    telegram_chat_id,
                    "📊 GPT TRADER PRO — ԱՐԴՅՈՒՆՔ\n\n"
                    f"Ուղղություն՝ {item['direction']}\n"
                    f"Մուտք՝ {item['entry']:.5f}\n"
                    f"Ելք՝ {current['price']:.5f}\n"
                    f"Գնահատական՝ {item['score'] * 20}/100\n"
                    f"Արդյունք՝ {result}\n\n"
                    f"WIN՝ {stats['WIN']} | "
                    f"LOSS՝ {stats['LOSS']} | "
                    f"TIE՝ {stats['TIE']}"
                )
            except Exception:
                logging.exception("Result message error")


# ==========================================
# AUTOMATIC SIGNAL WORKER
# ==========================================

def automatic_signal_worker():
    global last_signal_time

    while True:
        time.sleep(1)

        try:
            check_pending_results()

            if not auto_enabled or not telegram_chat_id:
                continue

            now = time.time()

            if now - last_signal_time < SIGNAL_COOLDOWN:
                continue

            with data_lock:
                current = latest_tick

            if current is None:
                continue

            # Մի օգտագործել հին գին
            if now - current["time"] > 15:
                continue

            last_signal_time = now

            result = analyze_market()

            if result["decision"] == "WAIT":
                continue

            direction = result["decision"]
            entry = current["price"]

            signal_id, deadline = save_signal(
                direction,
                entry,
                result["score"]
            )

            bot.send_message(
                telegram_chat_id,
                "🚨 GPT TRADER AI PRO — DEMO\n\n"
                f"Շուկա՝ {SYMBOL}\n"
                f"Ազդանշան՝ {direction}\n"
                f"Մուտք՝ {entry:.5f}\n"
                f"Գնահատական՝ {result['confidence']}/100\n"
                f"RSI՝ {result['rsi']:.2f}\n"
                f"Հաստատում՝ {result['score']}/5\n"
                f"Stop Loss՝ {result['sl']:.5f}\n"
                f"Take Profit՝ {result['tp']:.5f}\n"
                f"Տևողություն՝ {EXPIRY_SECONDS} վայրկյան\n\n"
                "⚠️ Միայն Demo փորձարկում։"
            )

        except Exception:
            logging.exception("Automatic worker error")


# ==========================================
# TELEGRAM COMMANDS
# ==========================================

@bot.message_handler(commands=["start"])
def start(message):
    global telegram_chat_id

    telegram_chat_id = message.chat.id
    save_chat_id(telegram_chat_id)

    bot.reply_to(
        message,
        "🤖 Բարի գալուստ GPT Trader AI PRO!\n\n"
        "Շուկա՝ EUR/USD\n"
        "Ռեժիմ՝ Demo\n"
        "Ավտոմատ ազդանշաններ՝ անջատված\n\n"
        "/price - Ուղիղ գին\n"
        "/signal - Խելացի վերլուծություն\n"
        "/status - Կարգավիճակ\n"
        "/stats - Վիճակագրություն\n"
        "/history - Վերջին ազդանշաններ\n"
        "/pause - Անջատել\n"
        "/resume - Միացնել"
    )


@bot.message_handler(commands=["pause"])
def pause_command(message):
    global auto_enabled

    auto_enabled = False

    bot.reply_to(
        message,
        "⏸ Ավտոմատ Demo ազդանշաններն անջատված են։"
    )


@bot.message_handler(commands=["resume"])
def resume_command(message):
    global auto_enabled

    auto_enabled = True

    bot.reply_to(
        message,
        "▶️ GPT Trader AI PRO Demo-ն միացված է։\n"
        "⚠️ Շահույթի երաշխիք չկա։"
    )


@bot.message_handler(commands=["price"])
def price_command(message):
    with data_lock:
        current = latest_tick

    if current is None:
        bot.reply_to(message, "Սպասում եմ EUR/USD գնին։")
        return

    age = time.time() - current["time"]

    bot.reply_to(
        message,
        f"📡 EUR/USD՝ {current['price']:.5f}\n"
        f"Տվյալների տարիքը՝ {age:.1f} վայրկյան"
    )


@bot.message_handler(commands=["signal", "eurusd"])
def signal_command(message):
    try:
        result = analyze_market()

        reply = (
            "📊 GPT TRADER AI PRO\n\n"
            "Շուկա՝ EUR/USD\n"
            f"Որոշում՝ {result['decision']}\n"
            f"Գին՝ {result['price']:.5f}\n"
            f"RSI՝ {result['rsi']:.2f}\n"
            f"Գնահատական՝ {result['confidence']}/100\n"
            f"BUY հաստատում՝ {result['buy_score']}/5\n"
            f"SELL հաստատում՝ {result['sell_score']}/5\n"
        )

        if result["decision"] != "WAIT":
            reply += (
                f"Stop Loss՝ {result['sl']:.5f}\n"
                f"Take Profit՝ {result['tp']:.5f}\n"
            )
        else:
            reply += "Հստակ ազդանշան չկա։ Սպասում ենք։"

        reply += "\n⚠️ Demo վերլուծություն է։"

        bot.reply_to(message, reply)

    except Exception:
        logging.exception("Signal analysis error")
        bot.reply_to(
            message,
            "Վերլուծությունը չհաջողվեց։ Փորձիր ավելի ուշ։"
        )


@bot.message_handler(commands=["status"])
def status_command(message):
    with data_lock:
        current = latest_tick

    price_text = (
        f"{current['price']:.5f}"
        if current else "Տվյալ չկա"
    )

    mode = "Միացված ▶️" if auto_enabled else "Անջատված ⏸️"

    bot.reply_to(
        message,
        "🤖 GPT Trader AI PRO\n"
        "Շուկա՝ EUR/USD\n"
        "Ռեժիմ՝ Demo\n"
        f"Ավտոմատ ազդանշաններ՝ {mode}\n"
        f"Վերջին գին՝ {price_text}"
    )


@bot.message_handler(commands=["stats"])
def stats_command(message):
    stats = get_statistics()

    decisive = stats["WIN"] + stats["LOSS"]

    accuracy = (
        stats["WIN"] / decisive * 100
        if decisive else 0
    )

    total = (
        stats["WIN"] + stats["LOSS"] + stats["TIE"]
    )

    bot.reply_to(
        message,
        "📈 GPT TRADER AI PRO — ՎԻՃԱԿԱԳՐՈՒԹՅՈՒՆ\n\n"
        f"WIN՝ {stats['WIN']}\n"
        f"LOSS՝ {stats['LOSS']}\n"
        f"TIE՝ {stats['TIE']}\n"
        f"Ընդհանուր ավարտված՝ {total}\n"
        f"Սպասվող՝ {stats['PENDING']}\n"
        f"Չստուգված՝ {stats['NO_DATA']}\n"
        f"WIN տոկոս՝ {accuracy:.1f}%\n"
        "Հաշվարկ՝ WIN / (WIN + LOSS)"
    )


@bot.message_handler(commands=["history"])
def history_command(message):
    rows = get_recent_history()

    if not rows:
        bot.reply_to(message, "Դեռ ազդանշանների պատմություն չկա։")
        return

    lines = ["📜 Վերջին ազդանշանները\n"]

    for row in rows:
        lines.append(
            f"{row['direction']} | "
            f"{row['status']} | "
            f"Գնահատական՝ {row['score'] * 20}/100"
        )

    bot.reply_to(message, "\n".join(lines))


@bot.message_handler(func=lambda message: True)
def fallback(message):
    bot.reply_to(
        message,
        "Օգտագործիր՝ /price, /signal, /status, "
        "/stats, /history, /pause կամ /resume։"
    )


# ==========================================
# START
# ==========================================

print("GPT Trader AI PRO started")

init_database()

telegram_chat_id = init_database()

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
