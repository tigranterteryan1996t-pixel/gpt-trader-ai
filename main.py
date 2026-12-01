 
import os
import time
import json
import sqlite3
import logging
import threading
from datetime import datetime, timezone, timedelta
from collections import deque

import requests
import pandas as pd
import telebot
import websocket


# ==========================================
# GPT TRADER AI PRO V4 - DEMO
# ==========================================

TOKEN = os.getenv("BOT_TOKEN")
API_KEY = os.getenv("TWELVE_DATA_API_KEY")
DB_PATH = os.getenv("DB_PATH", "trader.db")

SYMBOL = "EUR/USD"
REST_URL = "https://api.twelvedata.com/time_series"

MIN_SCORE = 4
SIGNAL_COOLDOWN = 60
SIGNAL_EXPIRY_SECONDS = 60

SL_ATR_MULTIPLIER = 1.5
TP_ATR_MULTIPLIER = 2.0

if not TOKEN:
    raise RuntimeError("BOT_TOKEN is missing")

if not API_KEY:
    raise RuntimeError("TWELVE_DATA_API_KEY is missing")

bot = telebot.TeleBot(TOKEN)
session = requests.Session()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

lock = threading.RLock()

latest_price = None
latest_price_time = 0

chat_id = None
auto_enabled = False

last_signal_time = 0
last_signal_candle = None

price_ticks = deque(maxlen=5000)


# ==========================================
# DATABASE
# ==========================================

def db():
    con = sqlite3.connect(
        DB_PATH,
        timeout=20,
        check_same_thread=False
    )
    con.row_factory = sqlite3.Row
    return con


def init_database():
    global chat_id

    with db() as con:
        con.execute("""
            CREATE TABLE IF NOT EXISTS signals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at TEXT,
                direction TEXT,
                entry REAL,
                deadline TEXT,
                score INTEGER,
                status TEXT DEFAULT 'PENDING',
                exit_price REAL,
                result_time TEXT,
                sl REAL,
                tp REAL,
                candle_time TEXT
            )
        """)

        columns = {
            row["name"]
            for row in con.execute(
                "PRAGMA table_info(signals)"
            ).fetchall()
        }

        additions = {
            "sl": "REAL",
            "tp": "REAL",
            "candle_time": "TEXT"
        }

        for name, sql_type in additions.items():
            if name not in columns:
                con.execute(
                    f"ALTER TABLE signals ADD COLUMN {name} {sql_type}"
                )

        con.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT
            )
        """)

        row = con.execute(
            "SELECT value FROM settings WHERE key='chat_id'"
        ).fetchone()

        if row:
            chat_id = int(row["value"])

        # Automatic mode starts OFF after every restart.
        con.execute("""
            INSERT OR REPLACE INTO settings(key, value)
            VALUES('auto_enabled', '0')
        """)

        con.commit()


def save_setting(key, value):
    with db() as con:
        con.execute("""
            INSERT OR REPLACE INTO settings(key, value)
            VALUES(?, ?)
        """, (key, str(value)))
        con.commit()


# ==========================================
# MARKET DATA
# ==========================================

def fetch_candles(interval):
    params = {
        "symbol": SYMBOL,
        "interval": interval,
        "outputsize": 200,
        "apikey": API_KEY,
        "timezone": "UTC"
    }

    try:
        response = session.get(
            REST_URL,
            params=params,
            timeout=15
        )
        response.raise_for_status()

        data = response.json()

        if "values" not in data:
            logging.error("Twelve Data response: %s", data)
            return None

        df = pd.DataFrame(data["values"])

        for column in ["open", "high", "low", "close"]:
            df[column] = pd.to_numeric(
                df[column],
                errors="coerce"
            )

        df["datetime"] = pd.to_datetime(
            df["datetime"],
            utc=True,
            errors="coerce"
        )

        df = df.dropna().sort_values("datetime")

        minutes = int(interval.replace("min", ""))
        now = datetime.now(timezone.utc)

        # Ignore the candle that is still forming.
        df = df[
            df["datetime"] + timedelta(minutes=minutes) <= now
        ]

        if len(df) < 60:
            logging.warning("Not enough candles: %s", interval)
            return None

        last_candle = df.iloc[-1]["datetime"]

        if (now - last_candle).total_seconds() > minutes * 180:
            logging.warning("Stale market data: %s", interval)
            return None

        return df.reset_index(drop=True)

    except Exception:
        logging.exception("Candle request failed")
        return None


# ==========================================
# INDICATORS
# ==========================================

def add_indicators(df):
    df = df.copy()

    df["ema9"] = df["close"].ewm(
        span=9,
        adjust=False
    ).mean()

    df["ema20"] = df["close"].ewm(
        span=20,
        adjust=False
    ).mean()

    df["ema50"] = df["close"].ewm(
        span=50,
        adjust=False
    ).mean()

    delta = df["close"].diff()

    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = gain.ewm(
        alpha=1 / 14,
        adjust=False
    ).mean()

    avg_loss = loss.ewm(
        alpha=1 / 14,
        adjust=False
    ).mean()

    rs = avg_gain / avg_loss.replace(0, float("nan"))

    df["rsi"] = 100 - (100 / (1 + rs))
    df["rsi"] = df["rsi"].fillna(50)

    ema12 = df["close"].ewm(
        span=12,
        adjust=False
    ).mean()

    ema26 = df["close"].ewm(
        span=26,
        adjust=False
    ).mean()

    df["macd"] = ema12 - ema26

    df["macd_signal"] = df["macd"].ewm(
        span=9,
        adjust=False
    ).mean()

    previous_close = df["close"].shift(1)

    true_range = pd.concat([
        df["high"] - df["low"],
        (df["high"] - previous_close).abs(),
        (df["low"] - previous_close).abs()
    ], axis=1).max(axis=1)

    df["atr"] = true_range.rolling(14).mean()

    return df


# ==========================================
# MARKET ANALYSIS
# ==========================================

def analyze_market():
    frames = {}

    for interval in ["1min", "5min", "15min"]:
        candles = fetch_candles(interval)

        if candles is None:
            return None

        frames[interval] = add_indicators(candles)

    one = frames["1min"].iloc[-1]
    five = frames["5min"].iloc[-1]
    fifteen = frames["15min"].iloc[-1]

    buy_score = 0
    sell_score = 0

    # 15-minute trend
    if fifteen["ema20"] > fifteen["ema50"]:
        buy_score += 1
    elif fifteen["ema20"] < fifteen["ema50"]:
        sell_score += 1

    # 5-minute trend
    if five["ema20"] > five["ema50"]:
        buy_score += 1
    elif five["ema20"] < five["ema50"]:
        sell_score += 1

    # 1-minute trend
    if one["ema9"] > one["ema20"]:
        buy_score += 1
    elif one["ema9"] < one["ema20"]:
        sell_score += 1

    # MACD
    if one["macd"] > one["macd_signal"]:
        buy_score += 1
    elif one["macd"] < one["macd_signal"]:
        sell_score += 1

    # RSI
    if 50 <= one["rsi"] <= 68:
        buy_score += 1
    elif 32 <= one["rsi"] <= 50:
        sell_score += 1

    atr = float(one["atr"])

    if pd.isna(atr) or atr <= 0:
        return None

    candle_time = str(
        frames["1min"].iloc[-1]["datetime"]
    )

    if (
        buy_score >= MIN_SCORE
        and five["ema20"] > five["ema50"]
        and fifteen["ema20"] > fifteen["ema50"]
    ):
        direction = "BUY"
        score = buy_score

    elif (
        sell_score >= MIN_SCORE
        and five["ema20"] < five["ema50"]
        and fifteen["ema20"] < fifteen["ema50"]
    ):
        direction = "SELL"
        score = sell_score

    else:
        return None

    return {
        "direction": direction,
        "score": score,
        "rsi": float(one["rsi"]),
        "atr": atr,
        "candle_time": candle_time
    }


# ==========================================
# LIVE PRICE - WEBSOCKET
# ==========================================

def on_ws_message(ws, message):
    global latest_price, latest_price_time

    try:
        data = json.loads(message)

        if "price" not in data:
            return

        price = float(data["price"])

        with lock:
            latest_price = price
            latest_price_time = time.time()
            price_ticks.append((time.time(), price))

    except Exception:
        logging.exception("WebSocket message error")


def on_ws_error(ws, error):
    logging.error("WebSocket error: %s", error)


def on_ws_close(ws, code, message):
    logging.warning("WebSocket disconnected: %s", message)


def on_ws_open(ws):
    payload = {
        "action": "subscribe",
        "params": {
            "symbols": SYMBOL
        }
    }

    ws.send(json.dumps(payload))
    logging.info("Subscribed to %s", SYMBOL)


def websocket_worker():
    while True:
        try:
            url = f"{'wss://ws.twelvedata.com/v1/quotes/price'}?apikey={API_KEY}"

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
            logging.exception("WebSocket worker failed")

        time.sleep(5)


def get_live_price():
    with lock:
        if latest_price is None:
            return None

        if time.time() - latest_price_time > 15:
            return None

        return latest_price


# ==========================================
# SIGNAL CREATION
# ==========================================

def calculate_levels(direction, entry, atr):
    if direction == "BUY":
        sl = entry - SL_ATR_MULTIPLIER * atr
        tp = entry + TP_ATR_MULTIPLIER * atr
    else:
        sl = entry + SL_ATR_MULTIPLIER * atr
        tp = entry - TP_ATR_MULTIPLIER * atr

    return sl, tp


def create_signal(analysis, entry):
    now = datetime.now(timezone.utc)

    deadline = now + timedelta(
        seconds=SIGNAL_EXPIRY_SECONDS
    )

    direction = analysis["direction"]

    sl, tp = calculate_levels(
        direction,
        entry,
        analysis["atr"]
    )

    with db() as con:
        # Do not create another signal for the same candle.
        existing = con.execute("""
            SELECT id FROM signals
            WHERE candle_time = ?
        """, (analysis["candle_time"],)).fetchone()

        if existing:
            return None

        cursor = con.execute("""
            INSERT INTO signals(
                created_at,
                direction,
                entry,
                deadline,
                score,
                status,
                sl,
                tp,
                candle_time
            )
            VALUES (?, ?, ?, ?, ?, 'PENDING', ?, ?, ?)
        """, (
            now.isoformat(),
            direction,
            entry,
            deadline.isoformat(),
            analysis["score"],
            sl,
            tp,
            analysis["candle_time"]
        ))

        con.commit()

        return {
            "id": cursor.lastrowid,
            "entry": entry,
            "sl": sl,
            "tp": tp
        }


# ==========================================
# RESULT CHECKER
# ==========================================

def check_results():
    price = get_live_price()

    if price is None:
        return

    now = datetime.now(timezone.utc)

    with db() as con:
        pending = con.execute("""
            SELECT * FROM signals
            WHERE status = 'PENDING'
        """).fetchall()

        for signal in pending:
            direction = signal["direction"]
            sl = signal["sl"]
            tp = signal["tp"]

            result = None

            if direction == "BUY":
                if price <= sl:
                    result = "LOSS"
                elif price >= tp:
                    result = "WIN"

            elif direction == "SELL":
                if price >= sl:
                    result = "LOSS"
                elif price <= tp:
                    result = "WIN"

            deadline = datetime.fromisoformat(
                signal["deadline"]
            )

            # If neither SL nor TP is reached by expiry,
            # classify it as EXPIRED, not WIN or LOSS.
            if result is None and now >= deadline:
                result = "EXPIRED"

            if result:
                con.execute("""
                    UPDATE signals
                    SET status = ?,
                        exit_price = ?,
                        result_time = ?
                    WHERE id = ?
                """, (
                    result,
                    price,
                    now.isoformat(),
                    signal["id"]
                ))

                if chat_id:
                    emoji = {
                        "WIN": "🟢",
                        "LOSS": "🔴",
                        "EXPIRED": "⚪"
                    }[result]

                    try:
                        bot.send_message(
                            chat_id,
                            f"{emoji} Արդյունք #{signal['id']}\n"
                            f"Արդյունք՝ {result}\n"
                            f"Մուտք՝ {signal['entry']:.5f}\n"
                            f"Ելք՝ {price:.5f}"
                        )
                    except Exception:
                        logging.exception(
                            "Could not send result notification"
                        )

        con.commit()


# ==========================================
# AUTOMATIC SIGNAL WORKER
# ==========================================

def automatic_worker():
    global last_signal_time, last_signal_candle

    while True:
        try:
            check_results()

            if not auto_enabled or not chat_id:
                time.sleep(3)
                continue

            if time.time() - last_signal_time < SIGNAL_COOLDOWN:
                time.sleep(3)
                continue

            analysis = analyze_market()

            if analysis is None:
                time.sleep(10)
                continue

            if analysis["candle_time"] == last_signal_candle:
                time.sleep(5)
                continue

            price = get_live_price()

            if price is None:
                time.sleep(5)
                continue

            signal = create_signal(analysis, price)

            if signal is None:
                last_signal_candle = analysis["candle_time"]
                time.sleep(5)
                continue

            last_signal_time = time.time()
            last_signal_candle = analysis["candle_time"]

            bot.send_message(
                chat_id,
                f"📊 GPT TRADER AI PRO V4\n\n"
                f"Սիգնալ #{signal['id']}\n"
                f"Ուղղություն՝ {analysis['direction']}\n"
                f"Մուտք՝ {signal['entry']:.5f}\n"
                f"Stop Loss՝ {signal['sl']:.5f}\n"
                f"Take Profit՝ {signal['tp']:.5f}\n"
                f"Տեխնիկական պայմաններ՝ {analysis['score']}/5\n"
                f"RSI՝ {analysis['rsi']:.1f}\n"
                f"Ժամկետ՝ {SIGNAL_EXPIRY_SECONDS} վրկ\n\n"
                f"⚠️ Demo ազդանշան է։ Շահույթի երաշխիք չէ։"
            )

        except Exception:
            logging.exception("Automatic worker error")

        time.sleep(5)


# ==========================================
# TELEGRAM COMMANDS
# ==========================================

@bot.message_handler(commands=["start"])
def start(message):
    global chat_id

    chat_id = message.chat.id
    save_setting("chat_id", chat_id)

    bot.reply_to(
        message,
        "Բարի գալուստ GPT Trader AI PRO V4 🤖\n\n"
        "EUR/USD Demo համակարգը պատրաստ է։\n\n"
        "/price - Գին\n"
        "/signal - Վերլուծություն\n"
        "/status - Կարգավիճակ\n"
        "/stats - Վիճակագրություն\n"
        "/history - Պատմություն\n"
        "/resume - Միացնել ավտոմատը\n"
        "/pause - Անջատել ավտոմատը"
    )


@bot.message_handler(commands=["price"])
def price_command(message):
    price = get_live_price()

    if price is None:
        bot.reply_to(
            message,
            "Գինը դեռ հասանելի չէ։ Սպասիր մի քանի վայրկյան։"
        )
        return

    bot.reply_to(
        message,
        f"💱 EUR/USD՝ {price:.5f}"
    )


@bot.message_handler(commands=["signal"])
def signal_command(message):
    bot.send_message(
        message.chat.id,
        "Վերլուծում եմ շուկան..."
    )

    analysis = analyze_market()

    if analysis is None:
        bot.send_message(
            message.chat.id,
            "⚪ Հստակ ազդանշան չկա։ Սպասում ենք։"
        )
        return

    price = get_live_price()

    if price is None:
        bot.send_message(
            message.chat.id,
            "Ուղիղ գինը հասանելի չէ։"
        )
        return

    sl, tp = calculate_levels(
        analysis["direction"],
        price,
        analysis["atr"]
    )

    bot.send_message(
        message.chat.id,
        f"📊 Շուկայի վերլուծություն\n\n"
        f"Ուղղություն՝ {analysis['direction']}\n"
        f"Գին՝ {price:.5f}\n"
        f"Stop Loss՝ {sl:.5f}\n"
        f"Take Profit՝ {tp:.5f}\n"
        f"Տեխնիկական պայմաններ՝ {analysis['score']}/5\n"
        f"RSI՝ {analysis['rsi']:.1f}\n\n"
        f"⚠️ Demo վերլուծություն է։"
    )


@bot.message_handler(commands=["status"])
def status_command(message):
    price = get_live_price()

    with db() as con:
        pending = con.execute("""
            SELECT COUNT(*) AS total
            FROM signals
            WHERE status='PENDING'
        """).fetchone()["total"]

    price_text = (
        f"{price:.5f}"
        if price is not None
        else "Անհասանելի"
    )

    bot.reply_to(
        message,
        f"🤖 GPT TRADER AI PRO V4\n\n"
        f"Ռեժիմ՝ DEMO\n"
        f"Ավտոմատ՝ {'ON' if auto_enabled else 'OFF'}\n"
        f"EUR/USD՝ {price_text}\n"
        f"Սպասվող ազդանշաններ՝ {pending}"
    )


@bot.message_handler(commands=["resume"])
def resume_command(message):
    global auto_enabled, chat_id

    chat_id = message.chat.id
    auto_enabled = True

    save_setting("chat_id", chat_id)
    save_setting("auto_enabled", "1")

    bot.reply_to(
        message,
        "▶️ Ավտոմատ Demo ազդանշանները միացված են։"
    )


@bot.message_handler(commands=["pause"])
def pause_command(message):
    global auto_enabled

    auto_enabled = False
    save_setting("auto_enabled", "0")

    bot.reply_to(
        message,
        "⏸ Ավտոմատ ազդանշանները անջատված են։"
    )


@bot.message_handler(commands=["stats"])
def stats_command(message):
    with db() as con:
        rows = con.execute("""
            SELECT status, COUNT(*) AS total
            FROM signals
            GROUP BY status
        """).fetchall()

    stats = {
        row["status"]: row["total"]
        for row in rows
    }

    wins = stats.get("WIN", 0)
    losses = stats.get("LOSS", 0)
    expired = stats.get("EXPIRED", 0)
    pending = stats.get("PENDING", 0)

    decided = wins + losses

    win_rate = (
        wins / decided * 100
        if decided > 0
        else 0
    )

    total = sum(stats.values())

    bot.reply_to(
        message,
        f"📈 GPT TRADER AI PRO V4\n"
        f"DEMO ՎԻՃԱԿԱԳՐՈՒԹՅՈՒՆ\n\n"
        f"🟢 WIN՝ {wins}\n"
        f"🔴 LOSS՝ {losses}\n"
        f"⚪ EXPIRED՝ {expired}\n"
        f"🕒 PENDING՝ {pending}\n"
        f"Ընդհանուր՝ {total}\n\n"
        f"WIN տոկոս՝ {win_rate:.1f}%\n"
        f"Հաշվարկ՝ WIN / (WIN + LOSS)\n\n"
        f"⚠️ Demo արդյունքներ են։"
    )


@bot.message_handler(commands=["history"])
def history_command(message):
    with db() as con:
        rows = con.execute("""
            SELECT id, direction, status, entry, exit_price
            FROM signals
            ORDER BY id DESC
            LIMIT 10
        """).fetchall()

    if not rows:
        bot.reply_to(
            message,
            "Պատմությունը դեռ դատարկ է։"
        )
        return

    lines = ["📜 Վերջին 10 ազդանշանները\n"]

    for row in rows:
        exit_price = (
            f"{row['exit_price']:.5f}"
            if row["exit_price"] is not None
            else "—"
        )

        lines.append(
            f"#{row['id']} {row['direction']} | {row['status']}\n"
            f"Մուտք՝ {row['entry']:.5f}\n"
            f"Ելք՝ {exit_price}"
        )

    bot.reply_to(
        message,
        "\n\n".join(lines)
    )


# ==========================================
# STARTUP
# ==========================================

def main():
    global auto_enabled

    init_database()

    # Safe startup: automatic signals stay OFF.
    auto_enabled = False

    threading.Thread(
        target=websocket_worker,
        daemon=True
    ).start()

    threading.Thread(
        target=automatic_worker,
        daemon=True
    ).start()

    logging.info("GPT TRADER AI PRO V4 started")

    bot.remove_webhook()

    bot.infinity_polling(
        skip_pending=True,
        timeout=30,
        long_polling_timeout=25
    )


if __name__ == "__main__":
    main()
