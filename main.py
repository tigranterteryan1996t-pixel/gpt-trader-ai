 
import os
import time
import sqlite3
import logging
import threading
from datetime import datetime, timezone, timedelta

import requests
import pandas as pd
import telebot


# ==========================================
# GPT TRADER AI PRO V5
# ==========================================

TOKEN = os.getenv("BOT_TOKEN")
API_KEY = os.getenv("TWELVE_DATA_API_KEY")

SYMBOL = "EUR/USD"
DB_PATH = os.getenv("DB_PATH", "trader.db")

API_INTERVAL = 60
API_URL = "https://api.twelvedata.com/time_series"

MIN_SCORE = 4
SIGNAL_COOLDOWN = 300
SIGNAL_EXPIRY = 900

SL_ATR = 1.5
TP_ATR = 2.0

if not TOKEN:
    raise RuntimeError("BOT_TOKEN is missing")

if not API_KEY:
    raise RuntimeError("TWELVE_DATA_API_KEY is missing")


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

logger = logging.getLogger("GPT_TRADER_V5")

bot = telebot.TeleBot(TOKEN)

db_lock = threading.Lock()
data_lock = threading.Lock()

latest_data = None
latest_price = None
last_api_success = None
last_api_error = None
next_api_request = 0
last_signal_candle = None
auto_enabled = False
chat_id = None


# ==========================================
# DATABASE
# ==========================================

def db():
    return sqlite3.connect(DB_PATH, timeout=20)


def init_db():
    global auto_enabled, chat_id

    with db_lock:
        conn = db()
        cur = conn.cursor()

        cur.execute("""
        CREATE TABLE IF NOT EXISTS signals (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            direction TEXT,
            entry REAL,
            sl REAL,
            tp REAL,
            score INTEGER,
            status TEXT DEFAULT 'PENDING',
            created_at TEXT,
            expires_at TEXT,
            candle_time TEXT
        )
        """)

        cur.execute("""
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT
        )
        """)

        cur.execute("""
        INSERT OR IGNORE INTO settings(key,value)
        VALUES('auto_enabled','0')
        """)

        cur.execute("""
        INSERT OR IGNORE INTO settings(key,value)
        VALUES('chat_id','')
        """)

        conn.commit()

        # Automatic mode starts OFF after every restart.
        cur.execute("""
        UPDATE settings SET value='0'
        WHERE key='auto_enabled'
        """)

        conn.commit()

        cur.execute("SELECT value FROM settings WHERE key='chat_id'")
        row = cur.fetchone()

        if row and row[0]:
            chat_id = int(row[0])

        conn.close()


def save_setting(key, value):
    with db_lock:
        conn = db()
        conn.execute("""
        INSERT OR REPLACE INTO settings(key,value)
        VALUES(?,?)
        """, (key, str(value)))
        conn.commit()
        conn.close()


def save_chat(cid):
    global chat_id
    chat_id = cid
    save_setting("chat_id", cid)


# ==========================================
# API
# ==========================================

def fetch_candles():
    global last_api_success, last_api_error
    global next_api_request, latest_data, latest_price

    now = time.time()

    if now < next_api_request:
        return None

    params = {
        "symbol": SYMBOL,
        "interval": "1min",
        "outputsize": 200,
        "apikey": API_KEY,
        "timezone": "UTC"
    }

    try:
        response = requests.get(
            API_URL,
            params=params,
            timeout=20
        )

        if response.status_code == 429:
            retry = response.headers.get("Retry-After")
            try:
                wait = max(60, int(retry)) if retry else 120
            except ValueError:
                wait = 120

            next_api_request = time.time() + wait
            last_api_error = "429: API սահմանաչափը լրացել է"
            logger.warning(
                "API rate limit. Waiting %s seconds", wait
            )
            return None

        response.raise_for_status()
        data = response.json()

        if "values" not in data:
            message = data.get("message", "Unknown API response")
            last_api_error = str(message)
            logger.error("API response error: %s", message)

            if "limit" in str(message).lower():
                next_api_request = time.time() + 120

            return None

        df = pd.DataFrame(data["values"])

        if df.empty:
            last_api_error = "API-ն դատարկ տվյալներ է վերադարձրել"
            return None

        df["datetime"] = pd.to_datetime(
            df["datetime"], utc=True
        )

        for col in ["open", "high", "low", "close"]:
            df[col] = pd.to_numeric(df[col], errors="coerce")

        df = df.dropna()
        df = df.sort_values("datetime")
        df = df.set_index("datetime")

        # Exclude the currently forming 1-minute candle.
        current_minute = pd.Timestamp.now(
            tz="UTC"
        ).floor("min")

        df = df[df.index < current_minute]

        if len(df) < 60:
            last_api_error = "Բավարար մոմեր դեռ չկան"
            return None

        last_api_success = datetime.now(
            timezone.utc
        ).isoformat()

        last_api_error = None
        next_api_request = time.time() + API_INTERVAL

        latest_price = float(df["close"].iloc[-1])
        latest_data = df

        logger.info(
            "Market data updated: %s candles, price %.5f",
            len(df), latest_price
        )

        return df

    except requests.exceptions.Timeout:
        last_api_error = "API timeout"
        next_api_request = time.time() + 60
        logger.exception("API timeout")
        return None

    except requests.exceptions.RequestException as e:
        last_api_error = str(e)
        next_api_request = time.time() + 60
        logger.exception("API request failed")
        return None

    except Exception as e:
        last_api_error = str(e)
        next_api_request = time.time() + 60
        logger.exception("Candle processing failed")
        return None


# ==========================================
# TIMEFRAME CONVERSION
# ==========================================

def resample_candles(df, minutes):
    rule = f"{minutes}min"

    result = df.resample(
        rule,
        label="left",
        closed="left"
    ).agg({
        "open": "first",
        "high": "max",
        "low": "min",
        "close": "last"
    }).dropna()

    now = pd.Timestamp.now(tz="UTC").floor("min")

    # Keep only fully closed candles.
    result = result[
        result.index + pd.Timedelta(minutes=minutes) <= now
    ]

    return result


# ==========================================
# INDICATORS
# ==========================================

def add_indicators(df):
    df = df.copy()

    df["ema9"] = df["close"].ewm(
        span=9, adjust=False
    ).mean()

    df["ema20"] = df["close"].ewm(
        span=20, adjust=False
    ).mean()

    df["ema50"] = df["close"].ewm(
        span=50, adjust=False
    ).mean()

    delta = df["close"].diff()

    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = gain.ewm(
        alpha=1/14, adjust=False
    ).mean()

    avg_loss = loss.ewm(
        alpha=1/14, adjust=False
    ).mean()

    rs = avg_gain / avg_loss.replace(0, float("nan"))

    df["rsi"] = 100 - (100 / (1 + rs))
    df["rsi"] = df["rsi"].fillna(50)

    ema12 = df["close"].ewm(
        span=12, adjust=False
    ).mean()

    ema26 = df["close"].ewm(
        span=26, adjust=False
    ).mean()

    df["macd"] = ema12 - ema26
    df["macd_signal"] = df["macd"].ewm(
        span=9, adjust=False
    ).mean()

    previous_close = df["close"].shift(1)

    tr = pd.concat([
        df["high"] - df["low"],
        (df["high"] - previous_close).abs(),
        (df["low"] - previous_close).abs()
    ], axis=1).max(axis=1)

    df["atr"] = tr.rolling(14).mean()

    return df


# ==========================================
# MARKET ANALYSIS
# ==========================================

def analyze_market(raw):
    if raw is None or len(raw) < 60:
        return None

    one = add_indicators(raw)
    five = add_indicators(resample_candles(raw, 5))
    fifteen = add_indicators(resample_candles(raw, 15))

    if len(five) < 55 or len(fifteen) < 55:
        logger.info("Waiting for more timeframe candles")
        return None

    a = one.iloc[-1]
    b = five.iloc[-1]
    c = fifteen.iloc[-1]

    score_buy = 0
    score_sell = 0

    # 15-minute trend
    if c["ema20"] > c["ema50"]:
        score_buy += 1
    elif c["ema20"] < c["ema50"]:
        score_sell += 1

    # 5-minute trend
    if b["ema20"] > b["ema50"]:
        score_buy += 1
    elif b["ema20"] < b["ema50"]:
        score_sell += 1

    # 1-minute trend
    if a["ema9"] > a["ema20"]:
        score_buy += 1
    elif a["ema9"] < a["ema20"]:
        score_sell += 1

    # MACD
    if a["macd"] > a["macd_signal"]:
        score_buy += 1
    elif a["macd"] < a["macd_signal"]:
        score_sell += 1

    # RSI
    if 50 < a["rsi"] < 70:
        score_buy += 1
    elif 30 < a["rsi"] < 50:
        score_sell += 1

    price = float(a["close"])
    atr = float(a["atr"])

    if pd.isna(atr) or atr <= 0:
        return None

    candle_time = one.index[-1].isoformat()

    logger.info(
        "Analysis BUY=%s SELL=%s RSI=%.2f",
        score_buy, score_sell, a["rsi"]
    )

    if (
        score_buy >= MIN_SCORE
        and c["ema20"] > c["ema50"]
        and b["ema20"] > b["ema50"]
    ):
        return {
            "direction": "BUY",
            "score": score_buy,
            "entry": price,
            "sl": price - SL_ATR * atr,
            "tp": price + TP_ATR * atr,
            "candle_time": candle_time
        }

    if (
        score_sell >= MIN_SCORE
        and c["ema20"] < c["ema50"]
        and b["ema20"] < b["ema50"]
    ):
        return {
            "direction": "SELL",
            "score": score_sell,
            "entry": price,
            "sl": price + SL_ATR * atr,
            "tp": price - TP_ATR * atr,
            "candle_time": candle_time
        }

    return None


# ==========================================
# SIGNAL DATABASE
# ==========================================

def create_signal(signal):
    global last_signal_candle

    if not signal:
        return None

    if signal["candle_time"] == last_signal_candle:
        return None

    with db_lock:
        conn = db()
        cur = conn.cursor()

        cur.execute("""
        SELECT created_at FROM signals
        ORDER BY id DESC LIMIT 1
        """)

        row = cur.fetchone()

        if row:
            try:
                previous = datetime.fromisoformat(row[0])
                elapsed = (
                    datetime.now(timezone.utc) - previous
                ).total_seconds()

                if elapsed < SIGNAL_COOLDOWN:
                    conn.close()
                    return None

            except Exception:
                pass

        created = datetime.now(timezone.utc)
        expires = created + timedelta(seconds=SIGNAL_EXPIRY)

        cur.execute("""
        INSERT INTO signals
        (direction,entry,sl,tp,score,status,
         created_at,expires_at,candle_time)
        VALUES(?,?,?,?,?,'PENDING',?,?,?)
        """, (
            signal["direction"],
            signal["entry"],
            signal["sl"],
            signal["tp"],
            signal["score"],
            created.isoformat(),
            expires.isoformat(),
            signal["candle_time"]
        ))

        signal_id = cur.lastrowid

        conn.commit()
        conn.close()

    last_signal_candle = signal["candle_time"]

    signal["id"] = signal_id
    return signal


def signal_message(s):
    return (
        f"📊 GPT TRADER AI PRO V5\n\n"
        f"Շուկա՝ {SYMBOL}\n"
        f"Ուղղություն՝ {'🟢 BUY' if s['direction'] == 'BUY' else '🔴 SELL'}\n"
        f"Մուտք՝ {s['entry']:.5f}\n"
        f"Stop Loss՝ {s['sl']:.5f}\n"
        f"Take Profit՝ {s['tp']:.5f}\n"
        f"Համընկնում՝ {s['score']}/5\n"
        f"ID՝ #{s['id']}\n\n"
        f"⚠️ DEMO ազդանշան է։ Score-ը շահույթի հավանականություն չէ։"
    )


# ==========================================
# RESULT CHECKING
# ==========================================

def check_results(raw):
    if raw is None or raw.empty:
        return

    now = datetime.now(timezone.utc)

    with db_lock:
        conn = db()
        cur = conn.cursor()

        cur.execute("""
        SELECT id,direction,sl,tp,expires_at
        FROM signals
        WHERE status='PENDING'
        """)

        pending = cur.fetchall()

        for sid, direction, sl, tp, expires_at in pending:
            status = None

            try:
                expiry = datetime.fromisoformat(expires_at)

                # Check candle highs/lows after signal creation.
                cur.execute("""
                SELECT created_at FROM signals WHERE id=?
                """, (sid,))

                created_row = cur.fetchone()
                created = datetime.fromisoformat(created_row[0])

                candles = raw[
                    raw.index >= pd.Timestamp(created)
                ]

                if not candles.empty:
                    if direction == "BUY":
                        hit_sl = (
                            candles["low"] <= float(sl)
                        ).any()

                        hit_tp = (
                            candles["high"] >= float(tp)
                        ).any()
                    else:
                        hit_sl = (
                            candles["high"] >= float(sl)
                        ).any()

                        hit_tp = (
                            candles["low"] <= float(tp)
                        ).any()

                    # Conservative treatment if both levels
                    # are touched in the same observed candle.
                    if hit_sl and hit_tp:
                        status = "LOSS"
                    elif hit_sl:
                        status = "LOSS"
                    elif hit_tp:
                        status = "WIN"

                if status is None and now >= expiry:
                    status = "EXPIRED"

                if status:
                    cur.execute("""
                    UPDATE signals SET status=?
                    WHERE id=?
                    """, (status, sid))

                    logger.info(
                        "Signal #%s result: %s", sid, status
                    )

            except Exception:
                logger.exception(
                    "Could not check signal #%s", sid
                )

        conn.commit()
        conn.close()


# ==========================================
# WORKER
# ==========================================

def worker():
    global auto_enabled

    logger.info("V5 worker started")

    while True:
        try:
            raw = fetch_candles()

            if raw is not None:
                check_results(raw)

                if auto_enabled and chat_id:
                    signal = analyze_market(raw)

                    if signal:
                        created = create_signal(signal)

                        if created:
                            bot.send_message(
                                chat_id,
                                signal_message(created)
                            )

            time.sleep(5)

        except Exception:
            logger.exception("Worker error")
            time.sleep(10)


# ==========================================
# TELEGRAM COMMANDS
# ==========================================

@bot.message_handler(commands=["start", "help"])
def start(message):
    save_chat(message.chat.id)

    bot.reply_to(
        message,
        "🤖 GPT TRADER AI PRO V5\n\n"
        "/price - Գին\n"
        "/signal - Վերլուծություն\n"
        "/status - Վիճակ\n"
        "/stats - Վիճակագրություն\n"
        "/history - Պատմություն\n"
        "/resume - Միացնել ավտոմատը\n"
        "/pause - Անջատել ավտոմատը"
    )


@bot.message_handler(commands=["price"])
def price(message):
    if latest_price is None:
        bot.reply_to(message, "Գինը դեռ հասանելի չէ։")
    else:
        bot.reply_to(
            message,
            f"💱 {SYMBOL}\nԳին՝ {latest_price:.5f}"
        )


@bot.message_handler(commands=["signal"])
def manual_signal(message):
    if latest_data is None:
        bot.reply_to(message, "Շուկայի տվյալները դեռ բեռնվում են։")
        return

    result = analyze_market(latest_data)

    if result:
        bot.reply_to(
            message,
            "📊 Վերլուծության արդյունք\n\n"
            f"Ուղղություն՝ {result['direction']}\n"
            f"Գին՝ {result['entry']:.5f}\n"
            f"SL՝ {result['sl']:.5f}\n"
            f"TP՝ {result['tp']:.5f}\n"
            f"Score՝ {result['score']}/5\n\n"
            "⚠️ Սա DEMO վերլուծություն է։"
        )
    else:
        bot.reply_to(
            message,
            "⏳ Հստակ ազդանշանի պայմանները դեռ չեն համընկել։"
        )


@bot.message_handler(commands=["status"])
def status(message):
    global last_api_success, last_api_error

    if last_api_success:
        api_state = "🟢 Տվյալները թարմացվել են"
    elif last_api_error:
        api_state = "🔴 " + last_api_error
    else:
        api_state = "🟡 Սպասում ենք տվյալներին"

    bot.reply_to(
        message,
        "🤖 GPT TRADER AI PRO V5\n\n"
        "Ռեժիմ՝ DEMO\n"
        f"Ավտոմատ՝ {'ON' if auto_enabled else 'OFF'}\n"
        f"Շուկա՝ {SYMBOL}\n"
        f"Գին՝ {latest_price if latest_price else 'Սպասում ենք'}\n"
        f"API՝ {api_state}\n"
        f"Վերջին թարմացում՝ {last_api_success or 'Չկա'}"
    )


@bot.message_handler(commands=["resume"])
def resume(message):
    global auto_enabled

    save_chat(message.chat.id)
    auto_enabled = True
    save_setting("auto_enabled", "1")

    bot.reply_to(
        message,
        "▶️ Ավտոմատ DEMO ռեժիմը միացված է։"
    )


@bot.message_handler(commands=["pause"])
def pause(message):
    global auto_enabled

    auto_enabled = False
    save_setting("auto_enabled", "0")

    bot.reply_to(
        message,
        "⏸ Ավտոմատ ռեժիմն անջատված է։"
    )


@bot.message_handler(commands=["stats"])
def stats(message):
    with db_lock:
        conn = db()
        cur = conn.cursor()

        cur.execute("""
        SELECT status, COUNT(*)
        FROM signals
        GROUP BY status
        """)

        rows = dict(cur.fetchall())
        conn.close()

    wins = rows.get("WIN", 0)
    losses = rows.get("LOSS", 0)
    expired = rows.get("EXPIRED", 0)
    pending = rows.get("PENDING", 0)

    total = wins + losses
    rate = wins / total * 100 if total else 0

    bot.reply_to(
        message,
        "📈 GPT TRADER AI PRO V5\n"
        "DEMO ՎԻՃԱԿԱԳՐՈՒԹՅՈՒՆ\n\n"
        f"WIN՝ {wins}\n"
        f"LOSS՝ {losses}\n"
        f"EXPIRED՝ {expired}\n"
        f"PENDING՝ {pending}\n"
        f"Ավարտված՝ {total}\n"
        f"WIN տոկոս՝ {rate:.1f}%\n\n"
        "Հաշվարկ՝ WIN / (WIN + LOSS)\n"
        "⚠️ Demo արդյունքները չեն երաշխավորում ապագա արդյունքները։"
    )


@bot.message_handler(commands=["history"])
def history(message):
    with db_lock:
        conn = db()
        cur = conn.cursor()

        cur.execute("""
        SELECT id,direction,entry,status,score
        FROM signals
        ORDER BY id DESC LIMIT 10
        """)

        rows = cur.fetchall()
        conn.close()

    if not rows:
        bot.reply_to(message, "Պատմությունը դեռ դատարկ է։")
        return

    lines = ["📜 Վերջին 10 ազդանշանները\n"]

    for sid, direction, entry, result, score in rows:
        lines.append(
            f"#{sid} {direction} | {entry:.5f} | "
            f"{result} | {score}/5"
        )

    bot.reply_to(message, "\n".join(lines))


# ==========================================
# START
# ==========================================

def main():
    global auto_enabled

    init_db()

    auto_enabled = False

    threading.Thread(
        target=worker,
        daemon=True
    ).start()

    logger.info("GPT TRADER AI PRO V5 started")

    bot.remove_webhook()

    bot.infinity_polling(
        skip_pending=True,
        timeout=30,
        long_polling_timeout=25
    )


if __name__ == "__main__":
    main()
