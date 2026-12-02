 
import os
import re
import time
import sqlite3
import logging
import threading
from datetime import datetime, timezone, timedelta

import requests
import pandas as pd
import telebot


# ==========================================
# GPT TRADER AI PRO V5.4
# DEMO VERSION
# ==========================================

TOKEN = os.getenv("BOT_TOKEN")
API_KEY = os.getenv("TWELVE_DATA_API_KEY")
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")

SYMBOL = "EUR/USD"
API_URL = "https://api.twelvedata.com/time_series"

API_INTERVAL = 300
API_OUTPUTSIZE = 100
API_CANDLE_INTERVAL = "5min"
REQUEST_TIMEOUT = 20

SIGNAL_COOLDOWN = 300
SIGNAL_EXPIRY_MINUTES = 15
MAX_CANDLE_AGE_SECONDS = 720
MIN_SCORE = 6

DAILY_RESET_BUFFER_SECONDS = 90
RATE_LIMIT_BACKOFF_SECONDS = 900
MAX_BACKOFF_SECONDS = 3600

DB_PATH = os.getenv("DB_PATH", "trader.db")

if not TOKEN:
    raise RuntimeError("BOT_TOKEN is missing")

if not API_KEY:
    raise RuntimeError("TWELVE_DATA_API_KEY is missing")


# ==========================================
# LOGGING
# ==========================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

logger = logging.getLogger("GPT_TRADER_AI_PRO")


# ==========================================
# BOT AND GLOBAL STATE
# ==========================================

bot = telebot.TeleBot(TOKEN, threaded=True)

api_lock = threading.Lock()
signal_lock = threading.Lock()

market_data = None
last_api_request = 0
last_api_success = 0
api_backoff_until = 0
api_backoff_seconds = 120

last_signal_time = 0
last_price = None
last_market_update = None

bot_running = True
auto_mode = True


# ==========================================
# DATABASE
# ==========================================

def get_connection():
    conn = sqlite3.connect(
        DB_PATH,
        timeout=30,
        check_same_thread=False
    )
    conn.row_factory = sqlite3.Row
    return conn


def init_database():
    conn = get_connection()

    conn.execute("""
        CREATE TABLE IF NOT EXISTS signals (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            symbol TEXT NOT NULL,
            direction TEXT NOT NULL,
            entry REAL NOT NULL,
            stop_loss REAL NOT NULL,
            take_profit REAL NOT NULL,
            score INTEGER NOT NULL,
            candle_time TEXT,
            created_at TEXT NOT NULL,
            expires_at TEXT NOT NULL,
            result TEXT DEFAULT 'PENDING',
            exit_price REAL
        )
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )
    """)

    conn.commit()
    conn.close()

    logger.info("Database initialized")


def save_setting(key, value):
    conn = get_connection()

    conn.execute("""
        INSERT INTO settings(key, value)
        VALUES (?, ?)
        ON CONFLICT(key)
        DO UPDATE SET value=excluded.value
    """, (key, str(value)))

    conn.commit()
    conn.close()


def get_setting(key, default=None):
    conn = get_connection()

    row = conn.execute(
        "SELECT value FROM settings WHERE key=?",
        (key,)
    ).fetchone()

    conn.close()

    return row["value"] if row else default


# ==========================================
# TIME HELPERS
# ==========================================

def utc_now():
    return datetime.now(timezone.utc)


def utc_string(value=None):
    return (value or utc_now()).isoformat()


def seconds_until_utc_reset():
    now = utc_now()

    next_midnight = (
        now.replace(
            hour=0,
            minute=0,
            second=0,
            microsecond=0
        ) + timedelta(days=1)
    )

    return (
        next_midnight - now
    ).total_seconds() + DAILY_RESET_BUFFER_SECONDS


# ==========================================
# API ERROR HANDLING
# ==========================================

def pause_until_daily_reset():
    global api_backoff_until

    wait_seconds = seconds_until_utc_reset()

    api_backoff_until = time.time() + wait_seconds

    logger.error(
        "Daily API quota may be exhausted. "
        "Requests paused until next UTC day."
    )


# ==========================================
# MARKET DATA
# ==========================================

def fetch_candles(force=False):
    global market_data
    global last_api_request
    global last_api_success
    global api_backoff_until
    global api_backoff_seconds
    global last_price
    global last_market_update

    with api_lock:

        now = time.time()

        if now < api_backoff_until:
            logger.warning(
                "API paused for %s seconds",
                int(api_backoff_until - now)
            )
            return market_data

        if (
            not force
            and market_data is not None
            and now - last_api_request < API_INTERVAL
        ):
            return market_data

        last_api_request = now

        params = {
            "symbol": SYMBOL,
            "interval": API_CANDLE_INTERVAL,
            "outputsize": API_OUTPUTSIZE,
            "apikey": API_KEY,
            "format": "JSON",
            "timezone": "UTC"
        }

        try:
            response = requests.get(
                API_URL,
                params=params,
                timeout=REQUEST_TIMEOUT
            )

            if response.status_code == 429:

                try:
                    error_data = response.json()
                    message = str(
                        error_data.get("message", "")
                    )
                except ValueError:
                    message = ""

                lowered = message.lower()

                if (
                    "minute" in lowered
                    or "per minute" in lowered
                ):
                    api_backoff_until = (
                        time.time()
                        + RATE_LIMIT_BACKOFF_SECONDS
                    )

                    logger.warning(
                        "API minute limit reached. "
                        "Pausing for 15 minutes."
                    )
                else:
                    pause_until_daily_reset()

                return market_data

            response.raise_for_status()

            data = response.json()

            if "values" not in data:

                message = str(
                    data.get("message", "Unknown API error")
                )

                lowered = message.lower()

                logger.error(
                    "Twelve Data API error: %s",
                    message[:200]
                )

                if (
                    "credit" in lowered
                    or "run out" in lowered
                    or "daily" in lowered
                    or "limit reached" in lowered
                ):
                    pause_until_daily_reset()

                else:
                    api_backoff_until = (
                        time.time() + api_backoff_seconds
                    )

                    api_backoff_seconds = min(
                        api_backoff_seconds * 2,
                        MAX_BACKOFF_SECONDS
                    )

                return market_data

            df = pd.DataFrame(data["values"])

            if df.empty:
                logger.warning("Empty market data")
                return market_data

            df["datetime"] = pd.to_datetime(
                df["datetime"],
                utc=True
            )

            for col in ["open", "high", "low", "close"]:
                df[col] = pd.to_numeric(
                    df[col],
                    errors="coerce"
                )

            df = df.dropna(
                subset=["open", "high", "low", "close"]
            )

            df = df.sort_values("datetime")
            df = df.set_index("datetime")

            if len(df) < 60:
                logger.warning("Not enough candles")
                return market_data

            market_data = df

            last_price = float(
                df["close"].iloc[-1]
            )

            last_market_update = utc_now()
            last_api_success = time.time()

            api_backoff_seconds = 120
            api_backoff_until = 0

            logger.info(
                "Market data updated: %s candles",
                len(df)
            )

            return market_data

        except requests.RequestException as exc:

            status = getattr(
                getattr(exc, "response", None),
                "status_code",
                "unknown"
            )

            logger.error(
                "API request failed. HTTP status: %s",
                status
            )

            api_backoff_until = (
                time.time() + api_backoff_seconds
            )

            api_backoff_seconds = min(
                api_backoff_seconds * 2,
                MAX_BACKOFF_SECONDS
            )

            return market_data

        except Exception:
            logger.exception(
                "Unexpected market data error"
            )
            return market_data


def is_data_fresh():

    if market_data is None or last_market_update is None:
        return False

    age = (
        utc_now() - last_market_update
    ).total_seconds()

    return age <= MAX_CANDLE_AGE_SECONDS


# ==========================================
# TECHNICAL INDICATORS
# ==========================================

def add_indicators(df):

    data = df.copy()

    data["ema9"] = data["close"].ewm(
        span=9,
        adjust=False
    ).mean()

    data["ema21"] = data["close"].ewm(
        span=21,
        adjust=False
    ).mean()

    data["ema50"] = data["close"].ewm(
        span=50,
        adjust=False
    ).mean()

    delta = data["close"].diff()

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

    rs = avg_gain / avg_loss.replace(
        0,
        0.0000001
    )

    data["rsi"] = 100 - (
        100 / (1 + rs)
    )

    high_low = data["high"] - data["low"]

    high_close = (
        data["high"] - data["close"].shift()
    ).abs()

    low_close = (
        data["low"] - data["close"].shift()
    ).abs()

    tr = pd.concat(
        [high_low, high_close, low_close],
        axis=1
    ).max(axis=1)

    data["atr"] = tr.rolling(14).mean()

    ema12 = data["close"].ewm(
        span=12,
        adjust=False
    ).mean()

    ema26 = data["close"].ewm(
        span=26,
        adjust=False
    ).mean()

    data["macd"] = ema12 - ema26

    data["macd_signal"] = data["macd"].ewm(
        span=9,
        adjust=False
    ).mean()

    return data.dropna()


# ==========================================
# MARKET ANALYSIS
# ==========================================

def analyze_market():

    if market_data is None or not is_data_fresh():
        return None

    try:

        df = add_indicators(market_data)

        if len(df) < 5:
            return None

        current = df.iloc[-1]
        previous = df.iloc[-2]

        buy_score = 0
        sell_score = 0

        reasons = []

        if current["ema9"] > current["ema21"]:
            buy_score += 2
            reasons.append("EMA bullish")
        else:
            sell_score += 2
            reasons.append("EMA bearish")

        if current["ema21"] > current["ema50"]:
            buy_score += 1

        elif current["ema21"] < current["ema50"]:
            sell_score += 1

        if 50 < current["rsi"] < 70:
            buy_score += 1
            reasons.append("RSI bullish")

        elif 30 < current["rsi"] < 50:
            sell_score += 1
            reasons.append("RSI bearish")

        if current["macd"] > current["macd_signal"]:
            buy_score += 2
            reasons.append("MACD bullish")

        else:
            sell_score += 2
            reasons.append("MACD bearish")

        if current["close"] > previous["high"]:
            buy_score += 1
            reasons.append("Price breakout")

        elif current["close"] < previous["low"]:
            sell_score += 1
            reasons.append("Price breakdown")

        if (
            buy_score >= MIN_SCORE
            and buy_score > sell_score
        ):
            direction = "BUY"
            score = buy_score

        elif (
            sell_score >= MIN_SCORE
            and sell_score > buy_score
        ):
            direction = "SELL"
            score = sell_score

        else:
            return None

        entry = float(current["close"])
        atr = float(current["atr"])

        if atr <= 0:
            return None

        if direction == "BUY":
            stop_loss = entry - (atr * 1.2)
            take_profit = entry + (atr * 1.8)

        else:
            stop_loss = entry + (atr * 1.2)
            take_profit = entry - (atr * 1.8)

        return {
            "symbol": SYMBOL,
            "direction": direction,
            "entry": entry,
            "stop_loss": stop_loss,
            "take_profit": take_profit,
            "score": score,
            "candle_time": current.name.isoformat(),
            "reasons": reasons
        }

    except Exception:
        logger.exception("Analysis error")
        return None


# ==========================================
# SIGNAL MANAGEMENT
# ==========================================

def has_pending_signal():

    conn = get_connection()

    row = conn.execute("""
        SELECT id FROM signals
        WHERE result='PENDING'
        LIMIT 1
    """).fetchone()

    conn.close()

    return row is not None


def create_signal(signal):
    global last_signal_time

    with signal_lock:

        now = time.time()

        if now - last_signal_time < SIGNAL_COOLDOWN:
            return None

        if has_pending_signal():
            return None

        conn = get_connection()

        duplicate = conn.execute("""
            SELECT id FROM signals
            WHERE candle_time=?
        """, (signal["candle_time"],)).fetchone()

        if duplicate:
            conn.close()
            return None

        created = utc_now()

        expires = created + timedelta(
            minutes=SIGNAL_EXPIRY_MINUTES
        )

        cur = conn.execute("""
            INSERT INTO signals (
                symbol, direction, entry, stop_loss,
                take_profit, score, candle_time,
                created_at, expires_at, result
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING')
        """, (
            signal["symbol"],
            signal["direction"],
            signal["entry"],
            signal["stop_loss"],
            signal["take_profit"],
            signal["score"],
            signal["candle_time"],
            utc_string(created),
            utc_string(expires)
        ))

        signal_id = cur.lastrowid

        conn.commit()
        conn.close()

        last_signal_time = now
        signal["id"] = signal_id

        return signal


def format_signal(signal):

    return (
        "📊 GPT TRADER AI PRO V5.4 — DEMO\n\n"
        f"{'🟢' if signal['direction'] == 'BUY' else '🔴'} "
        f"{signal['direction']} | {signal['symbol']}\n"
        f"Մուտք՝ {signal['entry']:.5f}\n"
        f"Stop Loss՝ {signal['stop_loss']:.5f}\n"
        f"Take Profit՝ {signal['take_profit']:.5f}\n"
        f"Գնահատական՝ {signal['score']}/8\n"
        f"Signal ID՝ {signal['id']}\n\n"
        "Պատճառներ՝ "
        + ", ".join(signal["reasons"])
        + "\n\n"
        "⚠️ DEMO ազդանշան է, ոչ ֆինանսական խորհուրդ։"
    )


def generate_signal():

    if not auto_mode:
        return None

    if not is_data_fresh():
        return None

    analysis = analyze_market()

    if not analysis:
        return None

    return create_signal(analysis)


# ==========================================
# SIGNAL RESULT CHECK
# ==========================================

def check_results():

    if market_data is None or not is_data_fresh():
        return

    try:

        current_price = float(
            market_data["close"].iloc[-1]
        )

        now = utc_now()

        conn = get_connection()

        rows = conn.execute("""
            SELECT * FROM signals
            WHERE result='PENDING'
        """).fetchall()

        for row in rows:

            direction = row["direction"]

            sl = float(row["stop_loss"])
            tp = float(row["take_profit"])

            result = None

            if direction == "BUY":

                if current_price <= sl:
                    result = "LOSS"

                elif current_price >= tp:
                    result = "WIN"

            else:

                if current_price >= sl:
                    result = "LOSS"

                elif current_price <= tp:
                    result = "WIN"

            if result is None:

                expiry = datetime.fromisoformat(
                    row["expires_at"]
                )

                if now >= expiry:
                    result = "EXPIRED"

            if result:

                conn.execute("""
                    UPDATE signals
                    SET result=?, exit_price=?
                    WHERE id=?
                """, (
                    result,
                    current_price,
                    row["id"]
                ))

                logger.info(
                    "Signal %s completed: %s",
                    row["id"],
                    result
                )

        conn.commit()
        conn.close()

    except Exception:
        logger.exception("Result check error")


# ==========================================
# STATISTICS
# ==========================================

def get_stats():

    conn = get_connection()

    rows = conn.execute("""
        SELECT result, COUNT(*) AS total
        FROM signals
        GROUP BY result
    """).fetchall()

    conn.close()

    stats = {
        "WIN": 0,
        "LOSS": 0,
        "TIE": 0,
        "EXPIRED": 0,
        "PENDING": 0
    }

    for row in rows:
        stats[row["result"]] = row["total"]

    stats["COMPLETED"] = (
        stats["WIN"]
        + stats["LOSS"]
        + stats["TIE"]
        + stats["EXPIRED"]
    )

    return stats


# ==========================================
# TELEGRAM COMMANDS
# ==========================================

@bot.message_handler(commands=["start"])
def start_command(message):

    text = (
        "Բարի գալուստ GPT TRADER AI PRO V5.4\n\n"
        "📊 Զույգ՝ EUR/USD\n"
        "🧪 Ռեժիմ՝ DEMO\n\n"
        "Հրամաններ՝\n"
        "/signal — նոր ազդանշան\n"
        "/price — ընթացիկ գին\n"
        "/stats — վիճակագրություն\n"
        "/status — բոտի վիճակ\n"
        "/auto — միացնել ավտոմատ ռեժիմը\n"
        "/pause — դադարեցնել ազդանշանները\n"
        "/history — վերջին ազդանշանները"
    )

    bot.reply_to(message, text)


@bot.message_handler(commands=["signal"])
def signal_command(message):

    fetch_candles()

    if not is_data_fresh():

        bot.reply_to(
            message,
            "⚠️ Շուկայի տվյալները հասանելի կամ թարմ չեն։"
        )
        return

    if has_pending_signal():

        bot.reply_to(
            message,
            "⏳ Արդեն կա մեկ ակտիվ ազդանշան։"
        )
        return

    analysis = analyze_market()

    if not analysis:

        bot.reply_to(
            message,
            "Այս պահին ուժեղ ազդանշան չկա։ Սպասում ենք։"
        )
        return

    signal = create_signal(analysis)

    if not signal:

        bot.reply_to(
            message,
            "Նոր ազդանշան հնարավոր չէ ստեղծել։ "
            "Ստուգիր cooldown-ը կամ ակտիվ ազդանշանը։"
        )
        return

    bot.reply_to(
        message,
        format_signal(signal)
    )


@bot.message_handler(commands=["price"])
def price_command(message):

    fetch_candles()

    if last_price is None:

        bot.reply_to(
            message,
            "Գինը դեռ հասանելի չէ։"
        )
        return

    updated = (
        last_market_update.strftime(
            "%Y-%m-%d %H:%M:%S UTC"
        )
        if last_market_update
        else "Unknown"
    )

    bot.reply_to(
        message,
        f"💱 {SYMBOL}\n"
        f"Գին՝ {last_price:.5f}\n"
        f"Թարմացվել է՝ {updated}"
    )


@bot.message_handler(commands=["stats"])
def stats_command(message):

    stats = get_stats()

    text = (
        "📈 GPT TRADER AI PRO — ՎԻՃԱԿԱԳՐՈՒԹՅՈՒՆ\n\n"
        f"WIN՝ {stats['WIN']}\n"
        f"LOSS՝ {stats['LOSS']}\n"
        f"TIE՝ {stats['TIE']}\n"
        f"EXPIRED՝ {stats['EXPIRED']}\n"
        f"PENDING՝ {stats['PENDING']}\n\n"
        f"Ընդհանուր ավարտված՝ {stats['COMPLETED']}"
    )

    bot.reply_to(message, text)


@bot.message_handler(commands=["status"])
def status_command(message):

    api_status = (
        "OK"
        if last_api_success
        and time.time() - last_api_success < 900
        else "WAITING"
    )

    data_status = (
        "FRESH"
        if is_data_fresh()
        else "STALE / NO DATA"
    )

    remaining = max(
        0,
        int(api_backoff_until - time.time())
    )

    text = (
        "🤖 GPT TRADER AI PRO STATUS\n\n"
        f"API՝ {api_status}\n"
        f"Market data՝ {data_status}\n"
        f"Auto mode՝ {'ON' if auto_mode else 'OFF'}\n"
        f"Price՝ {last_price if last_price else 'N/A'}\n"
        f"API interval՝ {API_INTERVAL} seconds\n"
        f"API pause remaining՝ {remaining} seconds\n"
        f"Symbol՝ {SYMBOL}"
    )

    bot.reply_to(message, text)


@bot.message_handler(commands=["auto"])
def auto_command(message):
    global auto_mode

    auto_mode = True

    bot.reply_to(
        message,
        "🟢 Ավտոմատ ազդանշանները միացված են։"
    )


@bot.message_handler(commands=["pause"])
def pause_command(message):
    global auto_mode

    auto_mode = False

    bot.reply_to(
        message,
        "⏸ Ավտոմատ ազդանշանները դադարեցված են։"
    )


@bot.message_handler(commands=["history"])
def history_command(message):

    conn = get_connection()

    rows = conn.execute("""
        SELECT id, direction, entry, result, created_at
        FROM signals
        ORDER BY id DESC
        LIMIT 10
    """).fetchall()

    conn.close()

    if not rows:

        bot.reply_to(
            message,
            "Պատմությունը դեռ դատարկ է։"
        )
        return

    lines = [
        "📚 Վերջին 10 ազդանշանները\n"
    ]

    for row in rows:

        lines.append(
            f"#{row['id']} | {row['direction']} | "
            f"{float(row['entry']):.5f} | {row['result']}"
        )

    bot.reply_to(
        message,
        "\n".join(lines)
    )


# ==========================================
# MARKET WORKER
# ==========================================

def market_worker():

    logger.info("Market worker started")

    while bot_running:

        try:

            fetch_candles()
            check_results()

            if auto_mode:

                signal = generate_signal()

                if signal:

                    text = format_signal(signal)

                    if CHAT_ID:

                        try:

                            bot.send_message(
                                CHAT_ID,
                                text
                            )

                        except Exception as exc:

                            logger.warning(
                                "Automatic message failed: %s",
                                type(exc).__name__
                            )

                    else:

                        logger.warning(
                            "TELEGRAM_CHAT_ID is not configured"
                        )

        except Exception:
            logger.exception("Market worker error")

        time.sleep(30)


# ==========================================
# TELEGRAM ERROR SANITIZER
# ==========================================

def safe_telegram_error(exc):

    error_text = str(exc)

    if TOKEN:
        error_text = error_text.replace(
            TOKEN,
            "[TOKEN REDACTED]"
        )

    error_text = re.sub(
        r"(https?://api\.telegram\.org/bot)[^/\s]+",
        r"\1[REDACTED]",
        error_text
    )

    return error_text[:500]


# ==========================================
# MAIN
# ==========================================

def main():

    global bot_running

    init_database()

    logger.info("GPT TRADER AI PRO V5.4 starting")
    logger.info("Symbol: %s", SYMBOL)
    logger.info("API interval: %s seconds", API_INTERVAL)

    fetch_candles(force=True)

    worker = threading.Thread(
        target=market_worker,
        daemon=True
    )

    worker.start()

    logger.info("Telegram polling started")

    while bot_running:

        try:

            # Use polling() so polling exceptions can be
            # caught and their safe details logged.
            bot.polling(
                non_stop=False,
                timeout=30,
                long_polling_timeout=25,
                skip_pending=True
            )

            if bot_running:
                logger.warning(
                    "Telegram polling stopped unexpectedly. "
                    "Restarting in 5 seconds."
                )
                time.sleep(5)

        except KeyboardInterrupt:

            logger.info("Shutdown requested")
            bot_running = False
            break

        except Exception as exc:

            error_text = safe_telegram_error(exc)
            error_lower = error_text.lower()

            logger.error(
                "Telegram polling exception: %s | Details: %s",
                type(exc).__name__,
                error_text
            )

            if (
                "409" in error_lower
                or "conflict" in error_lower
            ):

                logger.critical(
                    "TELEGRAM 409 CONFLICT DETECTED. "
                    "Polling stopped to prevent repeated conflicts."
                )

                bot_running = False
                break

            logger.warning(
                "Telegram polling retry in 10 seconds."
            )

            time.sleep(10)

    logger.info("GPT TRADER AI PRO stopped")


if __name__ == "__main__":
    main()
