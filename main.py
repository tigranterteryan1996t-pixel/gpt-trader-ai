 
import os
import time
import sqlite3
import logging
import threading
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime

import requests
import pandas as pd
import telebot


# ============================================================
# GPT TRADER AI PRO V5.2.2 — DEMO
# ============================================================

TOKEN = os.getenv("BOT_TOKEN")
API_KEY = os.getenv("TWELVE_DATA_API_KEY")

SYMBOL = "EUR/USD"
DB_PATH = os.getenv("DB_PATH", "trader.db")

API_INTERVAL = 60
API_TIMEOUT = 20
API_OUTPUTSIZE = 1000
MAX_CANDLE_AGE_SECONDS = 180

SIGNAL_COOLDOWN = 300
SIGNAL_EXPIRY_MINUTES = 15
MIN_SCORE = 6

if not TOKEN:
    raise RuntimeError("BOT_TOKEN environment variable is missing")

if not API_KEY:
    raise RuntimeError("TWELVE_DATA_API_KEY environment variable is missing")


# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

log = logging.getLogger("GPT_TRADER")


# ============================================================
# TELEGRAM
# ============================================================

bot = telebot.TeleBot(TOKEN, threaded=True)


# ============================================================
# THREAD LOCKS
# ============================================================

api_lock = threading.Lock()
state_lock = threading.Lock()
signal_lock = threading.Lock()


# ============================================================
# GLOBAL STATE
# ============================================================

state = {
    "chat_id": None,
    "auto_enabled": False,

    "last_price": None,
    "last_update": None,
    "last_candle_time": None,

    "api_status": "Սպասում է տվյալների",
    "api_error": None,

    "last_request_epoch": 0,
    "next_api_request": 0,
    "api_failures": 0,

    "last_signal_at": 0,
    "raw": None
}


# ============================================================
# DATABASE
# ============================================================

def db_connect():
    conn = sqlite3.connect(
        DB_PATH,
        timeout=30,
        check_same_thread=False
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def init_db():
    conn = db_connect()

    conn.execute("""
        CREATE TABLE IF NOT EXISTS signals (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            symbol TEXT,
            direction TEXT,
            entry REAL,
            stop_loss REAL,
            take_profit REAL,
            score INTEGER,
            candle_time TEXT,
            created_at TEXT,
            expiry_at TEXT,
            status TEXT DEFAULT 'PENDING',
            result_price REAL
        )
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT
        )
    """)

    conn.commit()

    # Legacy database migration.
    existing = {
        row["name"]
        for row in conn.execute("PRAGMA table_info(signals)").fetchall()
    }

    migrations = {
        "symbol": "TEXT",
        "direction": "TEXT",
        "entry": "REAL",
        "stop_loss": "REAL",
        "take_profit": "REAL",
        "score": "INTEGER",
        "candle_time": "TEXT",
        "created_at": "TEXT",
        "expiry_at": "TEXT",
        "status": "TEXT DEFAULT 'PENDING'",
        "result_price": "REAL"
    }

    for column, definition in migrations.items():
        if column not in existing:
            conn.execute(
                f"ALTER TABLE signals ADD COLUMN {column} {definition}"
            )

    # Non-unique index: does not fail if old DB contains duplicates.
    conn.execute("""
        CREATE INDEX IF NOT EXISTS idx_signals_status
        ON signals(status)
    """)

    conn.execute("""
        CREATE INDEX IF NOT EXISTS idx_signals_candle
        ON signals(candle_time)
    """)

    conn.commit()

    # Restore saved settings.
    rows = conn.execute(
        "SELECT key, value FROM settings"
    ).fetchall()

    saved = {row["key"]: row["value"] for row in rows}

    with state_lock:
        if saved.get("chat_id"):
            try:
                state["chat_id"] = int(saved["chat_id"])
            except (ValueError, TypeError):
                pass

        state["auto_enabled"] = (
            saved.get("auto_enabled", "0") == "1"
        )

    # Restore last signal time for cooldown.
    last = conn.execute("""
        SELECT created_at
        FROM signals
        WHERE created_at IS NOT NULL
        ORDER BY id DESC
        LIMIT 1
    """).fetchone()

    if last and last["created_at"]:
        try:
            dt = datetime.fromisoformat(last["created_at"])
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)

            with state_lock:
                state["last_signal_at"] = dt.timestamp()
        except Exception:
            pass

    conn.close()
    log.info("Database initialized")


def save_setting(key, value):
    conn = db_connect()

    conn.execute("""
        INSERT INTO settings(key, value)
        VALUES(?, ?)
        ON CONFLICT(key) DO UPDATE SET value=excluded.value
    """, (key, str(value)))

    conn.commit()
    conn.close()


# ============================================================
# TIME HELPERS
# ============================================================

def utc_now():
    return datetime.now(timezone.utc)


def iso_now():
    return utc_now().isoformat()


def parse_datetime(value):
    dt = pd.to_datetime(value, utc=True, errors="coerce")
    if pd.isna(dt):
        return None
    return dt.to_pydatetime()


# ============================================================
# TELEGRAM HELPERS
# ============================================================

def send_message(chat_id, text):
    if not chat_id:
        return

    try:
        bot.send_message(
            chat_id,
            text,
            parse_mode="HTML"
        )
    except Exception:
        log.exception("Telegram send error")


def get_chat_id():
    with state_lock:
        return state["chat_id"]


# ============================================================
# TWELVE DATA API
# ============================================================

def api_backoff(retry_after=None):
    with state_lock:
        state["api_failures"] += 1
        failures = state["api_failures"]

    exponential = min(
        120 * (2 ** min(failures - 1, 3)),
        900
    )

    wait_seconds = exponential

    if retry_after is not None:
        wait_seconds = max(wait_seconds, retry_after)

    with state_lock:
        state["next_api_request"] = time.time() + wait_seconds
        state["api_status"] = (
            f"API սպասում՝ {int(wait_seconds)} վրկ."
        )

    log.warning("API backoff: %s seconds", wait_seconds)


def get_retry_after(response):
    value = response.headers.get("Retry-After")

    if not value:
        return None

    try:
        return max(0, int(value))
    except ValueError:
        try:
            dt = parsedate_to_datetime(value)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)

            return max(
                0,
                int((dt - utc_now()).total_seconds())
            )
        except Exception:
            return None


def fetch_candles(force=False):
    """
    One serialized API request at a time.
    Manual commands and background worker share this lock.
    """

    with api_lock:

        now = time.time()

        with state_lock:
            next_request = state["next_api_request"]
            last_request = state["last_request_epoch"]
            cached = state["raw"]

        if now < next_request:
            return cached

        if not force and now - last_request < API_INTERVAL:
            return cached

        with state_lock:
            state["last_request_epoch"] = now
            state["next_api_request"] = now + API_INTERVAL
            state["api_status"] = "Հարցում է API-ին..."
            state["api_error"] = None

        url = "https://api.twelvedata.com/time_series"

        params = {
            "symbol": SYMBOL,
            "interval": "1min",
            "outputsize": API_OUTPUTSIZE,
            "apikey": API_KEY,
            "format": "JSON",
            "timezone": "UTC"
        }

        try:
            response = requests.get(
                url,
                params=params,
                timeout=API_TIMEOUT
            )

            if response.status_code == 429:
                retry = get_retry_after(response)
                api_backoff(retry)
                return cached

            response.raise_for_status()
            payload = response.json()

            if payload.get("status") == "error":
                message = payload.get(
                    "message",
                    "Unknown API error"
                )

                lowered = message.lower()

                if (
                    "rate limit" in lowered
                    or "credits" in lowered
                    or "too many" in lowered
                ):
                    api_backoff()
                else:
                    with state_lock:
                        state["api_status"] = "API սխալ"
                        state["api_error"] = message
                        state["next_api_request"] = (
                            time.time() + API_INTERVAL
                        )

                log.error("Twelve Data error: %s", message)
                return cached

            values = payload.get("values")

            if not values:
                with state_lock:
                    state["api_status"] = "Տվյալներ չկան"
                    state["next_api_request"] = (
                        time.time() + API_INTERVAL
                    )
                return cached

            df = pd.DataFrame(values)

            required = ["datetime", "open", "high", "low", "close"]

            if not all(col in df.columns for col in required):
                raise ValueError("Invalid API response columns")

            df["datetime"] = pd.to_datetime(
                df["datetime"],
                utc=True,
                errors="coerce"
            )

            for col in ["open", "high", "low", "close"]:
                df[col] = pd.to_numeric(
                    df[col],
                    errors="coerce"
                )

            df = df.dropna(
                subset=["datetime", "open", "high", "low", "close"]
            )

            df = df.set_index("datetime")
            df = df.sort_index()
            df = df[~df.index.duplicated(keep="last")]

            if len(df) < 100:
                raise ValueError("Not enough candle data")

            latest_candle = df.index[-1]
            latest_price = float(df["close"].iloc[-1])

            with state_lock:
                state["raw"] = df
                state["last_price"] = latest_price
                state["last_update"] = utc_now()
                state["last_candle_time"] = latest_candle
                state["api_status"] = "Կապը նորմալ է"
                state["api_error"] = None
                state["api_failures"] = 0
                state["next_api_request"] = (
                    time.time() + API_INTERVAL
                )

            log.info(
                "Market data updated: %s candles, price=%s",
                len(df),
                latest_price
            )

            return df

        except requests.exceptions.Timeout:
            log.warning("Twelve Data timeout")
            api_backoff()
            return cached

        except requests.exceptions.RequestException as exc:
            log.exception("API request error")
            with state_lock:
                state["api_error"] = str(exc)
            api_backoff()
            return cached

        except Exception as exc:
            log.exception("API processing error")

            with state_lock:
                state["api_status"] = "Տվյալների սխալ"
                state["api_error"] = str(exc)
                state["next_api_request"] = (
                    time.time() + API_INTERVAL
                )

            return cached


# ============================================================
# DATA FRESHNESS
# ============================================================

def is_data_fresh(df):
    if df is None or len(df) == 0:
        return False

    latest = df.index[-1]

    if latest.tzinfo is None:
        latest = latest.tz_localize("UTC")

    age = (utc_now() - latest.to_pydatetime()).total_seconds()

    return 0 <= age <= MAX_CANDLE_AGE_SECONDS


# ============================================================
# INDICATORS
# ============================================================

def add_indicators(df):
    result = df.copy()

    result["ema9"] = result["close"].ewm(
        span=9,
        adjust=False
    ).mean()

    result["ema21"] = result["close"].ewm(
        span=21,
        adjust=False
    ).mean()

    result["ema50"] = result["close"].ewm(
        span=50,
        adjust=False
    ).mean()

    delta = result["close"].diff()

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

    result["rsi"] = 100 - (100 / (1 + rs))
    result["rsi"] = result["rsi"].fillna(50)

    result["tr"] = pd.concat(
        [
            result["high"] - result["low"],
            (result["high"] - result["close"].shift()).abs(),
            (result["low"] - result["close"].shift()).abs()
        ],
        axis=1
    ).max(axis=1)

    result["atr"] = result["tr"].rolling(14).mean()

    ema12 = result["close"].ewm(
        span=12,
        adjust=False
    ).mean()

    ema26 = result["close"].ewm(
        span=26,
        adjust=False
    ).mean()

    result["macd"] = ema12 - ema26
    result["macd_signal"] = result["macd"].ewm(
        span=9,
        adjust=False
    ).mean()

    return result


def resample_candles(df, rule):
    result = df.resample(
        rule,
        label="left",
        closed="left"
    ).agg({
        "open": "first",
        "high": "max",
        "low": "min",
        "close": "last"
    })

    result = result.dropna()
    return result


# ============================================================
# MARKET ANALYSIS
# ============================================================

def analyze_market(df):
    if df is None or len(df) < 100:
        return None

    if not is_data_fresh(df):
        return None

    data = add_indicators(df)

    # Last candle is excluded because it may still be forming.
    data = data.iloc[:-1]

    if len(data) < 60:
        return None

    last = data.iloc[-1]
    previous = data.iloc[-2]

    score_buy = 0
    score_sell = 0

    # EMA trend.
    if last["ema9"] > last["ema21"]:
        score_buy += 1
    elif last["ema9"] < last["ema21"]:
        score_sell += 1

    if last["ema21"] > last["ema50"]:
        score_buy += 1
    elif last["ema21"] < last["ema50"]:
        score_sell += 1

    # RSI.
    if 50 < last["rsi"] < 70:
        score_buy += 1
    elif 30 < last["rsi"] < 50:
        score_sell += 1

    # MACD.
    if last["macd"] > last["macd_signal"]:
        score_buy += 1
    elif last["macd"] < last["macd_signal"]:
        score_sell += 1

    # Price action.
    if last["close"] > previous["high"]:
        score_buy += 1
    elif last["close"] < previous["low"]:
        score_sell += 1

    # Candle direction.
    if last["close"] > last["open"]:
        score_buy += 1
    elif last["close"] < last["open"]:
        score_sell += 1

    # 5-minute trend.
    five = resample_candles(df, "5min")

    if len(five) >= 30:
        five_ema = five["close"].ewm(
            span=20,
            adjust=False
        ).mean()

        if five["close"].iloc[-2] > five_ema.iloc[-2]:
            score_buy += 1
        elif five["close"].iloc[-2] < five_ema.iloc[-2]:
            score_sell += 1

    # 15-minute trend.
    fifteen = resample_candles(df, "15min")

    if len(fifteen) >= 20:
        fifteen_ema = fifteen["close"].ewm(
            span=10,
            adjust=False
        ).mean()

        if fifteen["close"].iloc[-2] > fifteen_ema.iloc[-2]:
            score_buy += 1
        elif fifteen["close"].iloc[-2] < fifteen_ema.iloc[-2]:
            score_sell += 1

    atr = float(last["atr"])

    if pd.isna(atr) or atr <= 0:
        return None

    entry = float(last["close"])

    if score_buy >= MIN_SCORE and score_buy > score_sell:
        direction = "BUY"
        sl = entry - 1.5 * atr
        tp = entry + 2.0 * atr
        score = score_buy

    elif score_sell >= MIN_SCORE and score_sell > score_buy:
        direction = "SELL"
        sl = entry + 1.5 * atr
        tp = entry - 2.0 * atr
        score = score_sell

    else:
        return None

    return {
        "direction": direction,
        "entry": entry,
        "sl": sl,
        "tp": tp,
        "score": score,
        "candle_time": last.name.isoformat()
    }


# ============================================================
# SIGNAL DATABASE OPERATIONS
# ============================================================

def has_pending_signal(conn):
    row = conn.execute("""
        SELECT id
        FROM signals
        WHERE status='PENDING'
        LIMIT 1
    """).fetchone()

    return row is not None


def create_signal(analysis):
    with signal_lock:
        conn = db_connect()

        try:
            conn.execute("BEGIN IMMEDIATE")

            if has_pending_signal(conn):
                conn.rollback()
                return None, "Կա արդեն սպասվող ազդանշան"

            existing = conn.execute("""
                SELECT id
                FROM signals
                WHERE candle_time=?
                LIMIT 1
            """, (analysis["candle_time"],)).fetchone()

            if existing:
                conn.rollback()
                return None, "Այս մոմի համար ազդանշան արդեն ստեղծվել է"

            with state_lock:
                last_signal = state["last_signal_at"]

            if time.time() - last_signal < SIGNAL_COOLDOWN:
                conn.rollback()
                return None, "Ազդանշանների միջև սպասման ժամանակ կա"

            now = utc_now()
            expiry = now + timedelta(
                minutes=SIGNAL_EXPIRY_MINUTES
            )

            cursor = conn.execute("""
                INSERT INTO signals (
                    symbol,
                    direction,
                    entry,
                    stop_loss,
                    take_profit,
                    score,
                    candle_time,
                    created_at,
                    expiry_at,
                    status
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING')
            """, (
                SYMBOL,
                analysis["direction"],
                analysis["entry"],
                analysis["sl"],
                analysis["tp"],
                analysis["score"],
                analysis["candle_time"],
                now.isoformat(),
                expiry.isoformat()
            ))

            signal_id = cursor.lastrowid
            conn.commit()

            with state_lock:
                state["last_signal_at"] = now.timestamp()

            return signal_id, None

        except Exception:
            conn.rollback()
            log.exception("Signal creation error")
            return None, "Տվյալների բազայի սխալ"

        finally:
            conn.close()


# ============================================================
# SIGNAL MESSAGE
# ============================================================

def format_signal(analysis, signal_id):
    direction = analysis["direction"]

    if direction == "BUY":
        emoji = "🟢"
        side = "BUY"
    else:
        emoji = "🔴"
        side = "SELL"

    return (
        "📊 <b>GPT TRADER AI PRO V5.2.2 — DEMO</b>\n\n"
        f"{emoji} <b>{side} | {SYMBOL}</b>\n"
        f"Մուտք՝ <code>{analysis['entry']:.5f}</code>\n"
        f"Stop Loss՝ <code>{analysis['sl']:.5f}</code>\n"
        f"Take Profit՝ <code>{analysis['tp']:.5f}</code>\n"
        f"Գնահատական՝ <b>{analysis['score']}/8</b>\n"
        f"ID՝ <code>{signal_id}</code>\n"
        f"Ժամկետ՝ {SIGNAL_EXPIRY_MINUTES} րոպե\n\n"
        "⚠️ Demo արդյունքներ են։ Սա շահույթի երաշխիք չէ։"
    )


def generate_signal(chat_id):
    df = fetch_candles()

    if df is None:
        send_message(
            chat_id,
            "⚠️ Շուկայական տվյալները հասանելի չեն։"
        )
        return

    if not is_data_fresh(df):
        send_message(
            chat_id,
            "⚠️ Տվյալները հին են։ Սպասում ենք թարմացման։"
        )
        return

    analysis = analyze_market(df)

    if analysis is None:
        send_message(
            chat_id,
            "⏳ Հստակ ազդանշան չկա։ Սպասում ենք հաջորդ հնարավորությանը։"
        )
        return

    signal_id, error = create_signal(analysis)

    if error:
        send_message(chat_id, f"ℹ️ {error}")
        return

    send_message(
        chat_id,
        format_signal(analysis, signal_id)
    )


# ============================================================
# RESULT CHECKER
# ============================================================

def check_results(df):
    if df is None or len(df) == 0:
        return

    if not is_data_fresh(df):
        return

    conn = db_connect()

    notifications = []

    try:
        conn.execute("BEGIN IMMEDIATE")

        pending = conn.execute("""
            SELECT *
            FROM signals
            WHERE status='PENDING'
        """).fetchall()

        latest_candle = df.index[-1]

        if latest_candle.tzinfo is None:
            latest_candle = latest_candle.tz_localize("UTC")

        for signal in pending:
            direction = signal["direction"]

            sl = float(signal["stop_loss"])
            tp = float(signal["take_profit"])

            created = parse_datetime(signal["created_at"])
            expiry = parse_datetime(signal["expiry_at"])

            if created is None or expiry is None:
                continue

            start = pd.Timestamp(created)
            end = pd.Timestamp(expiry)

            if start.tzinfo is None:
                start = start.tz_localize("UTC")

            if end.tzinfo is None:
                end = end.tz_localize("UTC")

            candles = df[
                (df.index >= start.floor("min")) &
                (df.index <= end.floor("min"))
            ]

            result = None
            result_price = None

            for _, candle in candles.iterrows():
                high = float(candle["high"])
                low = float(candle["low"])

                if direction == "BUY":
                    hit_sl = low <= sl
                    hit_tp = high >= tp
                else:
                    hit_sl = high >= sl
                    hit_tp = low <= tp

                # OHLC data cannot reveal which level was hit first.
                if hit_sl and hit_tp:
                    result = "TIE"
                    result_price = float(candle["close"])
                    break

                if hit_tp:
                    result = "WIN"
                    result_price = tp
                    break

                if hit_sl:
                    result = "LOSS"
                    result_price = sl
                    break

            # Expire only after data covers the expiry minute.
            if (
                result is None
                and utc_now() >= expiry
                and latest_candle >= end.floor("min")
            ):
                result = "EXPIRED"
                result_price = float(df["close"].iloc[-1])

            if result:
                conn.execute("""
                    UPDATE signals
                    SET status=?, result_price=?
                    WHERE id=?
                """, (
                    result,
                    result_price,
                    signal["id"]
                ))

                notifications.append(
                    (signal["id"], result, result_price)
                )

        conn.commit()

    except Exception:
        conn.rollback()
        log.exception("Result checker error")

    finally:
        conn.close()

    chat_id = get_chat_id()

    for signal_id, result, price in notifications:
        emoji = {
            "WIN": "🟢",
            "LOSS": "🔴",
            "TIE": "🟡",
            "EXPIRED": "⚪"
        }.get(result, "ℹ️")

        send_message(
            chat_id,
            (
                f"{emoji} <b>ԱԶԴԱՆՇԱՆԻ ԱՐԴՅՈՒՆՔ</b>\n\n"
                f"ID՝ <code>{signal_id}</code>\n"
                f"Արդյունք՝ <b>{result}</b>\n"
                f"Գին՝ <code>{price:.5f}</code>"
            )
        )


# ============================================================
# STATISTICS
# ============================================================

def get_stats():
    conn = db_connect()

    rows = conn.execute("""
        SELECT status, COUNT(*) AS total
        FROM signals
        GROUP BY status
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
        if row["status"] in stats:
            stats[row["status"]] = row["total"]

    completed = (
        stats["WIN"] +
        stats["LOSS"] +
        stats["TIE"] +
        stats["EXPIRED"]
    )

    decisive = stats["WIN"] + stats["LOSS"]

    win_rate = (
        stats["WIN"] / decisive * 100
        if decisive > 0 else 0
    )

    return stats, completed, win_rate


# ============================================================
# TELEGRAM COMMANDS
# ============================================================

@bot.message_handler(commands=["start"])
def cmd_start(message):
    chat_id = message.chat.id

    with state_lock:
        state["chat_id"] = chat_id

    save_setting("chat_id", chat_id)

    send_message(
        chat_id,
        (
            "🚀 <b>GPT TRADER AI PRO V5.2.2</b>\n\n"
            "Բոտը միացված է։\n\n"
            "/signal — Ստանալ ազդանշան\n"
            "/price — Ընթացիկ գին\n"
            "/stats — Վիճակագրություն\n"
            "/status — Բոտի վիճակ\n"
            "/history — Վերջին ազդանշանները\n"
            "/auto — Միացնել ավտոմատ ռեժիմը\n"
            "/pause — Անջատել ավտոմատ ռեժիմը"
        )
    )


@bot.message_handler(commands=["signal"])
def cmd_signal(message):
    with state_lock:
        state["chat_id"] = message.chat.id

    save_setting("chat_id", message.chat.id)

    generate_signal(message.chat.id)


@bot.message_handler(commands=["price"])
def cmd_price(message):
    df = fetch_candles()

    with state_lock:
        price = state["last_price"]
        status = state["api_status"]

    if price is None:
        send_message(
            message.chat.id,
            f"⚠️ Գինը հասանելի չէ։ API՝ {status}"
        )
        return

    send_message(
        message.chat.id,
        (
            f"💱 <b>{SYMBOL}</b>\n"
            f"Գին՝ <code>{price:.5f}</code>\n"
            f"API՝ {status}"
        )
    )


@bot.message_handler(commands=["stats"])
def cmd_stats(message):
    stats, completed, win_rate = get_stats()

    send_message(
        message.chat.id,
        (
            "📈 <b>GPT TRADER AI PRO — ՎԻՃԱԿԱԳՐՈՒԹՅՈՒՆ</b>\n\n"
            f"WIN՝ {stats['WIN']}\n"
            f"LOSS՝ {stats['LOSS']}\n"
            f"TIE՝ {stats['TIE']}\n"
            f"EXPIRED՝ {stats['EXPIRED']}\n"
            f"Ընդհանուր ավարտված՝ {completed}\n"
            f"Սպասվող՝ {stats['PENDING']}\n"
            f"WIN տոկոս՝ {win_rate:.1f}%\n\n"
            "Հաշվարկ՝ WIN / (WIN + LOSS)\n"
            "⚠️ Demo արդյունքներ են։"
        )
    )


@bot.message_handler(commands=["status"])
def cmd_status(message):
    with state_lock:
        auto = state["auto_enabled"]
        price = state["last_price"]
        api_status = state["api_status"]
        api_error = state["api_error"]
        candle_time = state["last_candle_time"]
        next_request = state["next_api_request"]

    remaining = max(
        0,
        int(next_request - time.time())
    )

    auto_text = "Միացված 🟢" if auto else "Անջատված 🔴"

    price_text = (
        f"{price:.5f}" if price is not None else "Չկա"
    )

    error_text = (
        f"\nAPI սխալ՝ {api_error}"
        if api_error else ""
    )

    send_message(
        message.chat.id,
        (
            "⚙️ <b>ԲՈՏԻ ՎԻՃԱԿ</b>\n\n"
            f"Ավտոմատ ռեժիմ՝ {auto_text}\n"
            f"Զույգ՝ {SYMBOL}\n"
            f"Գին՝ <code>{price_text}</code>\n"
            f"API՝ {api_status}\n"
            f"Վերջին մոմ՝ {candle_time}\n"
            f"Հաջորդ API հարցում՝ մոտ {remaining} վրկ."
            f"{error_text}"
        )
    )


@bot.message_handler(commands=["auto"])
def cmd_auto(message):
    with state_lock:
        state["auto_enabled"] = True
        state["chat_id"] = message.chat.id

    save_setting("auto_enabled", 1)
    save_setting("chat_id", message.chat.id)

    send_message(
        message.chat.id,
        "🟢 Ավտոմատ ազդանշանների ռեժիմը միացված է։"
    )


@bot.message_handler(commands=["pause"])
def cmd_pause(message):
    with state_lock:
        state["auto_enabled"] = False

    save_setting("auto_enabled", 0)

    send_message(
        message.chat.id,
        "🔴 Ավտոմատ ազդանշանների ռեժիմն անջատված է։"
    )


@bot.message_handler(commands=["history"])
def cmd_history(message):
    conn = db_connect()

    rows = conn.execute("""
        SELECT id, direction, entry, status, created_at
        FROM signals
        ORDER BY id DESC
        LIMIT 10
    """).fetchall()

    conn.close()

    if not rows:
        send_message(
            message.chat.id,
            "Պատմությունը դեռ դատարկ է։"
        )
        return

    lines = ["📋 <b>ՎԵՐՋԻՆ 10 ԱԶԴԱՆՇԱՆ</b>\n"]

    for row in rows:
        lines.append(
            f"#{row['id']} | {row['direction']} | "
            f"{float(row['entry']):.5f} | {row['status']}"
        )

    send_message(
        message.chat.id,
        "\n".join(lines)
    )


# ============================================================
# BACKGROUND WORKER
# ============================================================

def market_worker():
    log.info("Market worker started")

    while True:
        try:
            df = fetch_candles()

            if df is not None and is_data_fresh(df):
                check_results(df)

                with state_lock:
                    auto = state["auto_enabled"]
                    chat_id = state["chat_id"]

                if auto and chat_id:
                    analysis = analyze_market(df)

                    if analysis:
                        signal_id, error = create_signal(analysis)

                        if signal_id:
                            send_message(
                                chat_id,
                                format_signal(
                                    analysis,
                                    signal_id
                                )
                            )

        except Exception:
            log.exception("Worker error")

        time.sleep(5)


# ============================================================
# STARTUP
# ============================================================

def main():
    init_db()

    log.info("GPT TRADER AI PRO V5.2.2 starting")
    log.info("Symbol: %s", SYMBOL)

    worker = threading.Thread(
        target=market_worker,
        daemon=True,
        name="market-worker"
    )

    worker.start()

    log.info("Telegram polling started")

    while True:
        try:
            bot.infinity_polling(
                timeout=20,
                long_polling_timeout=20,
                skip_pending=True
            )

        except Exception as exc:
            error_text = str(exc)

            if "409" in error_text or "Conflict" in error_text:
                log.critical(
                    "Telegram 409 Conflict: another process is polling. "
                    "Stop duplicate Railway replicas."
                )
                break

            log.exception("Telegram polling error")
            time.sleep(10)


if __name__ == "__main__":
    main()
