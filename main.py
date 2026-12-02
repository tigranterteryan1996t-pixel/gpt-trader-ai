 
import os
import sys
import time
import sqlite3
import logging
import threading
from datetime import datetime, timezone

import requests
import pandas as pd
import telebot
from telebot.apihelper import ApiTelegramException


# ============================================================
# GPT TRADER AI PRO V5.2.1 — DEMO ONLY
# ============================================================

TOKEN = os.getenv("BOT_TOKEN")
API_KEY = os.getenv("TWELVE_DATA_API_KEY")
SYMBOL = os.getenv("SYMBOL", "EUR/USD")
DB_PATH = os.getenv("DB_PATH", "trader.db")

API_URL = "https://api.twelvedata.com/time_series"
API_INTERVAL = 60
API_OUTPUTSIZE = 1000
API_TIMEOUT = 20

MIN_SCORE = 6
SIGNAL_COOLDOWN = 300
SIGNAL_EXPIRY_MINUTES = 15

ATR_SL_MULTIPLIER = 1.5
ATR_TP_MULTIPLIER = 2.0


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)

log = logging.getLogger("gpt-trader")

if not TOKEN:
    raise RuntimeError("BOT_TOKEN environment variable is missing")

if not API_KEY:
    raise RuntimeError("TWELVE_DATA_API_KEY environment variable is missing")

bot = telebot.TeleBot(TOKEN, threaded=True)

state_lock = threading.RLock()
api_lock = threading.Lock()
signal_lock = threading.Lock()

state = {
    "auto_enabled": False,
    "chat_id": None,
    "last_price": None,
    "last_update": None,
    "api_status": "Սպասում ենք տվյալներին",
    "last_signal_at": 0.0,
    "next_api_request": 0.0,
    "raw": None,
}


def utc_now():
    return datetime.now(timezone.utc)


# ============================================================
# DATABASE
# ============================================================

def db_connect():
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with db_connect() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS signals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at TEXT NOT NULL,
                candle_time TEXT,
                direction TEXT NOT NULL,
                entry REAL NOT NULL,
                sl REAL NOT NULL,
                tp REAL NOT NULL,
                score INTEGER DEFAULT 0,
                status TEXT DEFAULT 'PENDING',
                result_at TEXT
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT
            )
        """)

        existing = {
            r[1] for r in conn.execute(
                "PRAGMA table_info(signals)"
            )
        }

        migrations = {
            "created_at": "TEXT",
            "candle_time": "TEXT",
            "direction": "TEXT DEFAULT 'BUY'",
            "entry": "REAL DEFAULT 0",
            "sl": "REAL DEFAULT 0",
            "tp": "REAL DEFAULT 0",
            "score": "INTEGER DEFAULT 0",
            "status": "TEXT DEFAULT 'PENDING'",
            "result_at": "TEXT",
        }

        for name, definition in migrations.items():
            if name not in existing:
                conn.execute(
                    f"ALTER TABLE signals ADD COLUMN {name} {definition}"
                )

        row = conn.execute(
            "SELECT value FROM settings WHERE key='chat_id'"
        ).fetchone()

        if row:
            state["chat_id"] = int(row["value"])


def save_setting(key, value):
    with db_connect() as conn:
        conn.execute(
            """
            INSERT INTO settings(key,value)
            VALUES(?,?)
            ON CONFLICT(key)
            DO UPDATE SET value=excluded.value
            """,
            (key, str(value)),
        )


# ============================================================
# MARKET DATA
# ============================================================

def fetch_candles():
    now = time.time()

    with api_lock:
        if now < state["next_api_request"]:
            return state["raw"]

        state["next_api_request"] = now + API_INTERVAL

    params = {
        "symbol": SYMBOL,
        "interval": "1min",
        "outputsize": API_OUTPUTSIZE,
        "timezone": "UTC",
        "apikey": API_KEY,
    }

    try:
        response = requests.get(
            API_URL,
            params=params,
            timeout=API_TIMEOUT,
        )

        if response.status_code == 429:
            retry = response.headers.get("Retry-After", "120")

            wait = (
                max(120, int(retry))
                if str(retry).isdigit()
                else 120
            )

            state["next_api_request"] = time.time() + wait
            state["api_status"] = (
                f"🔴 429 — սպասում ենք {wait} վրկ."
            )

            log.warning(
                "Twelve Data rate limit; waiting %s seconds",
                wait,
            )

            return state["raw"]

        response.raise_for_status()
        payload = response.json()

        if "values" not in payload:
            message = payload.get(
                "message",
                payload.get("status", "Unknown API response"),
            )

            state["api_status"] = f"🔴 API: {message}"

            log.warning(
                "Twelve Data response: %s",
                message,
            )

            if "429" in str(message):
                state["next_api_request"] = time.time() + 120

            return state["raw"]

        df = pd.DataFrame(payload["values"])

        if df.empty:
            state["api_status"] = (
                "🔴 API-ից դատարկ տվյալներ են եկել"
            )
            return state["raw"]

        df["datetime"] = pd.to_datetime(
            df["datetime"],
            utc=True,
            errors="coerce",
        )

        for col in ("open", "high", "low", "close"):
            df[col] = pd.to_numeric(
                df[col],
                errors="coerce",
            )

        df = df.dropna(
            subset=[
                "datetime",
                "open",
                "high",
                "low",
                "close",
            ]
        )

        df = (
            df.sort_values("datetime")
            .drop_duplicates("datetime")
            .set_index("datetime")
        )

        # Միայն փակված 1 րոպեանոց մոմեր։
        current_minute = utc_now().replace(
            second=0,
            microsecond=0,
        )

        df = df[df.index < current_minute]

        if len(df) < 200:
            state["api_status"] = (
                f"🟡 Բավարար տվյալներ չկան՝ {len(df)} մոմ"
            )
            return state["raw"]

        with state_lock:
            state["raw"] = df
            state["last_price"] = float(
                df["close"].iloc[-1]
            )
            state["last_update"] = utc_now().strftime(
                "%Y-%m-%d %H:%M:%S UTC"
            )
            state["api_status"] = (
                f"🟢 Կապը նորմալ է ({len(df)} մոմ)"
            )

        log.info(
            "Market data updated: %s candles",
            len(df),
        )

        return df

    except requests.exceptions.Timeout:
        state["api_status"] = "🔴 API timeout"
        state["next_api_request"] = time.time() + 60
        log.exception("Twelve Data timeout")

    except requests.exceptions.RequestException as exc:
        state["api_status"] = (
            f"🔴 API կապի սխալ: {exc.__class__.__name__}"
        )
        state["next_api_request"] = time.time() + 60
        log.exception("Twelve Data request failed")

    except Exception:
        state["api_status"] = "🔴 Տվյալների մշակման սխալ"
        state["next_api_request"] = time.time() + 60
        log.exception("Unexpected market data error")

    return state["raw"]


# ============================================================
# INDICATORS
# ============================================================

def add_indicators(df):
    out = df.copy()
    close = out["close"]

    out["ema9"] = close.ewm(
        span=9,
        adjust=False,
    ).mean()

    out["ema21"] = close.ewm(
        span=21,
        adjust=False,
    ).mean()

    out["ema50"] = close.ewm(
        span=50,
        adjust=False,
    ).mean()

    delta = close.diff()

    gain = delta.clip(lower=0).ewm(
        alpha=1 / 14,
        adjust=False,
    ).mean()

    loss = (-delta.clip(upper=0)).ewm(
        alpha=1 / 14,
        adjust=False,
    ).mean()

    rs = gain / loss.replace(0, float("nan"))

    rsi = 100 - (100 / (1 + rs))

    rsi = rsi.mask(
        (loss == 0) & (gain > 0),
        100,
    )

    rsi = rsi.mask(
        (loss == 0) & (gain == 0),
        50,
    )

    out["rsi"] = rsi

    tr = pd.concat(
        [
            out["high"] - out["low"],
            (out["high"] - close.shift()).abs(),
            (out["low"] - close.shift()).abs(),
        ],
        axis=1,
    ).max(axis=1)

    out["atr"] = tr.ewm(
        alpha=1 / 14,
        adjust=False,
    ).mean()

    macd = (
        close.ewm(span=12, adjust=False).mean()
        - close.ewm(span=26, adjust=False).mean()
    )

    out["macd"] = macd

    out["macd_signal"] = macd.ewm(
        span=9,
        adjust=False,
    ).mean()

    out["macd_hist"] = (
        out["macd"] - out["macd_signal"]
    )

    return out.dropna()


def closed_resample(df, minutes):
    # Բաց 5 և 15 րոպեանոց մոմերը չենք օգտագործում։
    # pd.Timestamp-ի փոխարկումը ուղղում է datetime.floor() սխալը։
    current_bucket = pd.Timestamp(utc_now()).floor(
        f"{minutes}min"
    )

    out = df.resample(
        f"{minutes}min",
        label="left",
        closed="left",
    ).agg({
        "open": "first",
        "high": "max",
        "low": "min",
        "close": "last",
    }).dropna()

    return out[out.index < current_bucket]


# ============================================================
# ADVANCED MARKET ANALYSIS
# ============================================================

def analyze_market(raw):
    if raw is None or len(raw) < 750:
        return None

    one = add_indicators(raw)

    five = add_indicators(
        closed_resample(raw, 5)
    )

    fifteen = add_indicators(
        closed_resample(raw, 15)
    )

    if (
        len(one) < 60
        or len(five) < 30
        or len(fifteen) < 5
    ):
        log.info(
            "Insufficient closed candles: 1m=%s 5m=%s 15m=%s",
            len(one),
            len(five),
            len(fifteen),
        )
        return None

    a = one.iloc[-1]
    b = five.iloc[-1]
    c = fifteen.iloc[-1]

    # Բարձր ժամանակահատվածները պետք է համաձայն լինեն։
    buy_trend = (
        c.ema9 > c.ema21 > c.ema50
        and b.ema9 > b.ema21 > b.ema50
    )

    sell_trend = (
        c.ema9 < c.ema21 < c.ema50
        and b.ema9 < b.ema21 < b.ema50
    )

    if not (buy_trend or sell_trend):
        return None

    direction = "BUY" if buy_trend else "SELL"

    score = 4

    if direction == "BUY":
        if a.ema9 > a.ema21 and a.close > a.ema21:
            score += 1

        if 52 <= a.rsi <= 67:
            score += 1

        if a.macd_hist > 0:
            score += 1

        if a.close > a.open:
            score += 1

        distance = float(a.close - a.ema21)

    else:
        if a.ema9 < a.ema21 and a.close < a.ema21:
            score += 1

        if 33 <= a.rsi <= 48:
            score += 1

        if a.macd_hist < 0:
            score += 1

        if a.close < a.open:
            score += 1

        distance = float(a.ema21 - a.close)

    atr = float(a.atr)

    # Չմտնել չափազանց ուշացած կամ թույլ շարժման մեջ։
    if (
        atr <= 0
        or distance < 0
        or distance > 1.2 * atr
        or score < MIN_SCORE
    ):
        return None

    entry = float(a.close)

    sl_distance = ATR_SL_MULTIPLIER * atr
    tp_distance = ATR_TP_MULTIPLIER * atr

    if direction == "BUY":
        sl = entry - sl_distance
        tp = entry + tp_distance
    else:
        sl = entry + sl_distance
        tp = entry - tp_distance

    return {
        "direction": direction,
        "score": score,
        "entry": entry,
        "sl": sl,
        "tp": tp,
        "candle_time": a.name.isoformat(),
        "rsi": float(a.rsi),
        "atr": atr,
    }


# ============================================================
# SIGNAL MANAGEMENT
# ============================================================

def create_signal(signal):
    # Նույն մոմից երկրորդ ազդանշան չենք ստեղծում։
    with signal_lock, db_connect() as conn:

        duplicate = conn.execute(
            """
            SELECT id FROM signals
            WHERE candle_time=?
            LIMIT 1
            """,
            (signal["candle_time"],),
        ).fetchone()

        if duplicate:
            return None

        pending = conn.execute(
            """
            SELECT id FROM signals
            WHERE status='PENDING'
            LIMIT 1
            """
        ).fetchone()

        if pending:
            return None

        cur = conn.execute(
            """
            INSERT INTO signals(
                created_at,
                candle_time,
                direction,
                entry,
                sl,
                tp,
                score,
                status
            )
            VALUES(?,?,?,?,?,?,?,'PENDING')
            """,
            (
                utc_now().isoformat(),
                signal["candle_time"],
                signal["direction"],
                signal["entry"],
                signal["sl"],
                signal["tp"],
                signal["score"],
            ),
        )

        return cur.lastrowid


def format_signal(signal, signal_id):
    side = (
        "🟢 BUY"
        if signal["direction"] == "BUY"
        else "🔴 SELL"
    )

    return (
        "📊 GPT TRADER AI PRO V5.2.1 — DEMO\n\n"
        f"{side} | {SYMBOL}\n"
        f"Մուտք՝ {signal['entry']:.5f}\n"
        f"Stop Loss՝ {signal['sl']:.5f}\n"
        f"Take Profit՝ {signal['tp']:.5f}\n"
        f"Գնահատական՝ {signal['score']}/8\n"
        f"RSI՝ {signal['rsi']:.1f}\n"
        f"Ժամկետ՝ մինչև {SIGNAL_EXPIRY_MINUTES} րոպե\n"
        f"ID՝ #{signal_id}\n\n"
        "⚠️ DEMO վերլուծություն է, ոչ ֆինանսական երաշխիք։"
    )


# ============================================================
# RESULT CHECKING
# ============================================================

def check_results(raw):
    if raw is None or raw.empty:
        return

    with db_connect() as conn:
        pending = conn.execute(
            "SELECT * FROM signals WHERE status='PENDING'"
        ).fetchall()

        for sig in pending:
            created = pd.to_datetime(
                sig["created_at"],
                utc=True,
            )

            first_full_minute = (
                created.floor("min")
                + pd.Timedelta(minutes=1)
            )

            expiry = (
                created
                + pd.Timedelta(minutes=SIGNAL_EXPIRY_MINUTES)
            )

            candles = raw[
                (raw.index >= first_full_minute)
                & (raw.index <= expiry)
            ]

            result = None
            result_time = None

            for candle_time, candle in candles.iterrows():
                if sig["direction"] == "BUY":
                    hit_sl = (
                        float(candle.low) <= float(sig["sl"])
                    )
                    hit_tp = (
                        float(candle.high) >= float(sig["tp"])
                    )
                else:
                    hit_sl = (
                        float(candle.high) >= float(sig["sl"])
                    )
                    hit_tp = (
                        float(candle.low) <= float(sig["tp"])
                    )

                if hit_sl and hit_tp:
                    result = "TIE"
                    result_time = candle_time.isoformat()
                    break

                if hit_tp:
                    result = "WIN"
                    result_time = candle_time.isoformat()
                    break

                if hit_sl:
                    result = "LOSS"
                    result_time = candle_time.isoformat()
                    break

            if result is None and utc_now() >= expiry:
                result = "EXPIRED"
                result_time = utc_now().isoformat()

            if result:
                conn.execute(
                    """
                    UPDATE signals
                    SET status=?, result_at=?
                    WHERE id=?
                    """,
                    (
                        result,
                        result_time,
                        sig["id"],
                    ),
                )

                chat_id = state.get("chat_id")

                if chat_id:
                    try:
                        bot.send_message(
                            chat_id,
                            f"📌 DEMO ազդանշան #{sig['id']} ավարտվեց՝ {result}",
                        )
                    except Exception:
                        log.exception(
                            "Could not send signal result"
                        )


# ============================================================
# STATISTICS
# ============================================================

def get_stats():
    with db_connect() as conn:
        rows = conn.execute(
            """
            SELECT status, COUNT(*) AS n
            FROM signals
            GROUP BY status
            """
        ).fetchall()

    counts = {
        r["status"]: r["n"]
        for r in rows
    }

    wins = counts.get("WIN", 0)
    losses = counts.get("LOSS", 0)

    decided = wins + losses

    rate = (
        wins / decided * 100
        if decided
        else 0.0
    )

    finished = sum(
        counts.get(x, 0)
        for x in ("WIN", "LOSS", "TIE", "EXPIRED")
    )

    return counts, wins, losses, rate, finished


# ============================================================
# TELEGRAM COMMANDS
# ============================================================

def remember_chat(message):
    state["chat_id"] = message.chat.id
    save_setting("chat_id", message.chat.id)


@bot.message_handler(commands=["start", "help"])
def cmd_start(message):
    remember_chat(message)

    bot.reply_to(
        message,
        "Բարև։ GPT TRADER AI PRO V5.2.1 — միայն DEMO։\n\n"
        "/price — գին\n"
        "/signal — մեկ վերլուծություն\n"
        "/status — վիճակ\n"
        "/stats — վիճակագրություն\n"
        "/history — վերջին ազդանշաններ\n"
        "/resume — միացնել ավտոմատ DEMO ռեժիմը\n"
        "/pause — անջատել ավտոմատը",
    )


@bot.message_handler(commands=["price"])
def cmd_price(message):
    remember_chat(message)

    price = state["last_price"]

    if price is None:
        bot.reply_to(
            message,
            "Գինը դեռ հասանելի չէ։ API՝ "
            + state["api_status"],
        )
    else:
        bot.reply_to(
            message,
            f"💱 {SYMBOL}: {price:.5f}\n"
            f"Թարմացում՝ {state['last_update']}",
        )


@bot.message_handler(commands=["signal"])
def cmd_signal(message):
    remember_chat(message)

    raw = fetch_candles()
    signal = analyze_market(raw)

    if not signal:
        bot.reply_to(
            message,
            "Այս պահին բոլոր ֆիլտրերը չեն հաստատում ազդանշան։ "
            "Փորձիր ավելի ուշ։",
        )
        return

    signal_id = create_signal(signal)

    if signal_id is None:
        bot.reply_to(
            message,
            "Նույն մոմի համար ազդանշան արդեն կա կամ նախորդը "
            "դեռ սպասման մեջ է։ Սպասենք դրա ավարտին։",
        )
        return

    bot.reply_to(
        message,
        format_signal(signal, signal_id),
    )


@bot.message_handler(commands=["status"])
def cmd_status(message):
    remember_chat(message)

    auto = (
        "ON 🟢"
        if state["auto_enabled"]
        else "OFF 🔴"
    )

    price = (
        f"{state['last_price']:.5f}"
        if state["last_price"] is not None
        else "Սպասում ենք"
    )

    bot.reply_to(
        message,
        "🤖 GPT TRADER AI PRO V5.2.1\n"
        "Ռեժիմ՝ DEMO\n"
        f"Ավտոմատ՝ {auto}\n"
        f"Շուկա՝ {SYMBOL}\n"
        f"Գին՝ {price}\n"
        f"API՝ {state['api_status']}\n"
        f"Վերջին թարմացում՝ {state['last_update'] or 'Չկա'}",
    )


@bot.message_handler(commands=["stats"])
def cmd_stats(message):
    remember_chat(message)

    counts, wins, losses, rate, finished = get_stats()

    bot.reply_to(
        message,
        "📈 GPT TRADER AI PRO — ՎԻՃԱԿԱԳՐՈՒԹՅՈՒՆ\n\n"
        f"WIN՝ {wins}\n"
        f"LOSS՝ {losses}\n"
        f"TIE՝ {counts.get('TIE', 0)}\n"
        f"EXPIRED՝ {counts.get('EXPIRED', 0)}\n"
        f"Ընդհանուր ավարտված՝ {finished}\n"
        f"Սպասվող՝ {counts.get('PENDING', 0)}\n"
        f"WIN տոկոս՝ {rate:.1f}%\n"
        "Հաշվարկ՝ WIN / (WIN + LOSS)\n\n"
        "⚠️ DEMO արդյունքներ են։",
    )


@bot.message_handler(commands=["history"])
def cmd_history(message):
    remember_chat(message)

    with db_connect() as conn:
        rows = conn.execute(
            """
            SELECT * FROM signals
            ORDER BY id DESC
            LIMIT 10
            """
        ).fetchall()

    if not rows:
        bot.reply_to(
            message,
            "Դեռ ազդանշաններ չկան։",
        )
        return

    lines = ["🗂 Վերջին 10 ազդանշանները"]

    for r in rows:
        lines.append(
            f"#{r['id']} {r['direction']} "
            f"{float(r['entry']):.5f} — {r['status']}"
        )

    bot.reply_to(
        message,
        "\n".join(lines),
    )


@bot.message_handler(commands=["pause"])
def cmd_pause(message):
    remember_chat(message)

    state["auto_enabled"] = False

    bot.reply_to(
        message,
        "⏸ Ավտոմատ DEMO ազդանշաններն անջատված են։",
    )


@bot.message_handler(commands=["resume"])
def cmd_resume(message):
    remember_chat(message)

    state["auto_enabled"] = True

    bot.reply_to(
        message,
        "▶️ Ավտոմատ DEMO ազդանշանները միացված են։",
    )


# ============================================================
# BACKGROUND WORKER
# ============================================================

def worker():
    while True:
        try:
            raw = fetch_candles()

            if raw is not None:
                check_results(raw)

                if (
                    state["auto_enabled"]
                    and time.time() - state["last_signal_at"]
                    >= SIGNAL_COOLDOWN
                ):
                    signal = analyze_market(raw)

                    if signal:
                        signal_id = create_signal(signal)

                        if signal_id is not None:
                            state["last_signal_at"] = time.time()

                            chat_id = state.get("chat_id")

                            if chat_id:
                                bot.send_message(
                                    chat_id,
                                    format_signal(signal, signal_id),
                                )

        except Exception:
            log.exception("Worker error")

        time.sleep(5)


# ============================================================
# TELEGRAM POLLING
# ============================================================

def run_telegram_polling():
    while True:
        try:
            log.info(
                "Starting Telegram polling (single-poller mode)"
            )

            bot.polling(
                non_stop=False,
                timeout=25,
                long_polling_timeout=25,
                skip_pending=True,
            )

        except ApiTelegramException as exc:
            if (
                getattr(exc, "error_code", None) == 409
                or "409" in str(exc)
            ):
                log.critical(
                    "Telegram 409 Conflict: another process "
                    "is polling with this token. Stop duplicate "
                    "Railway service/process."
                )

                raise SystemExit(1)

            log.exception("Telegram API error")
            time.sleep(15)

        except Exception:
            log.exception("Telegram polling error")
            time.sleep(15)


# ============================================================
# START
# ============================================================

if __name__ == "__main__":
    init_db()

    threading.Thread(
        target=worker,
        daemon=True,
        name="market-worker",
    ).start()

    run_telegram_polling()
