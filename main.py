     remember_chat(message)
    price = state.get("last_price")
    if price is None:
        bot.reply_to(message, "Գինը դեռ հասանելի չէ։ API կարգավիճակ՝ " + state["api_status"])
    else:
        bot.reply_to(message, f"💱 {SYMBOL}: {price:.5f}\nԹարմացում՝ {state['last_update']}")


@bot.message_handler(commands=["signal"])
def cmd_signal(message):
    remember_chat(message)
    raw = fetch_candles()
    signal = analyze_market(raw)
    if not signal:
        bot.reply_to(message, "Այս պահին ուժեղ ազդանշան չկա կամ տվյալները բավարար չեն։\nAPI՝ " + state["api_status"])
        return
    signal_id = create_signal(signal)
    bot.reply_to(message, format_signal(signal, signal_id))


@bot.message_handler(commands=["status"])
def cmd_status(message):
    remember_chat(message)
    auto = "ON 🟢" if state["auto_enabled"] else "OFF 🔴"
    price = f"{state['last_price']:.5f}" if state["last_price"] is not None else "Սպասում ենք"
    bot.reply_to(message,
        "🤖 GPT TRADER AI PRO V5.1\n"
        "Ռեժիմ՝ DEMO\n"
        f"Ավտոմատ՝ {auto}\nՇուկա՝ {SYMBOL}\nԳին՝ {price}\n"
        f"API՝ {state['api_status']}\nՎերջին թարմացում՝ {state['last_update'] or 'Չկա'}")


@bot.message_handler(commands=["stats"])
def cmd_stats(message):
    remember_chat(message)
    counts, wins, losses, decided, rate, done = get_stats()
    pending = counts.get("PENDING", 0)
    ties = counts.get("TIE", 0)
    expired = counts.get("EXPIRED", 0)
    bot.reply_to(message,
        "📈 GPT TRADER AI PRO — ՎԻՃԱԿԱԳՐՈՒԹՅՈՒՆ\n\n"
        f"WIN՝ {wins}\nLOSS՝ {losses}\nTIE՝ {ties}\nEXPIRED՝ {expired}\n"
        f"Ընդհանուր ավարտված՝ {done}\nՍպասվող՝ {pending}\n"
        f"WIN տոկոս՝ {rate:.1f}%\nՀաշվարկ՝ WIN / (WIN + LOSS)\n\n"
        "⚠️ DEMO արդյունքներ են։ TIE և EXPIRED դեպքերը win-rate-ում չեն հաշվվում։")


@bot.message_handler(commands=["history"])
def cmd_history(message):
    remember_chat(message)
    with db_connect() as conn:
        rows = conn.execute("SELECT * FROM signals ORDER BY id DESC LIMIT 10").fetchall()
    if not rows:
        bot.reply_to(message, "Դեռ ազդանշաններ չկան։")
        return
    lines = ["🗂 Վերջին 10 ազդանշանները"]
    for row in rows:
        lines.append(f"#{row['id']} {row['direction']} {row['entry']:.5f} — {row['status']}")
    bot.reply_to(message, "\n".join(lines))


@bot.message_handler(commands=["pause"])
def cmd_pause(message):
    remember_chat(message)
    state["auto_enabled"] = False
    bot.reply_to(message, "⏸ Ավտոմատ ազդանշաններն անջատված են։")


@bot.message_handler(commands=["resume"])
def cmd_resume(message):
    remember_chat(message)
    state["auto_enabled"] = True
    bot.reply_to(message, "▶️ Ավտոմատ DEMO ազդանշանները միացված են։")


def worker():
    while True:
        try:
            raw = fetch_candles()
            if raw is not None:
                check_results(raw)
                if state["auto_enabled"]:
                    now = time.time()
                    if now - state["last_signal_at"] >= SIGNAL_COOLDOWN:
                        signal = analyze_market(raw)
                        if signal:
                            signal_id = create_signal(signal)
                            state["last_signal_at"] = now
                            chat_id = state.get("chat_id")
                            if chat_id:
                                bot.send_message(chat_id, format_signal(signal, signal_id))
        except Exception:
            log.exception("Worker error")
        time.sleep(5)


def run_telegram_polling():
    # A 409 means another process is polling with the same bot token.
    # Stop this process instead of repeatedly fighting the other poller.
    while True:
        try:
            log.info("Starting Telegram polling (single-poller mode)")
            bot.polling(non_stop=False, timeout=25, long_polling_timeout=25, skip_pending=True)
        except ApiTelegramException as exc:
            if getattr(exc, "error_code", None) == 409 or "409" in str(exc):
                log.critical("Telegram 409 Conflict: another process is using this bot token. Stop duplicate Railway deployment/process.")
                raise SystemExit(1)
            log.exception("Telegram API error")
            time.sleep(15)
        except Exception:
            log.exception("Telegram polling error")
            time.sleep(15)


if __name__ == "__main__":
    init_db()
    threading.Thread(target=worker, daemon=True, name="market-worker").start()
    run_telegram_polling()
