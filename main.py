         bot.reply_to(message, f"💱 {SYMBOL}\nԳին՝ {latest_price:.5f}")


@bot.message_handler(commands=["signal"])
def manual_signal(message):
    if latest_data is None:
        bot.reply_to(message, "Շուկայի տվյալները դեռ բեռնվում են։")
        return
    result = analyze_market(latest_data)
    if result:
        bot.reply_to(message,
            "📊 Վերլուծության արդյունք\n\n"
            f"Ուղղություն՝ {result['direction']}\nԳին՝ {result['entry']:.5f}\n"
            f"SL՝ {result['sl']:.5f}\nTP՝ {result['tp']:.5f}\n"
            f"Score՝ {result['score']}/5\n\n⚠️ DEMO վերլուծություն է։")
    else:
        bot.reply_to(message, "⏳ Հստակ ազդանշանի պայմանները դեռ չեն համընկել։")


@bot.message_handler(commands=["status"])
def status(message):
    if last_api_error:
        api_state = "🔴 " + last_api_error
    elif last_api_success:
        api_state = "🟢 Տվյալները թարմացվել են"
    else:
        api_state = "🟡 Սպասում ենք տվյալներին"
    price_text = f"{latest_price:.5f}" if latest_price is not None else "Սպասում ենք"
    bot.reply_to(message,
        "🤖 GPT TRADER AI PRO V5.1\n\nՌեժիմ՝ DEMO\n"
        f"Ավտոմատ՝ {'ON' if auto_enabled else 'OFF'}\nՇուկա՝ {SYMBOL}\n"
        f"Գին՝ {price_text}\nAPI՝ {api_state}\n"
        f"Վերջին թարմացում՝ {last_api_success or 'Չկա'}")


@bot.message_handler(commands=["resume"])
def resume(message):
    global auto_enabled
    save_chat(message.chat.id)
    auto_enabled = True
    save_setting("auto_enabled", "1")
    bot.reply_to(message, "▶️ Ավտոմատ DEMO ռեժիմը միացված է։")


@bot.message_handler(commands=["pause"])
def pause(message):
    global auto_enabled
    auto_enabled = False
    save_setting("auto_enabled", "0")
    bot.reply_to(message, "⏸ Ավտոմատ ռեժիմն անջատված է։")


@bot.message_handler(commands=["stats"])
def stats(message):
    with _db_lock:
        conn = db()
        rows = dict(conn.execute("SELECT status,COUNT(*) FROM signals GROUP BY status").fetchall())
        conn.close()
    wins = rows.get("WIN", 0)
    losses = rows.get("LOSS", 0)
    ties = rows.get("TIE", 0)
    expired = rows.get("EXPIRED", 0)
    pending = rows.get("PENDING", 0)
    total = wins + losses
    win_rate = wins / total * 100 if total else 0.0
    bot.reply_to(message,
        "📈 GPT TRADER AI PRO V5.1\nDEMO ՎԻՃԱԿԱԳՐՈՒԹՅՈՒՆ\n\n"
        f"WIN՝ {wins}\nLOSS՝ {losses}\nTIE՝ {ties}\nEXPIRED՝ {expired}\n"
        f"PENDING՝ {pending}\nԱվարտված (WIN+LOSS)՝ {total}\n"
        f"WIN տոկոս՝ {win_rate:.1f}%\n\n"
        "Հաշվարկ՝ WIN / (WIN + LOSS)\n"
        "TIE-ն չի մտնում տոկոսային հաշվարկի մեջ։\n"
        "⚠️ DEMO արդյունքները ապագա շահույթ չեն երաշխավորում։")


@bot.message_handler(commands=["history"])
def history(message):
    with _db_lock:
        conn = db()
        rows = conn.execute("SELECT id,direction,entry,status,score FROM signals ORDER BY id DESC LIMIT 10").fetchall()
        conn.close()
    if not rows:
        bot.reply_to(message, "Պատմությունը դեռ դատարկ է։")
        return
    lines = ["📜 Վերջին 10 ազդանշանները\n"]
    for signal_id, direction, entry, result, score in rows:
        entry_text = f"{entry:.5f}" if entry is not None else "N/A"
        lines.append(f"#{signal_id} {direction} | {entry_text} | {result} | {score}/5")
    bot.reply_to(message, "\n".join(lines))


# ==========================================
# STARTUP
# ==========================================
def main():
    global auto_enabled
    init_db()
    auto_enabled = False
    threading.Thread(target=worker, daemon=True, name="market-worker").start()
    logger.info("GPT TRADER AI PRO V5.1 started — DEMO only")
    bot.remove_webhook()
    bot.infinity_polling(skip_pending=True, timeout=30, long_polling_timeout=25)


if __name__ == "__main__":
    main()
