import os
import telebot

TOKEN = os.getenv("BOT_TOKEN")

if not TOKEN:
    raise ValueError("BOT_TOKEN is missing")

bot = telebot.TeleBot(TOKEN)

@bot.message_handler(commands=["start"])
def start(message):
    bot.reply_to(
        message,
        "Բարի գալուստ GPT Trader AI! 🤖\n\n"
        "Ես քո Forex օգնականն եմ։\n"
        "Գրիր /help՝ հրամանները տեսնելու համար։"
    )

@bot.message_handler(commands=["help"])
def help_command(message):
    bot.reply_to(
        message,
        "Հասանելի հրամաններ՝\n"
        "/start - Սկսել\n"
        "/signal - Ստուգել ազդանշանի համակարգը\n"
    )

@bot.message_handler(commands=["signal"])
def signal(message):
    bot.reply_to(
        message,
        "📊 GPT Trader AI\n\n"
        "Շուկայական տվյալների միացումը դեռ կարգավորված չէ։\n"
        "Այս պահին BUY կամ SELL խորհուրդ չեմ տալիս։"
    )

@bot.message_handler(func=lambda message: True)
def reply(message):
    bot.reply_to(message, "Գրիր /help՝ հրամանները տեսնելու համար։")

print("GPT Trader AI started")

# Ստուգում ենք Telegram webhook-ը
try:
    info = bot.get_webhook_info()
    print("Webhook URL:", info.url or "Not configured")
except Exception as e:
    print("Webhook check error:", str(e))

# Սկսում ենք polling-ը
bot.infinity_polling(
    skip_pending=True,
    timeout=30,
    long_polling_timeout=25
)
