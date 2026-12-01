import asyncio
import math
import os
import resource
import socket
import time

import discord
from flask import jsonify

# Blank MONGO_URI in the env file means the bundled mongo container
os.environ["MONGO_URI"] = os.environ.get("MONGO_URI") or "mongodb://mongo:27017"

import bot as tracker  # /app/bot.py from the upstream repo

MAX_LATENCY_SECONDS = float(os.environ.get("HEALTH_MAX_LATENCY") or "10")
STATUS_COMMAND = (os.environ.get("STATUS_COMMAND") or "-status").lower()
STARTED_AT = time.time()


async def check_mongo():
    try:
        await asyncio.wait_for(tracker.mongo_client.admin.command("ping"), timeout=3)
        return True, None
    except Exception as e:  # noqa: BLE001
        return False, f"{type(e).__name__}: {e}"


def collect_status(mongo_ok, mongo_error=None):
    client = tracker.bot
    ready = client.is_ready() and not client.is_closed()
    lat = client.latency
    latency_ok = ready and math.isfinite(lat) and lat < MAX_LATENCY_SECONDS
    loop_ok = tracker.cleanup_expired.is_running()

    status = {
        "uptime_s": int(time.time() - STARTED_AT),
        "discord_ready": ready,
        "latency_ms": round(lat * 1000) if math.isfinite(lat) else None,
        "cleanup_loop_running": loop_ok,
        "mongo_ok": mongo_ok,
    }
    if mongo_error:
        status["mongo_error"] = mongo_error
    status["healthy"] = ready and latency_ok and loop_ok and mongo_ok
    return status


@tracker.app.route("/health")
def health():
    client = tracker.bot
    mongo_ok, mongo_error = False, None
    if client.is_ready():
        try:
            fut = asyncio.run_coroutine_threadsafe(check_mongo(), client.loop)
            mongo_ok, mongo_error = fut.result(timeout=5)
        except Exception as e:  # noqa: BLE001
            mongo_error = f"{type(e).__name__}: {e}"
    status = collect_status(mongo_ok, mongo_error)
    return jsonify(status), (200 if status["healthy"] else 503)


def _fmt_uptime(seconds):
    d, rem = divmod(seconds, 86400)
    h, rem = divmod(rem, 3600)
    m, s = divmod(rem, 60)
    parts = [f"{d}d"] * bool(d) + [f"{h}h"] * bool(h) + [f"{m}m"] * bool(m)
    return " ".join(parts) or f"{s}s"


def _mark(ok):
    return "✅" if ok else "❌"


async def on_status_message(message: discord.Message):
    if message.author.bot or not message.guild:
        return
    if message.content.strip().lower() != STATUS_COMMAND:
        return
    if not tracker.is_helper(message.author):
        return

    mongo_ok, mongo_error = await check_mongo()
    s = collect_status(mongo_ok, mongo_error)

    now = int(time.time())
    active = sum(1 for info in tracker.channel_data.values() if info.get("end_time", 0) > now)
    peak_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024  # KB on Linux

    embed = discord.Embed(
        title=f"{_mark(s['healthy'])} {tracker.MAP_NAME} Tracker — {'Healthy' if s['healthy'] else 'Unhealthy'}",
        color=discord.Color.green() if s["healthy"] else discord.Color.red(),
    )
    latency = f"{s['latency_ms']} ms" if s["latency_ms"] is not None else "n/a"
    embed.add_field(name="Discord", value=f"{_mark(s['discord_ready'])} {latency}", inline=True)
    embed.add_field(name="MongoDB", value=f"{_mark(s['mongo_ok'])} {'OK' if s['mongo_ok'] else 'Unreachable'}", inline=True)
    embed.add_field(name="Timer loop", value=f"{_mark(s['cleanup_loop_running'])} {'Running' if s['cleanup_loop_running'] else 'Stopped'}", inline=True)
    embed.add_field(name="Uptime", value=_fmt_uptime(s["uptime_s"]), inline=True)
    embed.add_field(name="Active channels", value=f"{active} / {tracker.TOTAL_CHANNELS}", inline=True)
    embed.add_field(name="Peak memory", value=f"{peak_mb:.0f} MB", inline=True)
    if mongo_error:
        embed.add_field(name="MongoDB error", value=f"`{mongo_error[:1000]}`", inline=False)
    embed.set_footer(text=f"Container {socket.gethostname()}")

    await message.reply(embed=embed, mention_author=False)


tracker.bot.add_listener(on_status_message, "on_message")


if __name__ == "__main__":
    tracker.keep_alive()
    exit_code = 1
    try:
        tracker.bot.run(tracker.BOT_TOKEN)
        exit_code = 0
    finally:
        os._exit(exit_code)
