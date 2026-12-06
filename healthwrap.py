import asyncio
import collections
import logging
import math
import os
import resource
import socket
import threading
import time

import discord
from flask import jsonify

# Blank MONGO_URI in the env file means the bundled mongo container
os.environ["MONGO_URI"] = os.environ.get("MONGO_URI") or "mongodb://mongo:27017"

import bot as tracker  # /app/bot.py from the upstream repo
import failover

MAX_LATENCY_SECONDS = float(os.environ.get("HEALTH_MAX_LATENCY") or "10")
STATUS_COMMAND = (os.environ.get("STATUS_COMMAND") or "-status").lower()
INTERACTION_ERROR_THRESHOLD = int(os.environ.get("INTERACTION_ERROR_THRESHOLD") or "3")
INTERACTION_ERROR_WINDOW = 600
STARTED_AT = time.time()


class InteractionErrorTracker(logging.Handler):
    """Counts failed button/modal/slash-command handlers (e.g. Discord 503s, expired interactions)."""

    def __init__(self):
        super().__init__(level=logging.ERROR)
        self._events = collections.deque()
        self._lock = threading.Lock()

    def emit(self, record):
        exc = record.exc_info[1] if record.exc_info else None
        reason = f"{type(exc).__name__}: {exc}" if exc else record.getMessage()
        with self._lock:
            self._events.append((time.time(), reason[:200]))

    def recent(self):
        cutoff = time.time() - INTERACTION_ERROR_WINDOW
        with self._lock:
            while self._events and self._events[0][0] < cutoff:
                self._events.popleft()
            last = self._events[-1][1] if self._events else None
            return len(self._events), last


interaction_errors = InteractionErrorTracker()
for _name in ("discord.ui.view", "discord.ui.modal", "discord.app_commands.tree"):
    logging.getLogger(_name).addHandler(interaction_errors)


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
    err_count, last_err = interaction_errors.recent()
    interactions_ok = err_count < INTERACTION_ERROR_THRESHOLD

    status = {
        "uptime_s": int(time.time() - STARTED_AT),
        "discord_ready": ready,
        "latency_ms": round(lat * 1000) if math.isfinite(lat) else None,
        "cleanup_loop_running": loop_ok,
        "mongo_ok": mongo_ok,
        "interaction_errors_10m": err_count,
    }
    if mongo_error:
        status["mongo_error"] = mongo_error
    if last_err:
        status["last_interaction_error"] = last_err
    status["healthy"] = ready and latency_ok and loop_ok and mongo_ok and interactions_ok

    if failover.ROLE != "off":
        fo = failover.state
        mono = time.monotonic()
        info = {k: fo[k] for k in ("role", "node", "state", "lease_holder", "lease_expires_in")}
        status["failover"] = info
        if fo["state"] != "active":
            # Waiting (or stepping down) is normal for a standby: healthy while the database is reachable.
            info["db_reachable"] = fo["last_db_ok"] is not None and mono - fo["last_db_ok"] < 3 * failover.RENEW_EVERY
            status["healthy"] = info["db_reachable"]
        else:
            info["lease_ok"] = fo["last_renew_ok"] is not None and mono - fo["last_renew_ok"] < 2 * failover.RENEW_EVERY + 5
            status["healthy"] = status["healthy"] and info["lease_ok"]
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
    errs = s["interaction_errors_10m"]
    errs_mark = "✅" if errs == 0 else ("⚠️" if errs < INTERACTION_ERROR_THRESHOLD else "❌")
    embed.add_field(name="Failed clicks (10m)", value=f"{errs_mark} {errs}", inline=True)
    if s.get("last_interaction_error"):
        embed.add_field(name="Last click error", value=f"`{s['last_interaction_error']}`", inline=False)
    if mongo_error:
        embed.add_field(name="MongoDB error", value=f"`{mongo_error[:1000]}`", inline=False)
    if failover.ROLE != "off":
        fo = failover.state
        since = _fmt_uptime(int(time.time() - fo["active_since"])) if fo["active_since"] else "n/a"
        embed.add_field(name="Node", value=f"{fo['node']} ({fo['role']}) · active {since}", inline=False)
    embed.set_footer(text=f"Container {socket.gethostname()}")

    await message.reply(embed=embed, mention_author=False)


tracker.bot.add_listener(on_status_message, "on_message")


if __name__ == "__main__":
    tracker.keep_alive()
    exit_code = 1
    try:
        if failover.ROLE == "off":
            tracker.bot.run(tracker.BOT_TOKEN)
        else:
            discord.utils.setup_logging()
            asyncio.run(failover.run(tracker))
        exit_code = 0
    finally:
        os._exit(exit_code)
