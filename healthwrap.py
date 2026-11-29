import asyncio
import math
import os
import time

from flask import jsonify

import bot as tracker  # /app/bot.py from the upstream repo

MAX_LATENCY_SECONDS = float(os.environ.get("HEALTH_MAX_LATENCY") or "10")
STARTED_AT = time.time()


async def _mongo_ping():
    return await tracker.mongo_client.admin.command("ping")


@tracker.app.route("/health")
def health():
    client = tracker.bot
    status = {"uptime_s": int(time.time() - STARTED_AT)}

    ready = client.is_ready() and not client.is_closed()
    status["discord_ready"] = ready

    lat = client.latency
    latency_ok = ready and math.isfinite(lat) and lat < MAX_LATENCY_SECONDS
    status["latency_ms"] = round(lat * 1000) if math.isfinite(lat) else None

    loop_ok = tracker.cleanup_expired.is_running()
    status["cleanup_loop_running"] = loop_ok

    mongo_ok = False
    if ready:
        try:
            fut = asyncio.run_coroutine_threadsafe(_mongo_ping(), client.loop)
            fut.result(timeout=3)
            mongo_ok = True
        except Exception as e:  # noqa: BLE001
            status["mongo_error"] = f"{type(e).__name__}: {e}"
    status["mongo_ok"] = mongo_ok

    healthy = ready and latency_ok and loop_ok and mongo_ok
    status["healthy"] = healthy
    return jsonify(status), (200 if healthy else 503)


if __name__ == "__main__":
    tracker.keep_alive()
    exit_code = 1
    try:
        tracker.bot.run(tracker.BOT_TOKEN)
        exit_code = 0
    finally:
        os._exit(exit_code)
