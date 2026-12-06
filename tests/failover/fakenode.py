"""Runs the real failover code with Discord faked out. Never connects to Discord."""
import asyncio, os, sys
sys.path.insert(0, "/app")
import discord
import healthwrap
from healthwrap import tracker, failover

bot = tracker.bot
DISCORD_DOWN = os.environ.get("FAKE_DISCORD_DOWN") == "1"
connected = False

async def fake_start(token):
    global connected
    print(f"[fake] discord connect requested (discord_down={DISCORD_DOWN})", flush=True)
    connected = not DISCORD_DOWN
    await asyncio.Event().wait()

async def fake_close():
    global connected
    connected = False
    print("[fake] discord closed", flush=True)

async def fake_wait_until_ready():
    while not connected:
        await asyncio.sleep(0.1)

async def fake_audit(text):
    print(f"[audit] [{tracker.MAP_NAME}] {text}", flush=True)

bot.start, bot.close, bot.wait_until_ready = fake_start, fake_close, fake_wait_until_ready
bot.is_ready = lambda: connected
tracker.send_audit_log = fake_audit

discord.utils.setup_logging()
tracker.keep_alive()
try:
    asyncio.run(failover.run(tracker))
finally:
    os._exit(1)
