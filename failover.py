"""Lease-based active/standby failover.

One lease per bot (B2, B3) lives in MongoDB (tracker_failover.leases). Only the
lease holder connects to Discord. Expiry times use the database's clock ($$NOW),
so clock drift between machines doesn't matter.

FAILOVER_ROLE=off      behave exactly as before (no lease)
FAILOVER_ROLE=primary  takes a free lease immediately; reclaims it from a standby
                       after the database has been reachable for RECLAIM_STABLE
FAILOVER_ROLE=standby  takes the lease only after it has been expired for
                       STANDBY_GRACE, and steps down when the primary asks
"""
import asyncio
import datetime
import logging
import os
import socket
import time
import urllib.request

from pymongo import ReturnDocument
from pymongo.errors import ConnectionFailure, PyMongoError

log = logging.getLogger("failover")

ROLE = (os.environ.get("FAILOVER_ROLE") or "off").strip().lower()
if ROLE not in ("off", "primary", "standby"):
    raise SystemExit(f"FAILOVER_ROLE must be off, primary or standby (got {ROLE!r})")
NODE = (os.environ.get("NODE_NAME") or socket.gethostname()).replace(".", "_").replace("$", "_")
PING_URL = os.environ.get("HEALTHCHECK_PING_URL") or None

_SCALE = float(os.environ.get("FAILOVER_TIME_SCALE") or "1")  # tests only
RENEW_EVERY = 15 * _SCALE
LEASE_TTL = 90 * _SCALE
SELF_FENCE_AFTER = 60 * _SCALE
STANDBY_GRACE = 30 * _SCALE
DISCORD_DOWN_GRACE = 180 * _SCALE
RECLAIM_STABLE = 300 * _SCALE
RECLAIM_FRESH = 60 * _SCALE
BACKOFF = 300 * _SCALE
PING_EVERY = 60 * _SCALE

state = {
    "role": ROLE,
    "node": NODE,
    "state": "off" if ROLE == "off" else "waiting",
    "lease_holder": None,
    "lease_expires_in": None,
    "last_db_ok": None,
    "last_renew_ok": None,
    "active_since": None,
}


def _ms(seconds):
    return int(seconds * 1000)


def _ago(seconds):
    return {"$subtract": ["$$NOW", _ms(seconds)]}


def _err(e):
    """Short description; connection problems vs. query errors (which are bugs, so show the message)."""
    if isinstance(e, (ConnectionFailure, asyncio.TimeoutError)):
        return f"{type(e).__name__} (unreachable)"
    return f"{type(e).__name__}: {str(e)[:200]}"


def _exit(code, reason):
    log.warning("exiting (%s): %s", code, reason)
    logging.shutdown()
    os._exit(code)


class Lease:
    def __init__(self, collection, name):
        self.coll = collection
        self.name = name

    async def read(self):
        docs = await self.coll.aggregate(
            [{"$match": {"_id": self.name}}, {"$addFields": {"_now": "$$NOW"}}]
        ).to_list(1)
        return docs[0] if docs else None

    async def try_acquire(self):
        """Returns (acquired, previous_doc)."""
        grace = 0 if ROLE == "primary" else STANDBY_GRACE
        cond = [
            {"$not": [{"$gt": [f"$backoff.{NODE}", _ago(BACKOFF)]}]},
            {"$or": [{"$eq": ["$holder", NODE]}, {"$lt": ["$expires_at", _ago(grace)]}]},
        ]
        if ROLE == "standby":
            cond.append({"$not": [{"$gt": ["$reclaim_requested_at", _ago(RECLAIM_FRESH)]}]})
        # $expr can't be used in an upsert, so make sure the lease exists first. A new lease counts as
        # "expired just now", so a standby still waits STANDBY_GRACE and the primary gets first pick.
        await self.coll.update_one(
            {"_id": self.name},
            {"$setOnInsert": {"holder": None,
                              "expires_at": datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)}},
            upsert=True,
        )
        before = await self.coll.find_one_and_update(
            {"_id": self.name, "$expr": {"$and": cond}},
            [{"$set": {
                "holder": NODE,
                "expires_at": {"$add": ["$$NOW", _ms(LEASE_TTL)]},
                "acquired_at": "$$NOW",
            }}],
            return_document=ReturnDocument.BEFORE,
        )
        return before is not None, before

    async def renew(self):
        """Returns the lease after renewing, or None if we no longer hold it."""
        return await self.coll.find_one_and_update(
            {"_id": self.name, "holder": NODE},
            [{"$set": {"expires_at": {"$add": ["$$NOW", _ms(LEASE_TTL)]}, "renewed_at": "$$NOW"}}],
            return_document=ReturnDocument.AFTER,
        )

    async def release(self):
        await self.coll.update_one(
            {"_id": self.name, "holder": NODE},
            {"$set": {"expires_at": datetime.datetime(1970, 1, 1)}},
        )

    async def back_off(self):
        """Give up the lease and don't take it again for BACKOFF (e.g. Discord unreachable from here)."""
        await self.coll.update_one(
            {"_id": self.name, "holder": NODE},
            [{"$set": {"expires_at": "$$NOW", f"backoff.{NODE}": "$$NOW"}}],
        )

    async def request_reclaim(self):
        await self.coll.update_one(
            {"_id": self.name, "holder": {"$ne": NODE}},
            [{"$set": {"reclaim_requested_at": "$$NOW", "reclaim_requested_by": NODE}}],
        )


def _record(doc):
    if not doc:
        state.update(lease_holder=None, lease_expires_in=None)
        return
    exp, now = doc.get("expires_at"), doc.get("_now") or doc.get("renewed_at")
    state["lease_holder"] = doc.get("holder")
    state["lease_expires_in"] = round((exp - now).total_seconds()) if exp and now else None


def _backed_off(doc):
    when = (doc or {}).get("backoff", {}).get(NODE)
    return bool(when and doc.get("_now") and (doc["_now"] - when).total_seconds() < BACKOFF)


def _reclaim_requested(doc):
    when, now = doc.get("reclaim_requested_at"), doc.get("renewed_at")
    return bool(when and now and (now - when).total_seconds() < RECLAIM_FRESH)


async def _wait_for_lease(lease):
    reachable_since = None
    while True:
        try:
            doc = await asyncio.wait_for(lease.read(), timeout=RENEW_EVERY)
            now = time.monotonic()
            reachable_since = reachable_since or now
            state["last_db_ok"] = now
            _record(doc)

            acquired, before = await asyncio.wait_for(lease.try_acquire(), timeout=RENEW_EVERY)
            if acquired:
                return before

            held_by_other = doc and doc.get("holder") not in (None, NODE)
            if (ROLE == "primary" and held_by_other and not _backed_off(doc)
                    and now - reachable_since >= RECLAIM_STABLE):
                await asyncio.wait_for(lease.request_reclaim(), timeout=RENEW_EVERY)
                log.info("requested %s lease back from %s", lease.name, doc.get("holder"))
        except (PyMongoError, asyncio.TimeoutError) as e:
            if reachable_since or not isinstance(e, (ConnectionFailure, asyncio.TimeoutError)):
                log.warning("database error while waiting: %s", _err(e))
            reachable_since = None
        await asyncio.sleep(RENEW_EVERY)


async def _announce(tracker, previous_holder):
    if not previous_holder or previous_holder == NODE:
        return
    # wait_until_ready() raises if called before bot.start() has logged in, so poll instead.
    while not tracker.bot.is_ready():
        await asyncio.sleep(1)
    if ROLE == "standby":
        text = f"🔁 Failover: **{NODE}** took over (**{previous_holder}**'s lease expired)."
    else:
        text = f"🔁 **{NODE}** is back — control returned from **{previous_holder}**."
    await tracker.send_audit_log(text)


async def _run_active(tracker, lease, before):
    bot = tracker.bot
    previous = (before or {}).get("holder")
    log.info("acquired %s lease as %s (%s); previous holder: %s", lease.name, NODE, ROLE, previous)

    now = time.monotonic()
    state.update(state="active", active_since=time.time(), last_renew_ok=now, last_db_ok=now,
                 lease_holder=NODE)
    last_renew_ok = last_discord_ok = now

    asyncio.create_task(_announce(tracker, previous))
    bot_task = asyncio.create_task(bot.start(tracker.BOT_TOKEN))

    while True:
        await asyncio.sleep(RENEW_EVERY)
        if bot_task.done():
            exc = bot_task.exception() if not bot_task.cancelled() else None
            _exit(1, f"Discord client stopped: {type(exc).__name__ if exc else 'closed'}: {exc}")

        now = time.monotonic()
        if bot.is_ready():
            last_discord_ok = now
        elif now - last_discord_ok > DISCORD_DOWN_GRACE:
            try:
                await asyncio.wait_for(lease.back_off(), timeout=5)
            except Exception:  # noqa: BLE001
                pass
            _exit(1, f"Discord unreachable for {DISCORD_DOWN_GRACE:.0f}s; handing over")

        try:
            doc = await asyncio.wait_for(lease.renew(), timeout=RENEW_EVERY)
        except (PyMongoError, asyncio.TimeoutError) as e:
            if now - last_renew_ok > SELF_FENCE_AFTER:
                _exit(1, f"could not renew lease for {now - last_renew_ok:.0f}s ({_err(e)}); fencing")
            log.warning("lease renew failed (%s); %.0fs since last renew", _err(e), now - last_renew_ok)
            continue
        if doc is None:
            _exit(1, "lease is held by another node")

        last_renew_ok = now
        state.update(last_renew_ok=now, last_db_ok=now)
        _record(doc)

        if ROLE == "standby" and _reclaim_requested(doc):
            state["state"] = "stepping_down"
            log.info("primary %s asked for the lease back; stepping down", doc.get("reclaim_requested_by"))
            try:
                await asyncio.wait_for(bot.close(), timeout=10)
            except Exception:  # noqa: BLE001
                pass
            try:
                await asyncio.wait_for(lease.release(), timeout=5)
            except Exception:  # noqa: BLE001
                pass
            _exit(0, "stepped down for primary")


async def _ping_loop(lease, map_name):
    def post(body):
        req = urllib.request.Request(PING_URL, data=body.encode(), method="POST")
        urllib.request.urlopen(req, timeout=10).close()

    while True:
        try:
            doc = await asyncio.wait_for(lease.read(), timeout=RENEW_EVERY)
            if doc and doc.get("expires_at") and doc["expires_at"] > doc["_now"]:
                await asyncio.to_thread(post, f"{map_name} active on {doc.get('holder')}")
        except Exception as e:  # noqa: BLE001
            log.warning("healthcheck ping skipped: %s: %s", type(e).__name__, e)
        await asyncio.sleep(PING_EVERY)


async def run(tracker):
    lease = Lease(tracker.mongo_client["tracker_failover"]["leases"], tracker.MAP_NAME)
    log.info("failover %s on node %s for %s (scale %s)", ROLE, NODE, tracker.MAP_NAME, _SCALE)
    if PING_URL:
        asyncio.create_task(_ping_loop(lease, tracker.MAP_NAME))
    before = await _wait_for_lease(lease)
    await _run_active(tracker, lease, before)
