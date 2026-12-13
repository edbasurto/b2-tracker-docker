"""Failover scenario tests (Docker required; Discord is faked, nothing connects to it).

Run from the repo root:
    docker compose build b2-tracker
    python3 tests/failover/run_tests.py

Failover scenario tests. Timings scaled x0.1 (renew 1.5s, TTL 9s, fence 6s, standby grace 3s,
discord grace 18s, reclaim stable 30s, backoff 30s, ping 6s). Discord is faked; nothing connects to it."""
import json, os, subprocess, sys, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
NET, IMG = "fo-net", "subway-tracker:latest"
P, S, DB, PING = "fo-primary", "fo-standby", "fo-mongo", "fo-ping"
COMMON = {
    "PYTHONPATH": "/app", "GUILD_ID": "1", "BOT_TOKEN": "fake-not-a-token", "MAP_NAME": "B2",
    "MONGO_URI": f"mongodb://{DB}:27017/?serverSelectionTimeoutMS=2000&connectTimeoutMS=2000",
    "FAILOVER_TIME_SCALE": "0.1",
}
T0 = time.time()
results, violations, timeline = [], [], []
latest = {}


def sh(*args, check=True):
    return subprocess.run(args, capture_output=True, text=True, check=check)


def log(msg):
    print(f"[{time.time() - T0:6.1f}s] {msg}", flush=True)


def node(name, role, node_name, extra=None):
    sh("docker", "rm", "-f", name, check=False)
    env = dict(COMMON, FAILOVER_ROLE=role, NODE_NAME=node_name, **(extra or {}))
    args = ["docker", "run", "-d", "--name", name, "--network", NET, "--restart", "unless-stopped",
            "-v", f"{HERE}:/t:ro", "--entrypoint", "python"]
    for k, v in env.items():
        args += ["-e", f"{k}={v}"]
    sh(*args, IMG, "/t/fakenode.py")


def state_of(name):
    code = ("import urllib.request,urllib.error,json\n"
            "try: b=urllib.request.urlopen('http://127.0.0.1:8080/health',timeout=2).read()\n"
            "except urllib.error.HTTPError as e: b=e.read()\n"
            "print(json.loads(b).get('failover',{}).get('state'))")
    r = sh("docker", "exec", name, "python", "-c", code, check=False)
    return r.stdout.strip() if r.returncode == 0 and r.stdout.strip() else "down"


def sampler(stop):
    prev = None
    while not stop.is_set():
        s = {P: state_of(P), S: state_of(S)}
        latest.update(s)
        if s[P] == "active" and s[S] == "active":
            violations.append((round(time.time() - T0, 1), dict(s)))
        if s != prev:
            timeline.append((round(time.time() - T0, 1), dict(s)))
            log(f"state primary={s[P]:<13} standby={s[S]}")
            prev = s
        time.sleep(0.3)


def wait_for(pred, timeout, what):
    start = time.time()
    while time.time() - start < timeout:
        if pred():
            return time.time() - start
        time.sleep(0.2)
    raise AssertionError(f"timeout after {timeout}s waiting for: {what} (latest={latest})")


def check(name, ok, detail=""):
    results.append((name, ok, detail))
    log(f"{'PASS' if ok else 'FAIL'}: {name} {detail}")


def stays(pred, seconds):
    end = time.time() + seconds
    while time.time() < end:
        if not pred():
            return False
        time.sleep(0.2)
    return True


def partition(name):
    sh("docker", "network", "disconnect", NET, name)
    log(f"--- partitioned {name} (like an ISP outage)")


def reconnect(name):
    sh("docker", "network", "connect", NET, name)
    log(f"--- reconnected {name}")


def logs(name):
    return sh("docker", "logs", name, check=False).stdout + sh("docker", "logs", name, check=False).stderr


def cleanup():
    for c in (P, S, DB, PING):
        sh("docker", "rm", "-f", c, check=False)
    sh("docker", "network", "rm", NET, check=False)


def main():
    cleanup()
    sh("docker", "network", "create", NET)
    sh("docker", "run", "-d", "--name", DB, "--network", NET, "mongo:7")
    sh("docker", "run", "-d", "--name", PING, "--network", NET, "-v", f"{HERE}:/t:ro",
       "--entrypoint", "python", IMG, "/t/pinglog.py")
    wait_for(lambda: sh("docker", "exec", DB, "mongosh", "--quiet", "--eval", "db.adminCommand('ping').ok",
                        check=False).stdout.strip() == "1", 60, "mongo up")

    # A. Both start at the same moment: primary wins, standby waits.
    log("=== A: simultaneous start")
    node(S, "standby", "droplet", {"HEALTHCHECK_PING_URL": f"http://{PING}:8000/b2"})
    node(P, "primary", "amaterasu")
    stop = threading.Event()
    threading.Thread(target=sampler, args=(stop,), daemon=True).start()
    wait_for(lambda: latest.get(P) == "active", 30, "primary active")
    check("A primary takes lease on simultaneous start", True)
    check("A standby stays waiting", stays(lambda: latest.get(S) == "waiting", 8))

    # B. Standby pings healthchecks while someone holds the lease.
    log("=== B: healthcheck pings from standby")
    wait_for(lambda: "B2 active on amaterasu" in logs(PING), 20, "ping received")
    check("B ping 'B2 active on amaterasu' received", True)

    # C. ISP outage at primary.
    log("=== C: primary loses network")
    t = time.time()
    partition(P)
    wait_for(lambda: latest.get(P) != "active", 20, "primary fences")
    fence = time.time() - t
    wait_for(lambda: latest.get(S) == "active", 40, "standby takes over")
    takeover = time.time() - t
    check("C primary fences itself", fence < 10, f"(after {fence:.1f}s; limit ~6-9s)")
    check("C standby takes over after lease + grace", 11 < takeover < 25, f"(after {takeover:.1f}s; expect ~12-16s)")
    wait_for(lambda: "Failover: **droplet** took over" in logs(S), 10, "failover message")
    check("C failover message posted to log channel", True)

    # D. Primary returns: waits 30s (scaled 5 min) of stability, then reclaims.
    log("=== D: primary network returns")
    t = time.time()
    reconnect(P)
    wait_for(lambda: latest.get(P) == "active", 90, "primary reclaims")
    back = time.time() - t
    check("D primary reclaims only after stability window", 28 < back < 60, f"(after {back:.1f}s; expect ~30-40s)")
    wait_for(lambda: latest.get(S) == "waiting", 20, "standby back to waiting after its restart")
    check("D standby stepped down to waiting", stays(lambda: latest.get(S) == "waiting", 3))
    wait_for(lambda: "is back" in logs(P), 15, "'is back' message")
    check("D 'is back' message posted", True)

    # E. Flapping connection doesn't cause repeated handovers.
    log("=== E: flapping primary connection")
    partition(P)
    wait_for(lambda: latest.get(S) == "active", 40, "standby takes over")
    for _ in range(3):
        reconnect(P); time.sleep(10)
        partition(P); time.sleep(4)
    t = time.time()
    check("E standby kept control through flapping", latest.get(S) == "active" and latest.get(P) != "active")
    reconnect(P)
    wait_for(lambda: latest.get(P) == "active", 90, "primary reclaims after flapping")
    check("E reclaim only after a full stable window", time.time() - t > 28, f"(after {time.time() - t:.1f}s)")

    # G. Database outage: nobody may stay active without a lease.
    log("=== G: database down")
    t = time.time()
    sh("docker", "stop", DB)
    wait_for(lambda: latest.get(P) != "active" and latest.get(S) != "active", 20, "no active node")
    check("G active node fences when DB is down", time.time() - t < 12, f"(after {time.time() - t:.1f}s)")
    check("G nobody becomes active without DB", stays(lambda: "active" not in (latest.get(P), latest.get(S)), 10))
    sh("docker", "start", DB)
    log("--- database back")
    wait_for(lambda: "active" in (latest.get(P), latest.get(S)), 60, "someone active after DB returns")
    wait_for(lambda: latest.get(P) == "active", 90, "primary ends up active")
    check("G service recovers and primary ends up active", True)

    # F. Primary reaches the DB but not Discord: it backs off and the standby takes over.
    log("=== F: primary can't reach Discord")
    t = time.time()
    node(P, "primary", "amaterasu", {"FAKE_DISCORD_DOWN": "1"})
    wait_for(lambda: latest.get(S) == "active", 60, "standby takes over from Discord-less primary")
    check("F standby takes over when primary can't reach Discord", True, f"(after {time.time() - t:.1f}s; expect ~20-25s)")
    check("F primary doesn't grab it back during backoff", stays(lambda: latest.get(S) == "active", 20))

    stop.set()
    time.sleep(0.5)
    check("NO OVERLAP: never two active nodes at once", not violations, str(violations[:3]))


try:
    main()
except AssertionError as e:
    check("scenario aborted", False, str(e))
finally:
    with open(os.path.join(HERE, "primary.log"), "w") as f: f.write(logs(P))
    with open(os.path.join(HERE, "standby.log"), "w") as f: f.write(logs(S))
    cleanup()
    print("\n==== SUMMARY ====")
    for name, ok, detail in results:
        print(f"{'PASS' if ok else 'FAIL'}  {name} {detail}")
    sys.exit(0 if results and all(ok for _, ok, _ in results) else 1)
