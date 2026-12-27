"""Same demand for both demo applications, at the same moments, whatever happens to them (an open loop: a slow or failed
answer never holds back the next request). Also the demo's scraper: every pod's own counter goes to the metrics store.

First it writes DAYS days of generated history with the same demand function (label pod="history"), because a new cluster
has no past and a seasonal forecast needs yesterday. Then it sends real requests and records what the client saw:
demo_client_{sent,ok,slow,failed}_total by application. "slow" is an answer that took longer than SLOW_SECONDS; a
timeout, a refused connection and a 5xx are "failed".
"""
import asyncio
import os
import socket
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import demand

VM = os.environ.get("VM", "http://vm.monitoring.svc:8428")
APPS = os.environ.get("APPS", "web-forecast,web-reactive").split(",")
HOSTS = os.environ.get("HOSTS", "{app}.demo.svc:8000")
PODS = os.environ.get("PODS", "{app}-pods.demo.svc")
PHASE = int(os.environ["PHASE"])                   # the second within the period at which a wave starts
DAYS = int(os.environ.get("DAYS", "9"))             # one to look back on, a week that judges, and the day so far
SLOW_SECONDS, TIMEOUT_SECONDS = 0.5, 5.0
STEP = 5                                           # seconds between two samples of a counter, generated or read
count = {a: dict(sent=0, ok=0, slow=0, failed=0) for a in APPS}


def store(lines):
    req = urllib.request.Request(VM + "/api/v1/import/prometheus", data=("\n".join(lines) + "\n").encode(), method="POST")
    with urllib.request.urlopen(req, timeout=60) as r:
        r.read()


def wait_for_store(seconds=180):
    """The metrics store starts at the same time as this program."""
    deadline = time.monotonic() + seconds
    while True:
        try:
            with urllib.request.urlopen(VM + "/health", timeout=5) as r:
                r.read()
            return
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(2)


def backfill(now):
    """The counters as they would have been: the integral of demand.rate, sampled every STEP seconds."""
    start = (now - DAYS * 86400) // STEP * STEP
    total, lines = 0.0, []
    for t in range(start, now // STEP * STEP, STEP):
        total += demand.rate(t, PHASE) * STEP
        lines += [f'demo_requests_total{{namespace="demo",service="{a}",pod="history"}} {int(total)} {t * 1000}' for a in APPS]
        if len(lines) >= 50_000:
            store(lines)
            lines = []
    if lines:
        store(lines)
    print(f"history: {DAYS} days written", flush=True)


async def request(app):
    host, port = HOSTS.format(app=app).split(":")
    began, result = time.monotonic(), "failed"
    writer = None
    try:
        async with asyncio.timeout(TIMEOUT_SECONDS):
            reader, writer = await asyncio.open_connection(host, int(port))   # a new connection: every pod gets a share
            writer.write(b"GET / HTTP/1.1\r\nHost: demo\r\nConnection: close\r\n\r\n")
            status = (await reader.readline()).split()
            await reader.read()
            if len(status) > 1 and status[1] == b"200":
                result = "ok"
    except (OSError, TimeoutError, ValueError):
        pass
    finally:
        if writer is not None:
            writer.close()
    c = count[app]
    c[result] += 1
    if result == "ok" and time.monotonic() - began > SLOW_SECONDS:
        c["slow"] += 1


async def drive():
    """One schedule for both applications: the arrival times follow demand.rate and nothing else."""
    at, tasks = time.time(), set()
    while True:
        at += 1 / demand.rate(at, PHASE)
        wait = at - time.time()
        if wait > 0:
            await asyncio.sleep(wait)
        for a in APPS:
            count[a]["sent"] += 1
            t = asyncio.create_task(request(a))
            tasks.add(t)
            t.add_done_callback(tasks.discard)


def counters(ip):
    """One pod's own counters, or nothing: a pod that does not answer loses its sample, the others keep theirs."""
    try:
        with urllib.request.urlopen(f"http://{ip}:8000/metrics", timeout=2) as r:
            return r.read(4096).decode()
    except OSError as e:
        print(f"scrape {ip}: {e}", flush=True)
        return ""


def scrape(pool):
    """Every ready pod's counters, how many pods are ready, and the client's own counts."""
    now = int(time.time() * 1000)
    lines = [f'demo_client_{k}_total{{service="{a}"}} {v} {now}' for a in APPS for k, v in count[a].items()]
    for a in APPS:
        try:
            ips = sorted({i[4][0] for i in socket.getaddrinfo(PODS.format(app=a), 8000, family=socket.AF_INET, type=socket.SOCK_STREAM)})
        except OSError:
            ips = []
        lines.append(f'demo_ready_pods{{service="{a}"}} {len(ips)} {now}')
        for ip, text in zip(ips, pool.map(counters, ips)):
            pod = ',pod="' + ip + '"}'
            lines += [m.replace("}", pod) + f" {now}" for m in text.split("\n") if m]
    store(lines)


async def measure():
    """At fixed times, however long a round takes: the autoscalers' query counts the samples."""
    with ThreadPoolExecutor(16) as pool:
        while True:
            await asyncio.sleep(STEP - time.time() % STEP)
            try:
                await asyncio.to_thread(scrape, pool)
            except OSError as e:
                print(f"store: {e}", flush=True)


async def main():
    await asyncio.to_thread(wait_for_store)
    if DAYS:
        await asyncio.to_thread(backfill, int(time.time()))
    print("live traffic starts", flush=True)
    await asyncio.gather(drive(), measure())


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
