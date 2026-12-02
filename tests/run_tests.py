#!/usr/bin/env python3
"""Functional, security and robustness tests for the load balancer.

Run from the project root:

    python3 tests/run_tests.py                       # tests ./build/load_balancer
    python3 tests/run_tests.py --binary build_asan/load_balancer
    python3 tests/run_tests.py --json tests/results.json

The script starts its own backends (ports 9001-9004) and load balancer
instances (port 8080), so nothing else may be using those ports. Only the
Python standard library is needed. Exit code 0 means every test passed.
"""

import argparse
import atexit
import http.client
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter

ROOT = os.getcwd()
LB_PORT = 8080
BACKEND_PORTS = (9001, 9002, 9003)
FAKE_PORT = 9004
SANITIZER_MARKERS = (
    "ERROR: AddressSanitizer",
    "ERROR: LeakSanitizer",
    "runtime error:",
    "WARNING: ThreadSanitizer",
    "SUMMARY:",
)

results = []  # (group, name, status, detail)
_children = []  # every subprocess we start, for cleanup
SLOW = 1.0  # timing slack factor, raised automatically for sanitizers


# --------------------------------------------------------------------------
# process helpers
# --------------------------------------------------------------------------
def cleanup():
    for p in _children:
        if p.poll() is None:
            try:
                p.kill()
            except OSError:
                pass


atexit.register(cleanup)


def port_open(port, timeout=0.2):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=timeout):
            return True
    except OSError:
        return False


def wait_port(port, timeout=8.0):
    end = time.time() + timeout
    while time.time() < end:
        if port_open(port):
            return True
        time.sleep(0.05)
    return False


def start_backend(port, delay_ms=0):
    cmd = [sys.executable, "backends/server.py", str(port)]
    if delay_ms:
        cmd += ["--delay-ms", str(delay_ms)]
    p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    _children.append(p)
    if not wait_port(port):
        raise RuntimeError(f"backend on port {port} did not start")
    return p


def stop_proc(p, sig=signal.SIGTERM, timeout=5.0):
    if p.poll() is None:
        p.send_signal(sig)
        try:
            p.wait(timeout)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()


def children_of(pid):
    kids = []
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/stat") as f:
                ppid = int(f.read().rsplit(")", 1)[1].split()[1])
        except (OSError, ValueError, IndexError):
            continue
        if ppid == pid:
            kids.append(int(entry))
    return kids


class LB:
    """One load balancer process with its stderr captured to a file."""

    def __init__(
        self,
        binary,
        algo="ROUND_ROBIN",
        threads=4,
        conf="backend.conf",
        rate=0,
        wrapper=None,
    ):
        self.binary, self.algo, self.threads = binary, algo, threads
        self.conf, self.rate, self.wrapper = conf, rate, wrapper
        self.err = tempfile.NamedTemporaryFile(
            prefix="lb_err_", suffix=".log", delete=False
        )
        self.proc = None

    def start(self):
        if port_open(LB_PORT):
            raise RuntimeError(
                f"port {LB_PORT} is already in use before starting "
                "the load balancer (a previous instance is still running?)"
            )
        env = dict(os.environ)
        env["LB_MAX_RPS"] = str(self.rate)
        env.setdefault("ASAN_OPTIONS", "detect_leaks=1")
        env.setdefault("UBSAN_OPTIONS", "print_stacktrace=1")
        env.setdefault("TSAN_OPTIONS", "halt_on_error=0")
        cmd = (self.wrapper or []) + [
            self.binary,
            self.algo,
            str(self.threads),
            self.conf,
        ]
        self.proc = subprocess.Popen(
            cmd, env=env, stdout=subprocess.DEVNULL, stderr=self.err
        )
        _children.append(self.proc)
        if not wait_port(LB_PORT, 10):
            raise RuntimeError("load balancer did not start; see " + self.err.name)
        return self

    @property
    def pid(self):
        return self.proc.pid

    def fds(self):
        return len(os.listdir(f"/proc/{self.pid}/fd"))

    def rss_kb(self):
        with open(f"/proc/{self.pid}/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
        return 0

    def alive(self):
        return self.proc.poll() is None

    def stderr_text(self):
        self.err.flush()
        with open(self.err.name, errors="replace") as f:
            return f.read()

    def stop(self):
        """SIGINT = graceful shutdown. Returns (exit_code, sanitizer_hits)."""
        if self.wrapper:
            # Signal the load balancer itself, not the tracing wrapper.
            for kid in children_of(self.pid):
                try:
                    os.kill(kid, signal.SIGINT)
                except OSError:
                    pass
            try:
                self.proc.wait(15)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        else:
            stop_proc(self.proc, signal.SIGINT, timeout=15)
        text = self.stderr_text()
        hits = [m for m in SANITIZER_MARKERS if m in text]
        return self.proc.returncode, hits


# --------------------------------------------------------------------------
# HTTP helpers
# --------------------------------------------------------------------------
def get(path, timeout=6, source=None):
    """Returns (status, headers dict, body). Never raises on HTTP errors."""
    conn = http.client.HTTPConnection(
        "127.0.0.1",
        LB_PORT,
        timeout=timeout,
        source_address=(source, 0) if source else None,
    )
    try:
        conn.request("GET", path)
        r = conn.getresponse()
        body = r.read().decode(errors="replace")
        return r.status, {k.lower(): v for k, v in r.getheaders()}, body
    except Exception as exc:  # connection refused/reset/timeout
        return 0, {}, f"{type(exc).__name__}: {exc}"
    finally:
        conn.close()


def raw_exchange(payload, wait=3.0, chunk=65536):
    """Send raw bytes, return whatever the server answers (or b'')."""
    s = socket.create_connection(("127.0.0.1", LB_PORT), timeout=wait)
    try:
        try:
            s.sendall(payload)
        except OSError:
            pass
        s.settimeout(wait)
        try:
            return s.recv(chunk)
        except (TimeoutError, OSError):
            return b""
    finally:
        s.close()


def metrics():
    status, _, body = get("/lb-metrics")
    return json.loads(body) if status == 200 else None


def all_from_backends(counter):
    """True when every request in the counter was answered by a real backend."""
    return bool(counter) and set(counter) <= set(map(str, BACKEND_PORTS))


def backend_hits(n, path="/fast", **kw):
    c = Counter()
    for _ in range(n):
        status, hdr, _ = get(path, **kw)
        c[hdr.get("x-backend-port", f"HTTP{status}")] += 1
    return c


# --------------------------------------------------------------------------
# reporting
# --------------------------------------------------------------------------
def record(group, name, ok, detail="", skip=False):
    status = "SKIP" if skip else ("PASS" if ok else "FAIL")
    results.append((group, name, status, detail))
    mark = {"PASS": "  ok ", "FAIL": " FAIL", "SKIP": " skip"}[status]
    print(
        f"[{mark}] {group:<10} {name}" + (f"  -- {detail}" if detail else ""),
        flush=True,
    )


def check(group, name, cond, detail=""):
    record(group, name, bool(cond), detail)
    return bool(cond)


# --------------------------------------------------------------------------
# test groups
# --------------------------------------------------------------------------
ATTACKS = [
    ("SQLi tautology", "/?id=1'%20OR%20'1'='1"),
    ("UNION SELECT", "/?q=1%20UNION%20SELECT%20username,password%20FROM%20users"),
    ("stacked DROP TABLE", "/?q=1;%20DROP%20TABLE%20users"),
    ("time-based SLEEP", "/?q=1%20AND%20SLEEP(5)"),
    ("SQL comment", "/?id=1'--"),
    ("XSS <script>", "/?q=%3Cscript%3Ealert(1)%3C/script%3E"),
    ("javascript: URI", "/?u=javascript:alert(1)"),
    ("path traversal", "/?file=../../etc/passwd"),
    ("double-encoded SQLi", "/?id=1%2527%2520OR%2520%25271%2527%253D%25271"),
    ("triple-encoded traversal", "/?f=%25252e%25252e%25252fetc"),
]
BENIGN = [
    "/fast",
    "/?q=hello+world&page=2",
    "/?name=O'Brien",
    "/?q=select+a+good+book",
    "/?sort=asc&filter=active_users",
    "/fast?user=valeri&session=xyz987654321",
]


def group_basic(binary):
    g = "basic"
    lb = LB(binary, "ROUND_ROBIN", 4, rate=0).start()
    try:
        st, hdr, body = get("/fast")
        check(
            g,
            "proxied request returns 200 and names the backend",
            st == 200 and hdr.get("x-backend-port") in map(str, BACKEND_PORTS),
            f"status={st} backend={hdr.get('x-backend-port')}",
        )

        st, hdr, _ = get("/lb-metrics")
        check(
            g,
            "LB-generated responses carry 'Connection: close'",
            hdr.get("connection") == "close",
            str(hdr.get("connection")),
        )

        m = metrics()
        check(
            g,
            "/lb-metrics is valid JSON with 3 healthy backends",
            m
            and len(m["backend_servers"]) == 3
            and all(b["healthy"] for b in m["backend_servers"]),
        )

        st, _, body = get("/lb-config?algo=LEAST_CONN")
        check(
            g,
            "algorithm can be switched at runtime",
            st == 200 and "LEAST_CONN" in body,
        )
        st, _, _ = get("/lb-config?algo=NOPE")
        check(g, "unknown algorithm is rejected with 400", st == 400, str(st))
        get("/lb-config?algo=ROUND_ROBIN")

        # concurrency sanity: 32 threads x 15 requests, nothing may fail
        codes = Counter()
        lock = threading.Lock()

        def worker():
            for _ in range(15):
                st, _, _ = get("/fast")
                with lock:
                    codes[st] += 1

        ts = [threading.Thread(target=worker) for _ in range(32)]
        [t.start() for t in ts]
        [t.join() for t in ts]
        check(
            g,
            "480 concurrent requests all succeed",
            codes == {200: 480},
            str(dict(codes)),
        )

        # 120 rapid requests: rate limiting is disabled here via LB_MAX_RPS=0
        c = Counter(get("/fast")[0] for _ in range(120))
        check(
            g,
            "LB_MAX_RPS=0 disables rate limiting (120 rapid requests)",
            c == {200: 120},
            str(dict(c)),
        )
        return lb
    except Exception:
        lb.stop()
        raise


def group_waf(lb):
    g = "waf"
    bad = []
    for name, path in ATTACKS:
        st = get(path)[0]
        if st != 403:
            bad.append(f"{name}={st}")
    check(
        g,
        f"all {len(ATTACKS)} attack payloads are blocked with 403",
        not bad,
        ", ".join(bad),
    )

    bad = []
    for path in BENIGN:
        st = get(path)[0]
        if st != 200:
            bad.append(f"{path}={st}")
    check(
        g, f"{len(BENIGN)} legitimate requests are not blocked", not bad, ", ".join(bad)
    )

    m = metrics()
    check(
        g,
        "blocked requests are counted in /lb-metrics",
        m and m["blocked_attacks"] >= len(ATTACKS),
        str(m and m["blocked_attacks"]),
    )


def group_dos(lb):
    g = "dos"
    before_rss = lb.rss_kb()

    # 1. flood without ever finishing the header: the 8 KB cap must hold
    flood = b"GET /?q=" + b"A" * 50_000_000
    answer = raw_exchange(flood, wait=10)
    first = answer.split(b"\r\n", 1)[0].decode(errors="replace")
    check(
        g,
        "50 MB header flood is rejected (431) or dropped",
        b" 431 " in answer[:20] or answer == b"",
        first or "connection dropped",
    )
    time.sleep(0.3)
    growth_mb = (lb.rss_kb() - before_rss) / 1024
    check(
        g,
        "memory stays bounded during the flood (RSS growth < 20 MB)",
        growth_mb < 20,
        f"{growth_mb:.1f} MB",
    )

    # 2. a header section larger than 8 KB
    big = b"GET /fast HTTP/1.1\r\nHost: x\r\nX-Pad: " + b"a" * 20000 + b"\r\n\r\n"
    answer = raw_exchange(big)
    check(
        g,
        "20 KB header section is rejected with 431",
        b" 431 " in answer[:20],
        answer.split(b"\r\n", 1)[0].decode(errors="replace"),
    )

    # 3. a short header followed by an oversized body
    body_req = (
        b"POST /x HTTP/1.1\r\nHost: x\r\nContent-Length: 20000\r\n\r\n" + b"b" * 20000
    )
    answer = raw_exchange(body_req)
    check(
        g,
        "short header + 20 KB body is rejected with 413",
        b" 413 " in answer[:20],
        answer.split(b"\r\n", 1)[0].decode(errors="replace"),
    )

    # 4. 300 KB request used to crash the process (regex stack overflow)
    answer = raw_exchange(
        b"GET /?q=" + b"/*A" * 100_000 + b" HTTP/1.1\r\nHost: x\r\n\r\n"
    )
    check(g, "300 KB request does not crash the server", lb.alive())

    # 5. worst-case 8 KB inputs for the regex engine must be answered quickly
    limit = 1.5 * SLOW
    shapes = {
        "'/*A' x2700": b"/*A" * 2700,
        "'OR ' x2600": b"OR%20" * 1600,
        "';' + 8000 spaces": b";" + b"%20" * 2600,
        "'<' + spaces": b"<" + b"%20" * 2600,
        "quotes x8000": b"'" * 7000,
        "'union ' x1300": b"union%20" * 1000,
        "triple-encoded %25": b"%2525" * 1400,
        "plain 'a' x8000": b"a" * 7500,
    }
    slow_cases = []
    for label, body in shapes.items():
        req = b"GET /?q=" + body + b" HTTP/1.1\r\nHost: x\r\n\r\n"
        if len(req) > 8192:
            req = req[:8100] + b" HTTP/1.1\r\nHost: x\r\n\r\n"
        t0 = time.time()
        raw_exchange(req, wait=10)
        dt = time.time() - t0
        if dt > limit:
            slow_cases.append(f"{label}: {dt:.2f}s")
    check(
        g,
        f"8 KB worst-case regex inputs are answered in < {limit:.1f}s each",
        not slow_cases and lb.alive(),
        "; ".join(slow_cases),
    )


def group_slowloris(lb):
    g = "slowloris"
    base_fds = lb.fds()
    socks = []
    for _ in range(60):
        s = socket.create_connection(("127.0.0.1", LB_PORT))
        s.sendall(b"GET / HTTP/1.1\r\nHost: x\r\n")  # header never finished
        socks.append(s)
    # a few "drippers" that keep the connection alive with one byte at a time
    drippers = []
    for _ in range(5):
        s = socket.create_connection(("127.0.0.1", LB_PORT))
        s.sendall(b"GET / HTTP/1.1\r\n")
        drippers.append(s)
    time.sleep(0.5)
    open_fds = lb.fds()
    check(
        g,
        "60 silent + 5 dripping half-open clients are held",
        open_fds - base_fds >= 60,
        f"fds {base_fds} -> {open_fds}",
    )

    stop_at = time.time() + 5.0 + 3.5 * SLOW
    while time.time() < stop_at:
        for d in drippers:
            try:
                d.send(b"X")
            except OSError:
                pass
        time.sleep(1.0)

    def closed_by_server(s):
        s.settimeout(0.5)
        try:
            data = s.recv(200)
            return True  # 408 text or EOF both mean "server acted"
        except TimeoutError:
            return False
        except OSError:
            return True

    silent_closed = sum(closed_by_server(s) for s in socks)
    drip_closed = sum(closed_by_server(s) for s in drippers)
    check(
        g,
        "silent clients are cut off after the 5 s header deadline",
        silent_closed == 60,
        f"{silent_closed}/60 closed",
    )
    check(
        g,
        "byte-dripping clients are cut off too",
        drip_closed == 5,
        f"{drip_closed}/5 closed",
    )
    time.sleep(0.5)
    check(
        g,
        "file descriptors are released (back to baseline)",
        lb.fds() <= base_fds + 2,
        f"fds {base_fds} -> {lb.fds()}",
    )
    check(g, "normal traffic still works afterwards", get("/fast")[0] == 200)
    for s in socks + drippers:
        s.close()


def group_queue_wait(binary):
    g = "slowloris"
    from concurrent.futures import ThreadPoolExecutor

    lb = LB(binary, "ROUND_ROBIN", 1, rate=0).start()  # ONE worker thread
    try:
        # 8 requests of ~1 s each: the last one waits ~7 s in the queue, longer
        # than the 5 s header deadline, but the client did nothing wrong.
        with ThreadPoolExecutor(8) as ex:
            codes = list(
                ex.map(lambda _: get("/slow?ms=1000", timeout=30)[0], range(8))
            )
        check(
            g,
            "requests queued > 5 s behind a busy worker are served, not 408'd",
            codes == [200] * 8,
            str(Counter(codes)),
        )
    finally:
        rc, hits = lb.stop()
        check(
            g,
            "shutdown clean (queue-wait scenario)",
            rc == 0 and not hits,
            f"exit={rc} {hits}",
        )


def group_ewma(lb):
    g = "latency"
    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(9) as ex:
        list(ex.map(lambda _: get("/heavy"), range(45)))
    m1 = metrics()
    lat1 = [b["avg_latency_ms"] for b in m1["backend_servers"]]
    check(
        g,
        "EWMA reflects 200 ms responses (all backends > 50 ms)",
        all(x > 50 for x in lat1),
        str(lat1),
    )
    time.sleep(6.5 * SLOW)  # longer than one 5 s health-check period
    lat2 = [b["avg_latency_ms"] for b in metrics()["backend_servers"]]
    check(
        g,
        "health checks no longer overwrite the EWMA",
        all(b >= 0.9 * a for a, b in zip(lat1, lat2)),
        f"{lat1} -> {lat2}",
    )


def group_distribution(binary):
    g = "algorithms"
    lb = LB(binary, "ROUND_ROBIN", 4, rate=0).start()
    try:
        c = backend_hits(60)
        check(
            g,
            "ROUND_ROBIN spreads 60 requests evenly (20/20/20)",
            sorted(c.values()) == [20, 20, 20],
            str(dict(c)),
        )

        get("/lb-config?algo=WEIGHTED_RR")
        c = backend_hits(100)
        check(
            g,
            "WEIGHTED_RR with weights 3:1:1 gives 60/20/20",
            (c.get("9001"), c.get("9002"), c.get("9003")) == (60, 20, 20),
            str(dict(c)),
        )

        get("/lb-config?algo=IP_HASH")
        c = backend_hits(30)
        check(
            g,
            "IP_HASH: one client IP always lands on one backend",
            all_from_backends(c) and len(c) == 1,
            str(dict(c)),
        )
        per_ip = {}
        for last in range(2, 12):
            ip = f"127.0.0.{last}"
            seen = {get("/fast", source=ip)[1].get("x-backend-port") for _ in range(4)}
            per_ip[ip] = seen
        sticky = all(len(v) == 1 for v in per_ip.values())
        valid = all(v <= set(map(str, BACKEND_PORTS)) for v in per_ip.values())
        spread = len({next(iter(v)) for v in per_ip.values()})
        check(
            g,
            "IP_HASH: 10 client IPs are sticky and use several backends",
            valid and sticky and spread >= 2,
            f"{spread} distinct backends, sticky={sticky}, valid={valid}",
        )

        get("/lb-config?algo=LEAST_CONN")
        c = backend_hits(30)
        check(
            g,
            "LEAST_CONN serves sequential requests without errors",
            all_from_backends(c) and sum(c.values()) == 30,
            str(dict(c)),
        )
        get("/lb-config?algo=LEAST_TIME")
        c = backend_hits(30)
        check(
            g,
            "LEAST_TIME serves sequential requests without errors",
            all_from_backends(c) and sum(c.values()) == 30,
            str(dict(c)),
        )
    finally:
        rc, hits = lb.stop()
        check(
            g,
            "graceful SIGINT shutdown, exit code 0, no sanitizer reports",
            rc == 0 and not hits,
            f"exit={rc} {hits}",
        )


def group_failover(binary, backends):
    g = "failover"
    lb = LB(binary, "ROUND_ROBIN", 4, rate=0).start()
    try:
        backends[0].kill()
        backends[0].wait()
        c = Counter(get("/fast")[0] for _ in range(40))
        check(
            g,
            "one backend down: all 40 requests still succeed (retry)",
            c == {200: 40},
            str(dict(c)),
        )
        m = metrics()
        check(
            g,
            "the dead backend is reported as unhealthy",
            m and not m["backend_servers"][0]["healthy"],
        )

        for b in backends[1:]:
            b.kill()
            b.wait()
        st = get("/fast")[0]
        check(g, "all backends down: clients get 503, not a hang", st == 503, str(st))

        backends[0] = start_backend(9001)
        for i, p in enumerate((9002, 9003), start=1):
            backends[i] = start_backend(p)
        deadline = time.time() + 8 + 4 * SLOW
        ok = False
        while time.time() < deadline:
            if get("/fast")[0] == 200:
                ok = True
                break
            time.sleep(0.5)
        check(g, "backends restarted: service recovers within one health period", ok)
    finally:
        rc, hits = lb.stop()
        check(
            g,
            "shutdown clean after failover scenario",
            rc == 0 and not hits,
            f"exit={rc} {hits}",
        )


class FakeBackend(threading.Thread):
    """mode='hang'    : accepts connections, never answers (hung process)
    mode='partial' : sends half a response, then stalls past the LB timeout"""

    def __init__(self, port, mode):
        super().__init__(daemon=True)
        self.mode = mode
        self.srv = socket.socket()
        self.srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.srv.bind(("127.0.0.1", port))
        self.srv.listen(32)
        self.stop_flag = False
        self.conns = []

    def run(self):
        self.srv.settimeout(0.2)
        while not self.stop_flag:
            try:
                c, _ = self.srv.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            self.conns.append(c)
            if self.mode == "partial":
                threading.Thread(
                    target=self.serve_partial, args=(c,), daemon=True
                ).start()

    def serve_partial(self, c):
        try:
            c.settimeout(2)
            c.recv(4096)
            c.sendall(
                b"HTTP/1.0 200 OK\r\nContent-Length: 100\r\n"
                b"X-Backend-Port: 9004\r\n\r\npartial-body"
            )
            time.sleep(4)  # longer than the LB's 2 s recv timeout
        except OSError:
            pass

    def close(self):
        self.stop_flag = True
        self.join(2)  # let the accept loop exit before closing
        for c in self.conns:
            try:
                c.close()
            except OSError:
                pass
        self.srv.close()


def write_conf(lines):
    f = tempfile.NamedTemporaryFile("w", suffix=".conf", delete=False)
    f.write("\n".join(lines) + "\n")
    f.close()
    return f.name


def group_health_and_partial(binary):
    g = "proxy"
    # --- hung backend: accepts TCP but never speaks HTTP -------------------
    hang = FakeBackend(FAKE_PORT, "hang")
    hang.start()
    conf = write_conf(["127.0.0.1 9004 1", "127.0.0.1 9001 1", "127.0.0.1 9002 1"])
    lb = LB(binary, "ROUND_ROBIN", 4, conf=conf, rate=0).start()
    try:
        deadline = time.time() + 6 + 6 * SLOW  # connect ok, HTTP check times out
        down = False
        while time.time() < deadline:
            m = metrics()
            if m and not m["backend_servers"][0]["healthy"]:
                down = True
                break
            time.sleep(0.5)
        check(g, "active health check detects a hung backend (TCP open, no HTTP)", down)
        c = Counter(get("/fast")[0] for _ in range(20))
        check(g, "traffic avoids the hung backend", c == {200: 20}, str(dict(c)))
    finally:
        rc, hits = lb.stop()
        hang.close()
        check(
            g,
            "shutdown clean (hung-backend scenario)",
            rc == 0 and not hits,
            f"exit={rc} {hits}",
        )

    # --- backend that fails mid-response ----------------------------------
    part = FakeBackend(FAKE_PORT, "partial")
    part.start()
    conf = write_conf(["127.0.0.1 9004 1", "127.0.0.1 9001 1", "127.0.0.1 9002 1"])
    lb = LB(binary, "ROUND_ROBIN", 4, conf=conf, rate=0).start()
    try:
        s = socket.create_connection(("127.0.0.1", LB_PORT), timeout=8)
        s.sendall(b"GET /fast HTTP/1.1\r\nHost: x\r\n\r\n")
        data = b""
        try:
            while True:
                chunk = s.recv(4096)
                if not chunk:
                    break
                data += chunk
        except (TimeoutError, OSError):
            pass
        s.close()
        check(
            g,
            "no retry after bytes were already sent (exactly one response)",
            data.count(b"HTTP/1.") == 1,
            f"{data.count(b'HTTP/1.')} status lines",
        )
    finally:
        rc, hits = lb.stop()
        part.close()
        check(
            g,
            "shutdown clean (partial-response scenario)",
            rc == 0 and not hits,
            f"exit={rc} {hits}",
        )


def group_rate_limit(binary):
    g = "ratelimit"
    lb = LB(binary, "ROUND_ROBIN", 4, rate=50).start()
    try:
        t0 = time.time()
        c = Counter(get("/fast")[0] for _ in range(120))
        dt = time.time() - t0
        if dt < 0.9:  # all inside one 1 s window, as intended
            check(
                g,
                "limit 50 req/s: 50 pass, the rest get 429",
                c.get(200) == 50 and c.get(429) == 70,
                f"{dict(c)} in {dt:.2f}s",
            )
        else:
            check(
                g,
                "limit 50 req/s: excess requests get 429",
                c.get(429, 0) > 0,
                f"{dict(c)} in {dt:.2f}s (slow machine)",
            )
        time.sleep(1.2)
        check(g, "the limit resets after the 1 s window", get("/fast")[0] == 200)
        st = get("/lb-metrics")[0]
        check(g, "/lb-metrics is exempt from rate limiting", st == 200)
    finally:
        rc, hits = lb.stop()
        check(
            g,
            "shutdown clean (rate-limit scenario)",
            rc == 0 and not hits,
            f"exit={rc} {hits}",
        )


def group_cli(binary):
    g = "cli"

    def run(*args):
        return subprocess.run(
            [binary, *args], capture_output=True, text=True, timeout=10
        ).returncode

    check(
        g, "invalid algorithm name exits non-zero", run("FOO", "4", "backend.conf") != 0
    )
    check(
        g, "thread count 0 exits non-zero", run("ROUND_ROBIN", "0", "backend.conf") != 0
    )
    check(
        g,
        "thread count 65 exits non-zero",
        run("ROUND_ROBIN", "65", "backend.conf") != 0,
    )
    check(
        g,
        "non-numeric thread count exits non-zero",
        run("ROUND_ROBIN", "x", "backend.conf") != 0,
    )
    check(
        g,
        "missing config file exits non-zero",
        run("ROUND_ROBIN", "4", "/nonexistent.conf") != 0,
    )


def group_double_close(binary):
    g = "proxy"
    if not shutil.which("strace"):
        record(
            g,
            "no double close() when a client resets mid-response",
            True,
            "strace not installed",
            skip=True,
        )
        return
    out = tempfile.NamedTemporaryFile(suffix=".strace", delete=False).name
    lb = LB(
        binary,
        "ROUND_ROBIN",
        2,
        rate=0,
        wrapper=["strace", "-f", "-e", "trace=close", "-o", out],
    ).start()
    try:
        import struct

        for _ in range(5):
            s = socket.create_connection(("127.0.0.1", LB_PORT))
            s.sendall(b"GET /slow?ms=300 HTTP/1.1\r\nHost: x\r\n\r\n")
            time.sleep(0.05)
            s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            s.close()  # RST while the backend is still busy
        time.sleep(1.0)
    finally:
        lb.stop()
    with open(out, errors="replace") as f:
        ebadf = sum(1 for line in f if "EBADF" in line)
    check(
        g,
        "no double close() when a client resets mid-response",
        ebadf == 0,
        f"{ebadf} close() calls failed with EBADF",
    )


# --------------------------------------------------------------------------
def preflight(binary):
    """Stop early, with a clear message, if the binary is not the fixed one."""
    lb = LB(binary, "ROUND_ROBIN", 2, rate=0).start()
    try:
        codes = Counter(get("/fast")[0] for _ in range(80))
    finally:
        lb.stop()
    if codes.get(429):
        sys.exit(
            "\nPREFLIGHT FAILED: the binary rate-limits even with LB_MAX_RPS=0 "
            f"({dict(codes)}).\nIt was built from outdated sources. Make sure ALL files "
            "from the zip were copied, in particular\n  src/rate_limiter.cpp, "
            "include/lb/rate_limiter.hpp, src/main.cpp, include/lb/constants.hpp\n"
            "then rebuild:  rm -rf build && cmake -B build -DCMAKE_BUILD_TYPE=Release "
            "&& cmake --build build -j"
        )
    if codes != {200: 80}:
        sys.exit(
            f"\nPREFLIGHT FAILED: unexpected answers from a plain /fast: {dict(codes)}"
        )


def main():
    global SLOW
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--binary", default="build/load_balancer")
    ap.add_argument("--json", help="write the results to this JSON file")
    ap.add_argument("--quiet", action="store_true", help="print only the summary line")
    ap.add_argument(
        "--only",
        default="",
        help="comma list: basic,queue,algorithms,failover,proxy,ratelimit,cli",
    )
    args = ap.parse_args()

    if not os.path.isfile("backends/server.py"):
        sys.exit(
            "Run this script from the project root (backends/server.py not found)."
        )
    binary = args.binary if os.path.isabs(args.binary) else "./" + args.binary
    if not os.path.isfile(binary):
        sys.exit(f"Binary not found: {binary} (build it first).")
    name = args.binary.lower()
    if "asan" in name or "tsan" in name or "san" in name:
        SLOW = 4.0
    busy = [p for p in (LB_PORT, FAKE_PORT, *BACKEND_PORTS) if port_open(p)]
    if busy:
        sys.exit(f"Ports already in use: {busy}. Stop whatever uses them first.")

    if args.quiet:
        global print
        real_print = print
        print = lambda *a, **k: None
    only = {x for x in args.only.split(",") if x}
    want = lambda n: not only or n in only

    backends = [start_backend(p) for p in BACKEND_PORTS]
    t0 = time.time()
    try:
        preflight(binary)
        if want("basic"):
            lb = group_basic(binary)
            try:
                group_waf(lb)
                group_dos(lb)
                group_ewma(lb)
                group_slowloris(lb)
            finally:
                rc, hits = lb.stop()
                check(
                    "basic",
                    "graceful SIGINT shutdown, exit code 0, no sanitizer reports",
                    rc == 0 and not hits,
                    f"exit={rc} {hits}",
                )
        if want("basic") or want("queue"):
            group_queue_wait(binary)
        if want("algorithms"):
            group_distribution(binary)
        if want("failover"):
            group_failover(binary, backends)
        if want("proxy"):
            group_health_and_partial(binary)
            group_double_close(binary)
        if want("ratelimit"):
            group_rate_limit(binary)
        if want("cli"):
            group_cli(binary)
    finally:
        for b in backends:
            stop_proc(b)
        cleanup()

    passed = sum(1 for r in results if r[2] == "PASS")
    failed = [r for r in results if r[2] == "FAIL"]
    skipped = sum(1 for r in results if r[2] == "SKIP")
    if args.quiet:
        print = real_print
    print(
        f"\n{passed} passed, {len(failed)} failed, {skipped} skipped "
        f"in {time.time() - t0:.0f}s  [{args.binary}]"
    )
    for grp, nm, _, detail in failed:
        print(f"  FAILED: [{grp}] {nm}  ({detail})")
    if args.json:
        with open(args.json, "w") as f:
            json.dump(
                {
                    "binary": args.binary,
                    "passed": passed,
                    "failed": len(failed),
                    "skipped": skipped,
                    "results": [
                        dict(group=a, name=b, status=c, detail=d)
                        for a, b, c, d in results
                    ],
                },
                f,
                indent=2,
            )
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
