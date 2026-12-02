"""Tiny test backend for the load balancer.

Usage: python3 server.py [PORT] [--delay-ms N]     (PORT default 9001)

  --delay-ms N  extra latency (0-5000 ms) added to every route except /health.
                Default 0, or the BACKEND_DELAY_MS environment variable. The
                command-line value wins. Used to build slow/fast backend mixes.

Routes
  /, /fast      ~2 ms response
  /heavy        ~200 ms response
  /slow?ms=N    N ms response (0-5000). The load balancer's socket timeout is
                2 s, so ms > 2000 is a handy way to test backend failure.
  /health       instant "OK"
  anything else 404
"""

import os
import signal
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

DEFAULT_PORT = 9001
FAST_DELAY_S = 0.002
HEAVY_DELAY_S = 0.2
DEFAULT_SLOW_MS = 500
MAX_SLOW_MS = 5000
MAX_EXTRA_DELAY_MS = 5000


def parse_port(argv):
    if len(argv) < 2:
        return DEFAULT_PORT
    try:
        port = int(argv[1])
    except ValueError:
        sys.exit(f"[Backend] Invalid port '{argv[1]}': expected an integer")
    if not 1 <= port <= 65535:
        sys.exit(f"[Backend] Invalid port {port}: must be between 1 and 65535")
    return port


def parse_delay(raw, source):
    try:
        delay = int(raw)
    except ValueError:
        sys.exit(f"[Backend] Invalid {source} '{raw}': expected an integer")
    if not 0 <= delay <= MAX_EXTRA_DELAY_MS:
        sys.exit(
            f"[Backend] Invalid {source} {delay}: "
            f"must be between 0 and {MAX_EXTRA_DELAY_MS}"
        )
    return delay


def parse_args(argv):
    """Return (port, extra_delay_seconds)."""
    port_arg = None
    delay_ms = parse_delay(os.environ.get("BACKEND_DELAY_MS", "0"), "BACKEND_DELAY_MS")
    args = argv[1:]
    i = 0
    while i < len(args):
        arg = args[i]
        if arg == "--delay-ms":
            if i + 1 >= len(args):
                sys.exit("[Backend] --delay-ms needs a value")
            delay_ms = parse_delay(args[i + 1], "--delay-ms")
            i += 2
        elif arg.startswith("--delay-ms="):
            delay_ms = parse_delay(arg.split("=", 1)[1], "--delay-ms")
            i += 1
        elif arg.startswith("-"):
            sys.exit(f"[Backend] Unknown option '{arg}'")
        elif port_arg is None:
            port_arg = arg
            i += 1
        else:
            sys.exit(f"[Backend] Unexpected argument '{arg}'")
    return parse_port(["server.py"] + ([port_arg] if port_arg else [])), delay_ms / 1000


PORT, EXTRA_DELAY_S = parse_args(sys.argv)


class BackendHandler(BaseHTTPRequestHandler):
    timeout = 5

    def _reply(self, status, text):
        body = text.encode()
        try:
            self.send_response(status)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-Backend-Port", str(PORT))
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Expose-Headers", "X-Backend-Port")
            self.send_header("Connection", "close")
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_GET(self):
        url = urlsplit(self.path)

        if EXTRA_DELAY_S and url.path != "/health":
            time.sleep(EXTRA_DELAY_S)

        if url.path in ("/", "/fast"):
            time.sleep(FAST_DELAY_S)
            self._reply(200, f"Fast response from Backend on port {PORT}\n")
        elif url.path == "/heavy":
            time.sleep(HEAVY_DELAY_S)
            self._reply(200, f"Heavy response from Backend on port {PORT}\n")
        elif url.path == "/slow":
            raw = parse_qs(url.query).get("ms", [str(DEFAULT_SLOW_MS)])[0]
            try:
                ms = int(raw)
            except ValueError:
                self._reply(400, "ms must be an integer\n")
                return
            if not 0 <= ms <= MAX_SLOW_MS:
                self._reply(400, f"ms must be between 0 and {MAX_SLOW_MS}\n")
                return
            time.sleep(ms / 1000)
            self._reply(200, f"Slow ({ms} ms) response from Backend on port {PORT}\n")
        elif url.path == "/health":
            self._reply(200, "OK\n")
        else:
            self._reply(404, f"Not found on Backend port {PORT}\n")

    do_HEAD = do_GET

    def log_message(self, format, *args):
        return


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128


def main():
    try:
        server = Server(("0.0.0.0", PORT), BackendHandler)
    except OSError as exc:
        sys.exit(f"[Backend] Cannot listen on port {PORT}: {exc}")

    def stop(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)

    print(
        f"[Backend] Listening on port {PORT} "
        f"(extra delay {EXTRA_DELAY_S * 1000:.0f} ms)...",
        flush=True,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        print("Server stopped.")


if __name__ == "__main__":
    main()
