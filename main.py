import argparse
import json
import logging
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Tuple, Dict, Callable, Optional, List

from server import ReactorServer
from http_parser import HTTPRequest

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)

logger = logging.getLogger("reactor_server")

_bench_lock = threading.Lock()
_active_bench_procs: List[subprocess.Popen] = []
_bench_cancelled = threading.Event()
_bench_running = threading.Event()
_bench_output: str = ""
_bench_done = threading.Event()


def _handle_root(req: HTTPRequest) -> Tuple[bytes, Dict[str, str]]:
    html = b"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>reactor server - Dual Terminal Console</title>
    <style>
        * {
            box-sizing: border-box;
        }
        html, body {
            background-color: #060606;
            color: #d5d8e0;
            font-family: "Courier New", Courier, monospace;
            margin: 0;
            padding: 0;
            width: 100vw;
            height: 100vh;
            overflow: hidden;
            font-size: clamp(12px, 1.05vw, 15px);
        }
        .viewport-shell {
            display: flex;
            flex-direction: column;
            width: 100%;
            height: 100%;
            padding: clamp(14px, 2.2vw, 32px);
            gap: clamp(20px, 3.5vh, 44px);
        }
        .terminal-pane {
            display: flex;
            flex-direction: column;
            flex: 1 1 0;
            min-height: 0;
            width: 100%;
        }
        .terminal-header {
            color: #a68d77;
            font-weight: bold;
            margin-bottom: 8px;
            letter-spacing: 0.4px;
            flex: 0 0 auto;
        }
        .terminal-output {
            background: #060606;
            border: none;
            outline: none;
            padding: 0;
            flex: 1 1 auto;
            min-height: 0;
            width: 100%;
            overflow-y: auto;
            white-space: pre-wrap;
            word-break: break-word;
            line-height: 1.45;
            color: #d5d8e0;
        }
        #output2 {
            border-left: 2px solid #1e2029;
            padding-left: clamp(8px, 1.2vw, 16px);
        }
        .prompt-line {
            display: flex;
            align-items: center;
            background: #060606;
            padding-top: 8px;
            width: 100%;
            flex: 0 0 auto;
        }
        .prompt-label {
            color: #a68d77;
            font-weight: bold;
            margin-right: 8px;
            white-space: nowrap;
        }
        input {
            background: transparent;
            border: none;
            outline: none;
            color: #d5d8e0;
            font-family: inherit;
            font-size: inherit;
            flex: 1 1 auto;
            min-width: 0;
            width: 100%;
        }
        .line-muted { color: #717685; }
        .line-error { color: #bd5a5a; }
        .line-success { color: #849487; }
        .line-accent { color: #a68d77; }
        .line-ws { color: #778894; }
    </style>
</head>
<body>
    <div class="viewport-shell">
        <section class="terminal-pane" aria-label="Terminal 1">
            <div class="terminal-header">TUI 1 ::  Cli Session &amp; Echo Output</div>
            <div class="terminal-output" id="output1"></div>
            <div class="prompt-line">
                <span class="prompt-label">idk@shrek</span>
                <input type="text" id="input1" autofocus autocomplete="off" spellcheck="false" />
            </div>
        </section>

        <section class="terminal-pane" aria-label="Terminal 2">
            <div class="terminal-header" style="color: #849487;">TUI 2 :: Real-Time WebSocket Framing &amp; XOR Unmasking Engine / Benchmark Monitor</div>
            <div class="terminal-output" id="output2"></div>
        </section>
    </div>

    <script>
        const out1 = document.getElementById('output1');
        const inp1 = document.getElementById('input1');
        const out2 = document.getElementById('output2');

        function writeLine(container, text, cls = '') {
            const div = document.createElement('div');
            if (cls) div.className = cls;
            div.textContent = text;
            container.appendChild(div);
            container.scrollTop = container.scrollHeight;
        }

        writeLine(out1, "reactor server v1.0 [Epoll / Non-Blocking Socket Engine]", "line-muted");
        writeLine(out1, "Commands: clear | help | metrics | bench | <any text>", "line-muted");
        writeLine(out2, "[SYSTEM] Terminal 2 idle. Type 'bench' in Terminal 1 (Ctrl+Shift+C to cancel) or send text for live WS XOR logs.", "line-muted");

        const wsProtocol = location.protocol === 'https:' ? 'wss://' : 'ws://';
        const ws = new WebSocket(wsProtocol + location.host + '/ws');

        ws.onopen = () => {
            writeLine(out1, "Connected to ws://" + location.host + "/ws (RFC 6455)", "line-success");
            writeLine(out2, "[WS-STATE] Handshake complete (101 Switching Protocols).", "line-success");
        };

        ws.onmessage = (event) => {
            try {
                const payload = JSON.parse(event.data);
                if (payload.type === 'ws_result') {
                    writeLine(out1, `Echo Response -> ${payload.echo}`, "line-accent");
                    writeLine(out2, "--------------------------------------------------------------------------------", "line-muted");
                    writeLine(out2, `[INCOMING FRAME] Decoded message: "${payload.echo}"`, "line-success");
                    if (Array.isArray(payload.logs)) {
                        payload.logs.forEach(logLine => writeLine(out2, `  ${logLine}`, "line-ws"));
                    }
                }
            } catch (_) {
                writeLine(out1, event.data, "line-accent");
            }
        };

        ws.onerror = () => {
            writeLine(out1, "WebSocket error occurred.", "line-error");
            writeLine(out2, "[WS-ERROR] Socket error encountered.", "line-error");
        };

        ws.onclose = () => {
            writeLine(out1, "WebSocket connection closed.", "line-error");
            writeLine(out2, "[WS-STATE] WebSocket connection closed.", "line-error");
        };

        let benchPollTimer = null;
        let benchActiveClient = false;

        function stopBenchPoll() {
            if (benchPollTimer !== null) {
                clearInterval(benchPollTimer);
                benchPollTimer = null;
            }
            benchActiveClient = false;
        }

        function cancelBenchmark() {
            if (!benchActiveClient) {
                writeLine(out2, "[BENCH] No benchmark currently running.", "line-muted");
                return;
            }
            stopBenchPoll();
            fetch('/cancel-bench', { method: 'POST' })
                .then(r => r.text())
                .then(msg => writeLine(out2, msg, "line-error"))
                .catch(() => writeLine(out2, "[BENCH] Sent cancel signal (Ctrl+Shift+C).", "line-error"));
        }

        function pollBenchmarkStatus() {
            fetch('/bench-status')
                .then(r => r.json())
                .then(st => {
                    if (!st.running) {
                        stopBenchPoll();
                        if (st.output) {
                            st.output.split('\\n').forEach(line => {
                                if (line.length > 0) {
                                    writeLine(out2, line, st.cancelled ? "line-error" : "line-success");
                                }
                            });
                        }
                        writeLine(out2, "================================================================================", "line-muted");
                    }
                })
                .catch(err => {
                    stopBenchPoll();
                    writeLine(out2, "[BENCH-ERROR] " + err, "line-error");
                });
        }

        function runManualBenchmark() {
            if (benchActiveClient) {
                writeLine(out2, "[BENCH] Benchmark already in progress... Press Ctrl+Shift+C to cancel.", "line-muted");
                return;
            }
            benchActiveClient = true;
            writeLine(out2, "================================================================================", "line-muted");
            writeLine(out2, "$ ab -n 10000 -c 50 -k -r -s 60 http://127.0.0.1:8080/health (4 worker threads)", "line-accent");
            writeLine(out2, "[BENCH] Running 10,000 requests across 4 benchmark worker threads... (Ctrl+Shift+C to quit)", "line-muted");

            fetch('/run-bench', { method: 'POST' })
                .then(r => r.text())
                .then(() => {
                    benchPollTimer = setInterval(pollBenchmarkStatus, 300);
                })
                .catch(err => {
                    stopBenchPoll();
                    writeLine(out2, "[BENCH-ERROR] " + err, "line-error");
                });
        }

        const commandTable = {
            clear: () => { out1.innerHTML = ''; },
            help: () => writeLine(out1, "Commands: clear | help | metrics | bench | <any text> (Ctrl+Shift+C cancels bench)", "line-muted"),
            metrics: () => fetch('/metrics').then(r => r.text()).then(d => writeLine(out1, d, "line-success")),
            bench: () => runManualBenchmark(),
        };

        document.addEventListener('keydown', (e) => {
            if (e.ctrlKey && e.shiftKey && (e.key === 'C' || e.key === 'c' || e.code === 'KeyC')) {
                e.preventDefault();
                cancelBenchmark();
                return;
            }
            if (e.target === inp1 && e.key === 'Enter') {
                const raw = inp1.value;
                const cmd = raw.trim();
                if (!cmd) return;

                writeLine(out1, "idk@shrek " + raw);

                if (Object.prototype.hasOwnProperty.call(commandTable, cmd)) {
                    commandTable[cmd]();
                } else if (ws.readyState === WebSocket.OPEN) {
                    ws.send(raw);
                } else {
                    writeLine(out1, "Socket not open.", "line-error");
                }
                inp1.value = '';
            }
        });

        document.addEventListener('click', () => inp1.focus());
    </script>
</body>
</html>"""
    return html, {"Content-Type": "text/html; charset=utf-8"}


def _handle_health(req: HTTPRequest) -> Tuple[bytes, Dict[str, str]]:
    return b'{"status":"healthy","engine":"reactor-server"}', {"Content-Type": "application/json"}


def _handle_metrics(req: HTTPRequest) -> Tuple[bytes, Dict[str, str]]:
    return b'{"status":"operational","reactor_selector":"EpollSelector"}', {"Content-Type": "application/json"}


def _terminate_active_bench() -> bool:
    global _active_bench_proc, _bench_output
    with _bench_lock:
        _bench_cancelled.set()
        stopped = False
        for proc in _active_bench_procs:
            if proc is not None and proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=2)
                stopped = True
        _active_bench_procs.clear()
        _bench_running.clear()
        _bench_output = "[BENCH] Cancelled by user (Ctrl+Shift+C)."
        _bench_done.set()
        return stopped


def _run_ab_worker(worker_id: int, req_count: int, concurrency: int, target_url: str) -> str:
    cmd = [
        "ab",
        "-n",
        str(req_count),
        "-c",
        str(concurrency),
        "-k",
        "-r",
        "-s",
        "60",
        target_url,
    ]
    proc: Optional[subprocess.Popen] = None
    try:
        if _bench_cancelled.is_set():
            return f"[Worker-{worker_id}] Cancelled before start."
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        with _bench_lock:
            _active_bench_procs.append(proc)
        stdout, stderr = proc.communicate(timeout=90)
        if _bench_cancelled.is_set():
            return f"[Worker-{worker_id}] Cancelled."
        if stdout and "Requests per second:" in stdout:
            rps_line = ""
            time_line = ""
            failed_line = ""
            for line in stdout.splitlines():
                if line.startswith("Requests per second:"):
                    rps_line = line.strip()
                elif line.startswith("Time taken for tests:"):
                    time_line = line.strip()
                elif line.startswith("Failed requests:"):
                    failed_line = line.strip()
            parts = [p for p in [rps_line, time_line, failed_line] if p]
            return f"[Worker-{worker_id} ({req_count} reqs)] " + " | ".join(parts)
        return f"[Worker-{worker_id}] " + (stderr.strip() or stdout.strip() or "Completed.")
    except subprocess.TimeoutExpired:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait(timeout=2)
        return f"[Worker-{worker_id}] Timed out."
    except FileNotFoundError:
        return "Error: 'ab' (ApacheBench) is not installed on this system. Install apache-tools or apache2-utils."
    except Exception as exc:
        return f"[Worker-{worker_id}] Error: {exc}"
    finally:
        with _bench_lock:
            if proc in _active_bench_procs:
                _active_bench_procs.remove(proc)


def _bench_coordinator(target_url: str) -> None:
    global _bench_output
    num_workers = 4
    total_requests = 10000
    per_worker_reqs = total_requests // num_workers
    per_worker_conc = 12
    results: List[str] = []

    try:
        with ThreadPoolExecutor(max_workers=num_workers) as pool:
            futures = [
                pool.submit(_run_ab_worker, idx + 1, per_worker_reqs, per_worker_conc, target_url)
                for idx in range(num_workers)
            ]
            for fut in futures:
                if _bench_cancelled.is_set():
                    break
                results.append(fut.result())

        with _bench_lock:
            if _bench_cancelled.is_set():
                _bench_output = "[BENCH] Cancelled by user (Ctrl+Shift+C)."
            elif results and "not installed on this system" in results[0]:
                _bench_output = results[0]
            else:
                header = f"[BENCH] Multi-threaded run complete ({total_requests} requests across {num_workers} threads, -c {per_worker_conc}/thread):"
                _bench_output = "\n".join([header] + results)
    except Exception as exc:
        with _bench_lock:
            _bench_output = f"[BENCH-ERROR] {exc}"
    finally:
        with _bench_lock:
            _active_bench_procs.clear()
            _bench_running.clear()
            _bench_done.set()


def _handle_run_bench(req: HTTPRequest) -> Tuple[bytes, Dict[str, str]]:
    global _bench_output
    host_header = req.get_header("host") or "127.0.0.1:8080"
    target_url = f"http://{host_header}/health"
    with _bench_lock:
        if _bench_running.is_set():
            return b"already_running", {"Content-Type": "text/plain; charset=utf-8"}
        _bench_cancelled.clear()
        _bench_done.clear()
        _bench_output = ""
        _bench_running.set()

    t = threading.Thread(target=_bench_coordinator, args=(target_url,), daemon=True)
    t.start()
    return b"started", {"Content-Type": "text/plain; charset=utf-8"}


def _handle_bench_status(req: HTTPRequest) -> Tuple[bytes, Dict[str, str]]:
    with _bench_lock:
        payload = {
            "running": _bench_running.is_set(),
            "done": _bench_done.is_set(),
            "cancelled": _bench_cancelled.is_set(),
            "output": _bench_output,
        }
    return json.dumps(payload).encode("utf-8"), {"Content-Type": "application/json"}


def _handle_cancel_bench(req: HTTPRequest) -> Tuple[bytes, Dict[str, str]]:
    stopped = _terminate_active_bench()
    msg = "[BENCH] Worker processes terminated via Ctrl+Shift+C." if stopped else "[BENCH] Cancelled (Ctrl+Shift+C)."
    return msg.encode('utf-8'), {"Content-Type": "text/plain; charset=utf-8"}


ROUTE_TABLE: Dict[str, Callable[[HTTPRequest], Tuple[bytes, Dict[str, str]]]] = {
    "/": _handle_root,
    "/health": _handle_health,
    "/metrics": _handle_metrics,
    "/run-bench": _handle_run_bench,
    "/bench-status": _handle_bench_status,
    "/cancel-bench": _handle_cancel_bench,
}


def app_router(req: HTTPRequest) -> Tuple[bytes, Dict[str, str]]:
    if req.path != "/health":
        logger.info(f"HTTP {req.method} request received for path: {req.path}")
    handler = ROUTE_TABLE.get(req.path)
    if handler is not None:
        return handler(req)
    return b"404 Not Found", {"Content-Type": "text/plain; charset=utf-8"}


def main() -> None:
    parser = argparse.ArgumentParser(description="reactor server")
    parser.add_argument("--host", type=str, default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--timeout", type=float, default=120.0)
    args = parser.parse_args()

    server = ReactorServer(host=args.host, port=args.port, router_callback=app_router, idle_timeout=args.timeout)
    try:
        server.start()
    except KeyboardInterrupt:
        _terminate_active_bench()
        logger.info("ReactorServer shut down.")


if __name__ == "__main__":
    main()
