# ReactorServer

A zero-dependency, non-blocking HTTP/1.1 and WebSocket (RFC 6455) server built from scratch in Python using selectors and raw socket I/O, complete with a dual-pane browser TUI for live WebSocket frame inspection and ApacheBench (ab) load testing.

# Architecture & Core Features

Non-Blocking Event Loop (server.py): Built around selectors.DefaultSelector (epoll on Linux/Android) with non-blocking TCP sockets, TCP_NODELAY, per-connection state machines, and automatic idle-connection sweeping.

# Custom HTTP/1.1 Parser (http_parser.py):

Zero-copy buffer slicing via bytearray and memoryview with explicit slice lifetime management.

Supports persistent keep-alive connections, Content-Length bodies, and Transfer-Encoding: chunked decoding/encoding.

Enforces configurable header (64 KiB) and body (10 MiB) size bounds.

# RFC 6455 WebSocket Engine (websocket.py):

Handles 101 Switching Protocols handshakes (SHA-1 + Base64 Sec-WebSocket-Accept key derivation).

Parses 7-bit, 16-bit (!H), and 64-bit (!Q) payload lengths, control frames (PING, PONG, CLOSE), and byte-level XOR unmasking with step-by-step trace logs.

Connection Lifecycle & Metrics (protocol.py): Uses __slots__-backed connection contexts, IntEnum state transitions, and custom descriptors for tracking read/write byte counters and request counts.

# Interactive Dual-Terminal Web Console (main.py):

TUI 1: Interactive CLI session supporting help, metrics, bench, clear, and live WebSocket echo messages.

TUI 2: Real-time WebSocket header/XOR unmasking log viewer and multi-threaded ab benchmark output monitor (cancellable via Ctrl+Shift+C).

# Project Structure

.
├── main.py          # Entrypoint, HTTP route table, embedded web TUI, and ab benchmark runner
├── server.py        # ReactorServer event loop, socket I/O callbacks, and state dispatch
├── http_parser.py   # HTTP/1.1 request/response parser, chunked transfer decoder, HTTPRequest
├── websocket.py     # RFC 6455 frame encoder/decoder and XOR unmasking engine
└── run.sh           # Startup and automated curl verification script


# Requirements

Python 3.8+ (uses only the Python standard library — no external pip packages required)

Optional: ab (apache2-utils / apache-tools) if you want to trigger the built-in bench command from the web TUI, plus curl for run.sh.

# Usage

Run Directly
```
python3 main.py --host 127.0.0.1 --port 8080 --timeout 120.0
```
Then open http://127.0.0.1:8080 in your browser.

Run with Automated HTTP Checks
```
chmod +x run.sh
./run.sh
```

# Web Console Commands (TUI 1):
help — Display available commands
metrics — Fetch /metrics
bench — Trigger the multi-threaded ab load test (Ctrl+Shift+C to cancel)
clear — Clear TUI 1 output
<any text> — Send a WebSocket text frame and inspect raw header/XOR unmasking logs in TUI 2

# Author
Built by @BrokeOctane10.
