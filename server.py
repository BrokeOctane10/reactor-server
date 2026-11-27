import socket
import selectors
import logging
import json
import signal
import sys
from typing import Callable, Dict, Tuple, Optional

from protocol import ConnectionContext, ConnectionState
from http_parser import HTTPParser, HTTPRequest
from websocket import WebSocketProtocol, WebSocketOpcode

logger = logging.getLogger("reactor_server.server")


class ReactorServer:
    RECV_BUFFER_SIZE: int = 65536
    LISTEN_BACKLOG: int = 2048

    def __init__(
        self,
        host: str,
        port: int,
        router_callback: Callable[[HTTPRequest], Tuple[bytes, Dict[str, str]]],
        idle_timeout: float = 120.0,
    ):
        self.host: str = host
        self.port: int = port
        self.router_callback: Callable = router_callback
        self.idle_timeout: float = idle_timeout
        self.selector: selectors.DefaultSelector = selectors.DefaultSelector()
        self.server_sock: Optional[socket.socket] = None
        self.conns: Dict[int, ConnectionContext] = {}
        self.is_running: bool = False
        self._ws_handlers: Dict[int, Callable[[ConnectionContext, object, list], bool]] = {
            WebSocketOpcode.CLOSE: self._handle_ws_close,
            WebSocketOpcode.PING: self._handle_ws_ping,
            WebSocketOpcode.TEXT: self._handle_ws_message,
            WebSocketOpcode.BINARY: self._handle_ws_message,
        }
        self._setup_signals()

    def _setup_signals(self) -> None:
        def handle_shutdown(sig, frame):
            logger.info(f"Signal {sig} caught; stopping ReactorServer...")
            self.stop()
            sys.exit(0)

        try:
            signal.signal(signal.SIGINT, handle_shutdown)
            signal.signal(signal.SIGTERM, handle_shutdown)
        except Exception:
            pass

    def start(self) -> None:
        self.server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_sock.setblocking(False)
        self.server_sock.bind((self.host, self.port))
        self.server_sock.listen(self.LISTEN_BACKLOG)

        self.selector.register(self.server_sock, selectors.EVENT_READ, self._accept_callback)
        self.is_running = True
        logger.info(
            f"ReactorServer active & listening on http://{self.host}:{self.port} "
            f"(Selector: {type(self.selector).__name__})"
        )

        try:
            while self.is_running:
                events = self.selector.select(timeout=1.0)
                for key, mask in events:
                    if key.fileobj is self.server_sock:
                        self._accept_callback()
                    else:
                        self._io_callback(key.fileobj, mask)
                self._sweep_idle_connections()
        except Exception as exc:
            logger.error(f"Reactor event loop fault: {exc}", exc_info=True)
        finally:
            self.stop()

    def stop(self) -> None:
        self.is_running = False
        logger.info("Tearing down ReactorServer connections and selector...")

        for _, ctx in list(self.conns.items()):
            try:
                self.selector.unregister(ctx.sock)
            except Exception:
                pass
            ctx.close()
        self.conns.clear()

        if self.server_sock is not None:
            try:
                self.selector.unregister(self.server_sock)
                self.server_sock.close()
            except Exception:
                pass
            self.server_sock = None

        try:
            self.selector.close()
        except Exception:
            pass
        logger.info("ReactorServer stopped.")

    def _accept_callback(self) -> None:
        if self.server_sock is None:
            return
        try:
            while True:
                client_sock, addr = self.server_sock.accept()
                client_sock.setblocking(False)
                client_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

                ctx = ConnectionContext(client_sock, addr)
                self.conns[client_sock.fileno()] = ctx
                self.selector.register(client_sock, selectors.EVENT_READ, self._io_callback)
        except BlockingIOError:
            pass
        except OSError as exc:
            logger.error(f"Socket accept failure: {exc}")

    def _io_callback(self, sock: socket.socket, mask: int) -> None:
        try:
            fileno = sock.fileno()
        except OSError:
            return

        ctx = self.conns.get(fileno)
        if ctx is None:
            try:
                self.selector.unregister(sock)
                sock.close()
            except Exception:
                pass
            return

        if mask & selectors.EVENT_READ:
            try:
                chunk = sock.recv(self.RECV_BUFFER_SIZE)
                if not chunk:
                    self._close_connection(ctx)
                    return
                ctx.feed_read(chunk)
                self._dispatch_state_machine(ctx)
            except (ConnectionResetError, BrokenPipeError, OSError):
                self._close_connection(ctx)
                return

        if mask & selectors.EVENT_WRITE and ctx.can_flush():
            try:
                wview = ctx.write_view()
                try:
                    sent = sock.send(wview)
                finally:
                    wview.release()
                ctx.consume_write(sent)
                if not ctx.can_flush() and ctx.state != ConnectionState.WEBSOCKET_ACTIVE:
                    self.selector.modify(sock, selectors.EVENT_READ, self._io_callback)
            except (ConnectionResetError, BrokenPipeError, OSError):
                self._close_connection(ctx)

    def _sync_write_interest(self, ctx: ConnectionContext) -> None:
        events = selectors.EVENT_READ | (selectors.EVENT_WRITE if ctx.can_flush() else 0)
        try:
            self.selector.modify(ctx.sock, events, self._io_callback)
        except Exception:
            pass

    def _handle_ws_close(self, ctx: ConnectionContext, frame: object, step_logs: list) -> bool:
        logger.info(f"WebSocket CLOSE frame on Conn#{ctx.id}")
        ctx.queue_write(WebSocketProtocol.encode_close(1000, "Normal Closure"))
        self._close_connection(ctx)
        return False

    def _handle_ws_ping(self, ctx: ConnectionContext, frame: object, step_logs: list) -> bool:
        ctx.queue_write(WebSocketProtocol.encode_pong(frame.payload))
        return True

    def _handle_ws_message(self, ctx: ConnectionContext, frame: object, step_logs: list) -> bool:
        decoded_text = frame.payload.decode('utf-8', errors='replace')
        packet = json.dumps({
            "type": "ws_result",
            "echo": decoded_text,
            "logs": step_logs,
        }).encode('utf-8')
        ctx.queue_write(WebSocketProtocol.encode_frame(packet, opcode=WebSocketOpcode.TEXT, fin=True))
        return True

    def _dispatch_state_machine(self, ctx: ConnectionContext) -> None:
        try:
            if ctx.state in (ConnectionState.READING_HTTP, ConnectionState.HTTP_SERVING):
                while True:
                    parsed = HTTPParser.parse_request(ctx.read_buffer)
                    if parsed is None:
                        break
                    req, _ = parsed
                    ctx.metrics.requests_handled = ctx.metrics.requests_handled + 1

                    if req.get_header("upgrade").lower() == "websocket":
                        accept_key = WebSocketProtocol.compute_accept_key(req.get_header("sec-websocket-key"))
                        upgrade_resp = HTTPParser.encode_response(
                            101,
                            "Switching Protocols",
                            {
                                "Upgrade": "websocket",
                                "Connection": "Upgrade",
                                "Sec-WebSocket-Accept": accept_key,
                            },
                        )
                        ctx.transition_state(ConnectionState.WEBSOCKET_ACTIVE)
                        ctx.queue_write(upgrade_resp)
                        break

                    body, headers = self.router_callback(req)
                    if req.get_header("connection").lower() == "close":
                        ctx.keep_alive = False
                    ctx.queue_write(HTTPParser.encode_response(200, "OK", headers, body))

                self._sync_write_interest(ctx)
                if not ctx.keep_alive and not ctx.can_flush():
                    self._close_connection(ctx)

            elif ctx.state == ConnectionState.WEBSOCKET_ACTIVE:
                while True:
                    frame_res = WebSocketProtocol.parse_frame_with_logs(ctx.read_buffer)
                    if frame_res is None:
                        break
                    frame, _, step_logs = frame_res
                    handler = self._ws_handlers.get(frame.opcode)
                    if handler is not None:
                        keep_open = handler(ctx, frame, step_logs)
                        if not keep_open:
                            return
                self._sync_write_interest(ctx)

        except Exception as exc:
            logger.warning(f"Protocol error on Conn#{ctx.id}: {exc}")
            err_resp = HTTPParser.encode_response(
                400, "Bad Request", {"Content-Type": "text/plain"}, b"Bad Request / Protocol Error"
            )
            ctx.queue_write(err_resp)
            self._sync_write_interest(ctx)
            self._close_connection(ctx)

    def _sweep_idle_connections(self) -> None:
        for _, ctx in list(self.conns.items()):
            if ctx.is_timed_out(self.idle_timeout):
                logger.info(f"Conn#{ctx.id} idle timeout ({self.idle_timeout}s); closing.")
                self._close_connection(ctx)

    def _close_connection(self, ctx: ConnectionContext) -> None:
        try:
            fd = ctx.sock.fileno()
        except OSError:
            fd = -1
        if fd in self.conns:
            try:
                self.selector.unregister(ctx.sock)
            except Exception:
                pass
            self.conns.pop(fd, None)
        ctx.close()
