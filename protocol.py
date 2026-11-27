import socket
import enum
import time
import logging
from typing import Dict, Any, Tuple

logger = logging.getLogger("reactor_server.protocol")


class NonNegativeIntDescriptor:
    def __init__(self, slot_name: str):
        self.slot_name = slot_name

    def __get__(self, instance: Any, owner: Any) -> int:
        if instance is None:
            return 0
        return getattr(instance, f"_{self.slot_name}", 0)

    def __set__(self, instance: Any, value: int) -> None:
        if not isinstance(value, int) or value < 0:
            raise ValueError(f"{self.slot_name} must be a non-negative int, got {value!r}")
        setattr(instance, f"_{self.slot_name}", value)


class ConnectionState(enum.IntEnum):
    READING_HTTP = 1
    HTTP_SERVING = 2
    WEBSOCKET_HANDSHAKE = 3
    WEBSOCKET_ACTIVE = 4
    CLOSING = 5
    CLOSED = 6


class ConnectionMetrics:
    __slots__ = (
        'connected_at', 'last_active', '_bytes_read',
        '_bytes_written', '_requests_handled'
    )

    bytes_read = NonNegativeIntDescriptor("bytes_read")
    bytes_written = NonNegativeIntDescriptor("bytes_written")
    requests_handled = NonNegativeIntDescriptor("requests_handled")

    def __init__(self):
        self.connected_at: float = time.monotonic()
        self.last_active: float = self.connected_at
        self._bytes_read: int = 0
        self._bytes_written: int = 0
        self._requests_handled: int = 0

    def touch(self) -> None:
        self.last_active = time.monotonic()

    def record_read(self, n: int) -> None:
        self.bytes_read = self.bytes_read + n
        self.touch()

    def record_write(self, n: int) -> None:
        self.bytes_written = self.bytes_written + n
        self.touch()


class ConnectionContext:
    __slots__ = (
        'sock', 'addr', 'state', 'read_buffer', 'write_buffer',
        'keep_alive', 'metrics', 'websocket_fragment_buffer', 'id'
    )

    _id_counter: int = 0

    def __init__(self, sock: socket.socket, addr: Tuple[str, int]):
        ConnectionContext._id_counter += 1
        self.id: int = ConnectionContext._id_counter
        self.sock: socket.socket = sock
        self.addr: Tuple[str, int] = addr
        self.state: ConnectionState = ConnectionState.READING_HTTP
        self.read_buffer: bytearray = bytearray()
        self.write_buffer: bytearray = bytearray()
        self.keep_alive: bool = True
        self.metrics: ConnectionMetrics = ConnectionMetrics()
        self.websocket_fragment_buffer: bytearray = bytearray()

    def feed_read(self, chunk: bytes) -> None:
        if not chunk:
            return
        self.read_buffer.extend(chunk)
        self.metrics.record_read(len(chunk))

    def queue_write(self, data: bytes) -> None:
        if not data:
            return
        self.write_buffer.extend(data)
        self.metrics.record_write(len(data))

    def read_view(self, start: int = 0, end: int = -1) -> memoryview:
        mv = memoryview(self.read_buffer)
        if end < 0:
            sub = mv[start:]
        else:
            sub = mv[start:end]
        mv.release()
        return sub

    def write_view(self) -> memoryview:
        return memoryview(self.write_buffer)

    def consume_read(self, n: int) -> bytes:
        if n <= 0:
            return b""
        data = bytes(self.read_buffer[:n])
        del self.read_buffer[:n]
        return data

    def consume_write(self, n: int) -> None:
        if n <= 0:
            return
        del self.write_buffer[:n]

    def can_flush(self) -> bool:
        return len(self.write_buffer) > 0

    def is_timed_out(self, idle_timeout: float) -> bool:
        return (time.monotonic() - self.metrics.last_active) > idle_timeout

    def transition_state(self, new_state: ConnectionState) -> None:
        logger.debug(
            f"Conn#{self.id} [{self.addr[0]}:{self.addr[1]}] "
            f"{self.state.name} -> {new_state.name}"
        )
        self.state = new_state
        self.metrics.touch()

    def close(self) -> None:
        if self.state == ConnectionState.CLOSED:
            return
        self.state = ConnectionState.CLOSED
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        finally:
            try:
                self.sock.close()
            except OSError:
                pass
        logger.debug(
            f"Conn#{self.id} closed | R:{self.metrics.bytes_read}B "
            f"W:{self.metrics.bytes_written}B Req:{self.metrics.requests_handled}"
        )

    def serialize_stats(self) -> Dict[str, Any]:
        now = time.monotonic()
        return {
            "id": self.id,
            "remote_address": f"{self.addr[0]}:{self.addr[1]}",
            "state": self.state.name,
            "uptime_seconds": round(now - self.metrics.connected_at, 2),
            "idle_seconds": round(now - self.metrics.last_active, 2),
            "bytes_read": self.metrics.bytes_read,
            "bytes_written": self.metrics.bytes_written,
            "requests_handled": self.metrics.requests_handled,
        }
