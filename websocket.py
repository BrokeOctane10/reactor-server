import hashlib
import base64
import struct
import logging
from typing import Tuple, Optional, List

logger = logging.getLogger("reactor_server.websocket")

WEBSOCKET_GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


class WebSocketOpcode:
    CONTINUATION = 0x0
    TEXT         = 0x1
    BINARY       = 0x2
    CLOSE        = 0x8
    PING         = 0x9
    PONG         = 0xA


class WebSocketFrame:
    __slots__ = ('fin', 'rsv1', 'rsv2', 'rsv3', 'opcode', 'payload')

    def __init__(
        self,
        fin: bool,
        opcode: int,
        payload: bytes,
        rsv1: bool = False,
        rsv2: bool = False,
        rsv3: bool = False,
    ):
        self.fin: bool = fin
        self.rsv1: bool = rsv1
        self.rsv2: bool = rsv2
        self.rsv3: bool = rsv3
        self.opcode: int = opcode
        self.payload: bytes = payload


class WebSocketProtocol:
    MAX_FRAME_SIZE: int = 33554432

    @staticmethod
    def compute_accept_key(sec_websocket_key: str) -> str:
        if not sec_websocket_key:
            return ""
        digest = hashlib.sha1(sec_websocket_key.strip().encode('utf-8') + WEBSOCKET_GUID).digest()
        return base64.b64encode(digest).decode('utf-8')

    @staticmethod
    def _xor_unmask_bytes(raw_view: memoryview, masking_key: bytes, length: int, logs: List[str]) -> bytes:
        unmasked = bytearray(length)
        key_len = len(masking_key)
        logs.append("[WS-XOR] Unmask formula: unmasked[i] = raw[i] ^ mask_key[i % 4]")
        for i in range(length):
            orig_b = raw_view[i]
            mask_b = masking_key[i % key_len]
            res_b = orig_b ^ mask_b
            unmasked[i] = res_b
            if i < 12:
                ch = chr(res_b) if 32 <= res_b < 127 else '.'
                logs.append(
                    f"   i={i:02d} (key[{i % 4}]): 0x{orig_b:02X} ^ 0x{mask_b:02X} -> 0x{res_b:02X} '{ch}'"
                )
        if length > 12:
            logs.append(f"   ... ({length - 12} additional bytes XOR-unmasked) ...")
        result = bytes(unmasked)
        logs.append(f"[WS-XOR] Decoded UTF-8 string: {result.decode('utf-8', errors='replace')!r}")
        return result

    @staticmethod
    def parse_frame_with_logs(buffer: bytearray) -> Optional[Tuple[WebSocketFrame, int, List[str]]]:
        logs: List[str] = []
        buf_len = len(buffer)
        if buf_len < 2:
            return None

        view = memoryview(buffer)
        try:
            b0, b1 = view[0], view[1]
            fin = bool(b0 & 0x80)
            rsv1 = bool(b0 & 0x40)
            rsv2 = bool(b0 & 0x20)
            rsv3 = bool(b0 & 0x10)
            opcode = b0 & 0x0F
            masked = bool(b1 & 0x80)
            len_bits = b1 & 0x7F

            logs.append(f"[WS-HDR] Byte0=0x{b0:02X} (FIN={int(fin)}, RSV={int(rsv1)}{int(rsv2)}{int(rsv3)}, Opcode=0x{opcode:X})")
            logs.append(f"[WS-HDR] Byte1=0x{b1:02X} (MASK={int(masked)}, LenField={len_bits})")

            offset = 2
            if len_bits == 126:
                if buf_len < offset + 2:
                    return None
                ext16 = view[offset:offset + 2]
                try:
                    payload_len = struct.unpack('!H', ext16)[0]
                finally:
                    ext16.release()
                logs.append(f"[WS-LEN] 16-bit network-order length: {payload_len} bytes")
                offset += 2
            elif len_bits == 127:
                if buf_len < offset + 8:
                    return None
                ext64 = view[offset:offset + 8]
                try:
                    payload_len = struct.unpack('!Q', ext64)[0]
                finally:
                    ext64.release()
                logs.append(f"[WS-LEN] 64-bit network-order length: {payload_len} bytes")
                offset += 8
            else:
                payload_len = len_bits
                logs.append(f"[WS-LEN] Direct 7-bit length: {payload_len} bytes")

            if payload_len > WebSocketProtocol.MAX_FRAME_SIZE:
                raise ValueError(f"WebSocket payload length {payload_len} exceeds max {WebSocketProtocol.MAX_FRAME_SIZE}")

            masking_key: Optional[bytes] = None
            if masked:
                if buf_len < offset + 4:
                    return None
                key_slice = view[offset:offset + 4]
                try:
                    masking_key = bytes(key_slice)
                finally:
                    key_slice.release()
                logs.append(
                    f"[WS-MASK] Key bytes: [{masking_key[0]:02X} {masking_key[1]:02X} "
                    f"{masking_key[2]:02X} {masking_key[3]:02X}]"
                )
                offset += 4

            total_frame_len = offset + payload_len
            if buf_len < total_frame_len:
                return None

            raw_view = view[offset:total_frame_len]
            try:
                logs.append(f"[WS-WIRE] Masked payload ({payload_len}B): {bytes(raw_view).hex(' ')}")
                if masked and masking_key is not None:
                    payload = WebSocketProtocol._xor_unmask_bytes(raw_view, masking_key, payload_len, logs)
                else:
                    payload = bytes(raw_view)
                    logs.append("[WS-RAW] Frame unmasked; payload copied directly.")
            finally:
                raw_view.release()
        finally:
            view.release()

        del buffer[:total_frame_len]
        frame = WebSocketFrame(fin=fin, opcode=opcode, payload=payload, rsv1=rsv1, rsv2=rsv2, rsv3=rsv3)
        return frame, total_frame_len, logs

    @staticmethod
    def encode_frame(payload: bytes, opcode: int = WebSocketOpcode.TEXT, fin: bool = True) -> bytes:
        frame = bytearray()
        b0 = (0x80 if fin else 0x00) | (opcode & 0x0F)
        frame.append(b0)

        length = len(payload)
        if length <= 125:
            frame.append(length)
        elif length <= 65535:
            frame.append(126)
            frame.extend(struct.pack('!H', length))
        else:
            frame.append(127)
            frame.extend(struct.pack('!Q', length))

        frame.extend(payload)
        return bytes(frame)

    @staticmethod
    def encode_ping(data: bytes = b"") -> bytes:
        return WebSocketProtocol.encode_frame(data, opcode=WebSocketOpcode.PING, fin=True)

    @staticmethod
    def encode_pong(data: bytes = b"") -> bytes:
        return WebSocketProtocol.encode_frame(data, opcode=WebSocketOpcode.PONG, fin=True)

    @staticmethod
    def encode_close(status_code: int = 1000, reason: str = "") -> bytes:
        payload = struct.pack('!H', status_code) + reason.encode('utf-8')
        return WebSocketProtocol.encode_frame(payload, opcode=WebSocketOpcode.CLOSE, fin=True)
