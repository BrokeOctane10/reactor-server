import urllib.parse
from typing import Dict, Tuple, Optional, List


class HTTPRequest:
    __slots__ = ('method', 'path', 'query_params', 'version', 'headers', 'body', 'raw_path')

    def __init__(self, method: str, raw_path: str, version: str, headers: Dict[str, str], body: bytes):
        self.method: str = method
        self.raw_path: str = raw_path
        parsed_url = urllib.parse.urlparse(raw_path)
        self.path: str = parsed_url.path or "/"
        self.query_params: Dict[str, List[str]] = urllib.parse.parse_qs(parsed_url.query)
        self.version: str = version
        self.headers: Dict[str, str] = headers
        self.body: bytes = body

    def get_header(self, name: str, default: str = "") -> str:
        return self.headers.get(name.lower(), default)


class HTTPParser:
    MAX_HEADER_SIZE: int = 65536
    MAX_BODY_SIZE: int = 10485760

    @staticmethod
    def parse_request(buffer: bytearray) -> Optional[Tuple[HTTPRequest, int]]:
        header_end = buffer.find(b'\r\n\r\n')
        if header_end == -1:
            if len(buffer) > HTTPParser.MAX_HEADER_SIZE:
                raise ValueError("HTTP header block exceeded maximum allowed size")
            return None

        if header_end > HTTPParser.MAX_HEADER_SIZE:
            raise ValueError("HTTP header block exceeded maximum allowed size")

        mv = memoryview(buffer)
        try:
            header_slice = mv[:header_end]
            try:
                header_bytes = bytes(header_slice)
            finally:
                header_slice.release()

            try:
                header_text = header_bytes.decode('iso-8859-1')
            except UnicodeDecodeError as exc:
                raise ValueError(f"Malformed HTTP header encoding: {exc}") from exc

            lines = header_text.split('\r\n')
            if not lines or not lines[0]:
                raise ValueError("Empty HTTP request line received")

            request_line = lines[0].split()
            if len(request_line) < 3:
                raise ValueError(f"Malformed HTTP request line: {lines[0]}")

            method, raw_path, version = request_line[0].upper(), request_line[1], request_line[2]

            headers: Dict[str, str] = {}
            for line in lines[1:]:
                if not line.strip():
                    continue
                if ':' not in line:
                    raise ValueError(f"Invalid header syntax: {line}")
                key, val = line.split(':', 1)
                headers[key.strip().lower()] = val.strip()

            content_length_str = headers.get('content-length')
            transfer_encoding = headers.get('transfer-encoding', '').lower()

            body = b""
            total_consumed = header_end + 4

            if 'chunked' in transfer_encoding:
                chunk_result = HTTPParser._parse_chunked_body(buffer, mv, total_consumed)
                if chunk_result is None:
                    return None
                body, total_consumed = chunk_result
            elif content_length_str:
                try:
                    content_length = int(content_length_str)
                except ValueError as exc:
                    raise ValueError(f"Invalid Content-Length header value: {content_length_str}") from exc

                if content_length < 0 or content_length > HTTPParser.MAX_BODY_SIZE:
                    raise ValueError(f"Request body size {content_length} out of bounds")

                total_len = total_consumed + content_length
                if len(buffer) < total_len:
                    return None

                body_slice = mv[total_consumed:total_len]
                try:
                    body = bytes(body_slice)
                finally:
                    body_slice.release()
                total_consumed = total_len
        finally:
            mv.release()

        del buffer[:total_consumed]
        req = HTTPRequest(method, raw_path, version, headers, body)
        return req, total_consumed

    @staticmethod
    def _parse_chunked_body(buffer: bytearray, view: memoryview, start_offset: int) -> Optional[Tuple[bytes, int]]:
        current_offset = start_offset
        decoded_body = bytearray()

        while True:
            line_end = buffer.find(b'\r\n', current_offset)
            if line_end == -1:
                return None

            size_slice = view[current_offset:line_end]
            try:
                chunk_size_line = bytes(size_slice).strip()
            finally:
                size_slice.release()
            current_offset = line_end + 2

            if not chunk_size_line:
                continue

            try:
                chunk_size = int(chunk_size_line.split(b';')[0], 16)
            except ValueError as exc:
                raise ValueError(f"Invalid chunk size specifier: {chunk_size_line!r}") from exc

            if chunk_size == 0:
                if len(buffer) < current_offset + 2:
                    return None
                trailer_slice = view[current_offset:current_offset + 2]
                try:
                    trailer = bytes(trailer_slice)
                finally:
                    trailer_slice.release()
                if trailer != b'\r\n':
                    raise ValueError("Malformed chunked transfer trailer termination")
                current_offset += 2
                return bytes(decoded_body), current_offset

            if len(buffer) < current_offset + chunk_size + 2:
                return None

            data_slice = view[current_offset:current_offset + chunk_size]
            try:
                decoded_body.extend(data_slice)
            finally:
                data_slice.release()
            current_offset += chunk_size

            delim_slice = view[current_offset:current_offset + 2]
            try:
                delim = bytes(delim_slice)
            finally:
                delim_slice.release()
            if delim != b'\r\n':
                raise ValueError("Missing chunk CRLF delimiter")
            current_offset += 2

    @staticmethod
    def encode_response(status_code: int, status_text: str, headers: Dict[str, str], body: bytes = b"") -> bytes:
        out_headers = dict(headers)
        lower_keys = {k.lower() for k in out_headers}
        if 'content-length' not in lower_keys:
            out_headers['Content-Length'] = str(len(body))
        if 'server' not in lower_keys:
            out_headers['Server'] = 'ReactorServer/2.1.0'

        response_lines = [f"HTTP/1.1 {status_code} {status_text}"]
        for k, v in out_headers.items():
            response_lines.append(f"{k}: {v}")

        header_blob = "\r\n".join(response_lines) + "\r\n\r\n"
        return header_blob.encode('iso-8859-1') + body

    @staticmethod
    def encode_chunked_response_chunk(data: bytes) -> bytes:
        if not data:
            return b"0\r\n\r\n"
        chunk_header = f"{len(data):X}\r\n".encode('ascii')
        return chunk_header + data + b"\r\n"
