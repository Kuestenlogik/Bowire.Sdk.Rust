#!/usr/bin/env python3
"""Drives one WebSocket conversation for scripts/e2e.sh, standard library only.

    ws-channel.py <ws-url> <first-message> [<message>...]

Sends the first message, waits for the server's first reply, and sends the
rest only if that reply is an `opened` (a channel that failed to open answers
with its status instead). Then reads until the server closes. Every text
message the server sent is printed as one compact JSON line, and the close code
as a last line `{"closeCode": n}`; the caller asserts on them with jq.

Bowire's channel (bowire.invoke.v1 Invoke/Channel) has no transcoded HTTP form
curl could drive, and Python is already a dependency of the e2e script, so a
small client here needs nothing installed. It speaks just enough RFC 6455 for
that: no extensions, no TLS.
"""

import base64
import hashlib
import json
import os
import socket
import struct
import sys
from urllib.parse import urlsplit

GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
TEXT, BINARY, CLOSE, PING, PONG, CONTINUATION = 0x1, 0x2, 0x8, 0x9, 0xA, 0x0
# A guard against a hung host, not a wait: every read returns on a frame.
TIMEOUT_SECONDS = 60


def connect(url):
    parts = urlsplit(url)
    if parts.scheme != "ws":
        sys.exit(f"only ws:// URLs, not {url}")
    host, port = parts.hostname, parts.port or 80
    path = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
    sock = socket.create_connection((host, port), timeout=TIMEOUT_SECONDS)
    key = base64.b64encode(os.urandom(16))
    sock.sendall(
        b"GET " + path.encode() + b" HTTP/1.1\r\n"
        b"Host: " + f"{host}:{port}".encode() + b"\r\n"
        b"Upgrade: websocket\r\nConnection: Upgrade\r\n"
        b"Sec-WebSocket-Key: " + key + b"\r\n"
        b"Sec-WebSocket-Version: 13\r\n\r\n"
    )
    reader = sock.makefile("rb")
    status = reader.readline().decode("latin-1").strip()
    headers = {}
    while (line := reader.readline().decode("latin-1").strip()):
        name, _, value = line.partition(":")
        headers[name.strip().lower()] = value.strip()
    if not status.startswith("HTTP/1.1 101"):
        sys.exit(f"no WebSocket upgrade: {status}")
    accept = base64.b64encode(hashlib.sha1(key + GUID).digest()).decode()
    if headers.get("sec-websocket-accept") != accept:
        sys.exit("the server's Sec-WebSocket-Accept does not match the key")
    return sock, reader


def send_frame(sock, opcode, payload):
    # A client masks every frame (RFC 6455 5.3).
    header = bytes([0x80 | opcode])
    length = len(payload)
    if length < 126:
        header += bytes([0x80 | length])
    elif length < 1 << 16:
        header += bytes([0x80 | 126]) + struct.pack("!H", length)
    else:
        header += bytes([0x80 | 127]) + struct.pack("!Q", length)
    mask = os.urandom(4)
    sock.sendall(header + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(payload)))


def read_exact(reader, n):
    data = reader.read(n)
    if len(data) != n:
        sys.exit("the connection ended without a close frame")
    return data


def read_frame(reader):
    first, second = read_exact(reader, 2)
    opcode, length = first & 0x0F, second & 0x7F
    if length == 126:
        length = struct.unpack("!H", read_exact(reader, 2))[0]
    elif length == 127:
        length = struct.unpack("!Q", read_exact(reader, 8))[0]
    mask = read_exact(reader, 4) if second & 0x80 else None
    payload = read_exact(reader, length)
    if mask:
        payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    return bool(first & 0x80), opcode, payload


def read_message(sock, reader):
    """The next text message as parsed JSON, or ("close", code)."""
    parts, kind = [], None
    while True:
        fin, opcode, payload = read_frame(reader)
        if opcode == PING:
            send_frame(sock, PONG, payload)
            continue
        if opcode == PONG:
            continue
        if opcode == CLOSE:
            code = struct.unpack("!H", payload[:2])[0] if len(payload) >= 2 else 1005
            return "close", code
        if opcode != CONTINUATION:
            kind = opcode
        parts.append(payload)
        if fin:
            if kind != TEXT:
                sys.exit(f"expected a text message, got opcode {kind}")
            return "text", json.loads(b"".join(parts).decode("utf-8"))


def main():
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    url, first, rest = sys.argv[1], sys.argv[2], sys.argv[3:]
    sock, reader = connect(url)
    send_frame(sock, TEXT, first.encode("utf-8"))
    replies = 0
    while True:
        kind, value = read_message(sock, reader)
        if kind == "close":
            print(json.dumps({"closeCode": value}), flush=True)
            # Answer the close; the server ends the connection after it.
            send_frame(sock, CLOSE, struct.pack("!H", value) if value != 1005 else b"")
            sock.close()
            return
        print(json.dumps(value, separators=(",", ":")), flush=True)
        replies += 1
        if replies == 1 and "opened" in value:
            for message in rest:
                send_frame(sock, TEXT, message.encode("utf-8"))


if __name__ == "__main__":
    main()
