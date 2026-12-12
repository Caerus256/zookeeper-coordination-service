"""Bounded, language-neutral JSON-lines framing. Bytes use Base64."""
import json
import socket

LIMIT = 8 << 20


def receive(reader):
    line = reader.readline(LIMIT + 1)
    if not line:
        raise EOFError
    if len(line) > LIMIT or not line.endswith(b"\n"):
        raise ValueError("oversized or incomplete protocol frame")
    frame = json.loads(line)
    if not isinstance(frame, dict):
        raise ValueError("expected a JSON object")
    return frame


def send(sock, frame):
    data = json.dumps(frame, ensure_ascii=True, separators=(",", ":")).encode() + b"\n"
    if len(data) > LIMIT:
        raise ValueError("oversized protocol frame")
    sock.sendall(data)


def exchange(addr, req, timeout=1.0):
    with socket.create_connection(addr, timeout=timeout) as sock, sock.makefile("rb") as reader:
        send(sock, req)
        return receive(reader)

