#!/usr/bin/env python3
"""MESAI: SON VARDIYA - Zero-dependency WebSocket Star-Topology Relay Server.

Supports:
- HTTP GET / health check (for Render / Railway / Fly.io)
- RFC 6455 WebSocket rooms with 6-char readable Room Codes (max 4 players)
- Binary packet forwarding matching Godot MultiplayerPeerExtension (<iBB + payload)
"""

import asyncio
import base64
import hashlib
import json
import os
import secrets
import signal
import struct
from dataclasses import dataclass, field
from typing import Dict, Optional, Tuple

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
MAX_PLAYERS_PER_ROOM = 4
MAX_PAYLOAD_BYTES = 2 * 1024 * 1024


@dataclass
class PeerConn:
    peer_id: int
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    closed: bool = False


@dataclass
class Room:
    code: str
    peers: Dict[int, PeerConn] = field(default_factory=dict)
    next_peer_id: int = 2
    refuse_new: bool = False


ROOMS: Dict[str, Room] = {}


def generate_room_code(requested: str = "") -> str:
    clean = "".join(ch for ch in requested.upper() if ch.isalnum())[:8]
    if len(clean) >= 3 and clean not in ROOMS:
        return clean
    for _ in range(64):
        code = "".join(secrets.choice(ALPHABET) for _ in range(6))
        if code not in ROOMS:
            return code
    return "".join(secrets.choice(ALPHABET) for _ in range(8))


def _unmask(mask: bytes, data: bytes) -> bytes:
    if not data:
        return b""
    m0, m1, m2, m3 = mask[0], mask[1], mask[2], mask[3]
    out = bytearray(data)
    for i in range(len(out)):
        r = i & 3
        if r == 0:
            out[i] ^= m0
        elif r == 1:
            out[i] ^= m1
        elif r == 2:
            out[i] ^= m2
        else:
            out[i] ^= m3
    return bytes(out)


async def send_ws_frame(conn: PeerConn, opcode: int, payload: bytes) -> bool:
    if conn.closed:
        return False
    n = len(payload)
    header = bytearray([0x80 | (opcode & 0x0F)])
    if n < 126:
        header.append(n)
    elif n <= 0xFFFF:
        header.append(126)
        header.extend(struct.pack("!H", n))
    else:
        header.append(127)
        header.extend(struct.pack("!Q", n))
    try:
        async with conn.lock:
            if conn.closed:
                return False
            conn.writer.write(bytes(header) + payload)
            await conn.writer.drain()
        return True
    except Exception:
        conn.closed = True
        return False


async def send_json(conn: PeerConn, obj: dict) -> bool:
    return await send_ws_frame(conn, 0x1, json.dumps(obj, separators=(",", ":")).encode("utf-8"))


async def read_ws_message(conn: PeerConn) -> Optional[Tuple[int, bytes]]:
    frag_opcode: Optional[int] = None
    chunks = bytearray()
    while True:
        try:
            hdr = await conn.reader.readexactly(2)
        except (asyncio.IncompleteReadError, ConnectionError, OSError):
            return None

        b1, b2 = hdr[0], hdr[1]
        fin = (b1 >> 7) & 1
        opcode = b1 & 0x0F
        masked = (b2 >> 7) & 1
        length = b2 & 0x7F

        try:
            if length == 126:
                length = struct.unpack("!H", await conn.reader.readexactly(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", await conn.reader.readexactly(8))[0]
            if length > MAX_PAYLOAD_BYTES:
                return None
            mask = await conn.reader.readexactly(4) if masked else b""
            payload = await conn.reader.readexactly(length) if length > 0 else b""
        except (asyncio.IncompleteReadError, ConnectionError, OSError):
            return None

        if masked:
            payload = _unmask(mask, payload)

        # Control frames
        if opcode == 0x8:  # CLOSE
            await send_ws_frame(conn, 0x8, b"")
            return None
        if opcode == 0x9:  # PING -> PONG
            await send_ws_frame(conn, 0xA, payload)
            continue
        if opcode == 0xA:  # PONG
            continue

        if opcode in (0x1, 0x2):
            if fin:
                return opcode, payload
            frag_opcode = opcode
            chunks.clear()
            chunks.extend(payload)
        elif opcode == 0x0 and frag_opcode is not None:
            chunks.extend(payload)
            if len(chunks) > MAX_PAYLOAD_BYTES:
                return None
            if fin:
                return frag_opcode, bytes(chunks)
        else:
            return None


async def close_conn(conn: PeerConn) -> None:
    if conn.closed:
        return
    conn.closed = True
    try:
        conn.writer.close()
        await conn.writer.wait_closed()
    except Exception:
        pass


async def _keepalive_loop(conn: PeerConn) -> None:
    try:
        while not conn.closed:
            await asyncio.sleep(25.0)
            if conn.closed:
                break
            await send_ws_frame(conn, 0x9, b"hb")
    except asyncio.CancelledError:
        pass


async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        raw_head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=10.0)
    except Exception:
        writer.close()
        return

    lines = raw_head.decode("utf-8", errors="ignore").split("\r\n")
    req_line = lines[0] if lines else ""
    req_method = req_line.split(" ", 1)[0].upper() if req_line else "GET"
    headers: Dict[str, str] = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            headers[k.strip().lower()] = v.strip()

    ws_key = headers.get("sec-websocket-key", "")
    if headers.get("upgrade", "").lower() != "websocket" or not ws_key:
        body = json.dumps({"status": "ok", "service": "mesai-relay", "rooms": len(ROOMS)}).encode("utf-8")
        resp_head = (
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: application/json\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Connection: close\r\n\r\n"
        ).encode("utf-8")
        resp = resp_head if req_method == "HEAD" else (resp_head + body)
        try:
            writer.write(resp)
            await writer.drain()
        except Exception:
            pass
        writer.close()
        return

    accept = base64.b64encode(hashlib.sha1((ws_key + WS_GUID).encode("utf-8")).digest()).decode("ascii")
    handshake = (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
    ).encode("utf-8")
    try:
        writer.write(handshake)
        await writer.drain()
    except Exception:
        writer.close()
        return

    conn = PeerConn(peer_id=0, reader=reader, writer=writer)
    room: Optional[Room] = None
    ping_task: Optional[asyncio.Task] = None

    try:
        first = await asyncio.wait_for(read_ws_message(conn), timeout=12.0)
        if first is None or first[0] != 0x1:
            await close_conn(conn)
            return

        try:
            hello = json.loads(first[1].decode("utf-8"))
        except Exception:
            await send_json(conn, {"t": "err", "msg": "Geçersiz oda paketi"})
            await close_conn(conn)
            return

        role = str(hello.get("t", ""))
        req_code = str(hello.get("code", "")).strip().upper()

        if role == "host":
            code = generate_room_code(req_code)
            room = Room(code=code)
            conn.peer_id = 1
            room.peers[1] = conn
            ROOMS[code] = room
            await send_json(conn, {"t": "hosted", "code": code, "id": 1})
        elif role == "join":
            room = ROOMS.get(req_code)
            if room is None or 1 not in room.peers:
                await send_json(conn, {"t": "err", "msg": f"Oda bulunamadı: {req_code}"})
                await close_conn(conn)
                return
            if room.refuse_new:
                await send_json(conn, {"t": "err", "msg": "Oda yeni katılımlara kapalı"})
                await close_conn(conn)
                return
            if len(room.peers) >= MAX_PLAYERS_PER_ROOM:
                await send_json(conn, {"t": "err", "msg": "Oda dolu (Maks 4 kişi)"})
                await close_conn(conn)
                return

            pid = room.next_peer_id
            room.next_peer_id += 1
            conn.peer_id = pid
            room.peers[pid] = conn
            await send_json(conn, {"t": "joined", "code": room.code, "id": pid})
            host_conn = room.peers.get(1)
            if host_conn:
                await send_json(host_conn, {"t": "peer_join", "id": pid})
        else:
            await send_json(conn, {"t": "err", "msg": "Bilinmeyen rol"})
            await close_conn(conn)
            return

        ping_task = asyncio.create_task(_keepalive_loop(conn))

        # Main message loop
        while True:
            msg = await read_ws_message(conn)
            if msg is None:
                break
            opcode, data = msg
            if opcode == 0x1:
                try:
                    ctrl = json.loads(data.decode("utf-8"))
                except Exception:
                    continue
                if conn.peer_id == 1:
                    ct = str(ctrl.get("t", ""))
                    if ct == "refuse":
                        room.refuse_new = bool(ctrl.get("v", False))
                    elif ct == "kick":
                        kick_id = int(ctrl.get("peer", 0))
                        target_c = room.peers.get(kick_id)
                        if target_c and kick_id != 1:
                            await close_conn(target_c)
            elif opcode == 0x2:
                if len(data) < 6:
                    continue
                target_peer, ch, mode = struct.unpack_from("<iBB", data, 0)
                out_frame = struct.pack("<iBB", conn.peer_id, ch, mode) + data[6:]

                if conn.peer_id != 1:
                    host_conn = room.peers.get(1)
                    if host_conn:
                        await send_ws_frame(host_conn, 0x2, out_frame)
                else:
                    if target_peer == 0:
                        targets = [p for pid, p in list(room.peers.items()) if pid != 1]
                    elif target_peer > 0:
                        c = room.peers.get(target_peer)
                        targets = [c] if c else []
                    else:
                        excl = abs(target_peer)
                        targets = [p for pid, p in list(room.peers.items()) if pid != 1 and pid != excl]
                    for t_conn in targets:
                        await send_ws_frame(t_conn, 0x2, out_frame)
    finally:
        if ping_task is not None:
            ping_task.cancel()
        await close_conn(conn)
        if room is not None:
            if conn.peer_id == 1:
                ROOMS.pop(room.code, None)
                for pid, other in list(room.peers.items()):
                    if pid != 1:
                        await send_json(other, {"t": "peer_leave", "id": 1})
                        await close_conn(other)
                room.peers.clear()
            else:
                if room.peers.get(conn.peer_id) is conn:
                    room.peers.pop(conn.peer_id, None)
                    host_conn = room.peers.get(1)
                    if host_conn:
                        await send_json(host_conn, {"t": "peer_leave", "id": conn.peer_id})


async def main() -> None:
    port = int(os.environ.get("PORT", "8765"))
    server = await asyncio.start_server(handle_client, "0.0.0.0", port)
    print(f"MESAI RELAY LISTENING ON 0.0.0.0:{port}", flush=True)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                loop.add_signal_handler(sig, stop_event.set)
            except NotImplementedError:
                pass

    async with server:
        try:
            await stop_event.wait()
        except asyncio.CancelledError:
            pass


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
