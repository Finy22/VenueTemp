"""
Room Display Server
-------------------
Requires one dependency:  pip install websockets

Run with:  python server.py
"""

import asyncio
import json
import os
import uuid
import time
import mimetypes
from pathlib import Path
from http import HTTPStatus

import websockets
from websockets.asyncio.server import serve

# ── Config ────────────────────────────────────────────────────────────────────

PORT   = int(os.environ.get("PORT", 3000))
PUBLIC = Path(__file__).parent / "public"

ROOMS = {
    "post-16": {"name": "Post-16", "session": None},
    "vr-room": {"name": "VR Room", "session": None},
    "ap-room": {"name": "AP Room", "session": None},
}

def default_session():
    return {
        "type":       "group",
        "startH":     9,  "startM": 0,
        "endH":       11, "endM":   0,
        "mentors":    "",
        "notes":      "",
        "nowPlaying": "",
    }

for room in ROOMS.values():
    room["session"] = default_session()

# { client_id: { ws, roomId, connectedAt, lastSeen, isAdmin } }
clients: dict = {}

# ── Helpers ───────────────────────────────────────────────────────────────────

def build_admin_state() -> dict:
    display_list = [
        {
            "id":          cid,
            "roomId":      c["roomId"],
            "connectedAt": c["connectedAt"],
            "lastSeen":    c["lastSeen"],
        }
        for cid, c in clients.items()
        if not c["isAdmin"]
    ]
    rooms = [
        {"id": rid, "name": r["name"], "session": r["session"]}
        for rid, r in ROOMS.items()
    ]
    return {"displays": display_list, "rooms": rooms}


async def send_json(ws, payload: dict):
    try:
        await ws.send(json.dumps(payload))
    except Exception:
        pass


async def send_snapshot(client_id: str):
    client = clients.get(client_id)
    if not client:
        return
    room_id = client["roomId"]
    session = ROOMS[room_id]["session"] if room_id and room_id in ROOMS else None
    await send_json(client["ws"], {
        "type":     "snapshot",
        "clientId": client_id,
        "roomId":   room_id,
        "session":  session,
    })


async def broadcast_to_room(room_id: str):
    room = ROOMS.get(room_id)
    if not room:
        return
    payload = json.dumps({
        "type":    "session_update",
        "roomId":  room_id,
        "session": room["session"],
    })
    for client in clients.values():
        if client["roomId"] == room_id and not client["isAdmin"]:
            try:
                await client["ws"].send(payload)
            except Exception:
                pass


async def broadcast_admin_state():
    state   = build_admin_state()
    payload = json.dumps({"type": "admin_state", **state})
    for client in clients.values():
        if client["isAdmin"]:
            try:
                await client["ws"].send(payload)
            except Exception:
                pass

# ── WebSocket handler ─────────────────────────────────────────────────────────

async def ws_handler(ws):
    client_id = str(uuid.uuid4())
    clients[client_id] = {
        "ws":          ws,
        "roomId":      None,
        "connectedAt": time.time(),
        "lastSeen":    time.time(),
        "isAdmin":     False,
    }

    try:
        async for raw in ws:
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                continue

            clients[client_id]["lastSeen"] = time.time()
            msg_type = msg.get("type")

            if msg_type == "display_hello":
                clients[client_id]["isAdmin"] = False
                await send_snapshot(client_id)
                await broadcast_admin_state()

            elif msg_type == "admin_hello":
                clients[client_id]["isAdmin"] = True
                await send_json(ws, {"type": "admin_state", **build_admin_state()})

            elif msg_type == "assign_room":
                display_id = msg.get("displayId")
                room_id    = msg.get("roomId")
                if display_id in clients and (room_id is None or room_id in ROOMS):
                    clients[display_id]["roomId"] = room_id
                    await send_snapshot(display_id)
                    await broadcast_admin_state()

            elif msg_type == "update_session":
                room_id = msg.get("roomId")
                session = msg.get("session", {})
                if room_id in ROOMS:
                    ROOMS[room_id]["session"].update(session)
                    await broadcast_to_room(room_id)
                    await broadcast_admin_state()

    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        clients.pop(client_id, None)
        await broadcast_admin_state()

# ── HTTP handler (serves /public static files + /api/rooms) ──────────────────

async def http_handler(connection, request):
    path = request.path.split("?")[0]

    if path == "/api/rooms":
        body     = json.dumps(build_admin_state())
        response = connection.respond(HTTPStatus.OK, body)
        response.headers["Content-Type"] = "application/json"
        return response

    if path == "/" or path == "":
        path = "/admin.html"

    file_path = PUBLIC / path.lstrip("/")

    try:
        file_path.relative_to(PUBLIC)
    except ValueError:
        return connection.respond(HTTPStatus.FORBIDDEN, "Forbidden")

    if not file_path.exists() or not file_path.is_file():
        return connection.respond(HTTPStatus.NOT_FOUND, "Not found")

    mime, _ = mimetypes.guess_type(str(file_path))

    if mime and not mime.startswith("text/") and mime != "application/json":
        from websockets.http11 import Response
        raw  = file_path.read_bytes()
        hdrs = [
            ("Content-Type",   mime),
            ("Content-Length", str(len(raw))),
        ]
        return Response(HTTPStatus.OK, "OK", hdrs, raw)

    body     = file_path.read_text(encoding="utf-8")
    response = connection.respond(HTTPStatus.OK, body)
    response.headers["Content-Type"] = (mime or "text/plain") + "; charset=utf-8"
    return response

# ── Keep-alive (prevents Cloudflare dropping idle connections after 100s) ─────

async def keepalive():
    while True:
        await asyncio.sleep(30)
        for client in list(clients.values()):
            try:
                await client["ws"].ping()
            except Exception:
                pass

# ── Entry point ───────────────────────────────────────────────────────────────

async def main():
    print(f"Room Display server running on http://localhost:{PORT}")
    print(f"Admin panel: http://localhost:{PORT}/admin.html")
    async with serve(ws_handler, "0.0.0.0", PORT, process_request=http_handler):
        asyncio.create_task(keepalive())
        await asyncio.get_running_loop().create_future()

if __name__ == "__main__":
    asyncio.run(main())
