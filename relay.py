#!/usr/bin/env python3
"""
OG Utils relay server. Lets players who run OG Utils see each other's cosmetics and emotes.

  pip install websockets
  python3 relay.py --port 8765

Host one copy and put its wss:// address in ogutils-relay.txt inside the mod. Players only see each other when they are in the
same "room", which the mod fills with the server address they are playing on.

The relay forwards cosmetic ids, emote names and the MP3s players choose to play (kept in memory only by clients). It never sees chat, coordinates or inventories.
Every player is verified with Mojang before joining.
"""
import argparse, asyncio, hashlib, json, os, re, secrets, time, urllib.parse, urllib.request

try:
    import websockets
except ImportError:
    raise SystemExit('Install the dependency first:  pip install websockets')

UUID_RE = re.compile(r'^[0-9a-fA-F-]{32,36}$')
ID_RE = re.compile(r'^[a-z0-9_]{0,40}$')
EMOTE_RE = re.compile(r'^[A-Z0-9_]{0,24}$')
HASH_RE = re.compile(r'^[0-9a-f]{40}$')
SOUND_BYTES_PER_MINUTE = 8_000_000
NPC_RE = re.compile(r'^-?[0-9]{1,10}$')
MAX_ROOM = 64
MAX_PER_ROOM = 500
NAME_RE = re.compile(r'^[A-Za-z0-9_]{1,16}$')


def mojang_uuid(name, server_id):
    """The UUID Mojang says just logged in with this name and id, or None."""
    query = urllib.parse.urlencode({'username': name, 'serverId': server_id})
    try:
        with urllib.request.urlopen('https://sessionserver.mojang.com/session/minecraft/hasJoined?' + query, timeout=8) as r:
            return json.load(r)['id'] if r.status == 200 else None
    except Exception:
        return None
BURST = 60          # messages a client may send at once
REFILL = 20.0       # then this many per second

rooms = {}  # room -> {websocket: info}


class Info:
    __slots__ = ('uuid', 'room', 'state', 'emote', 'tokens', 'last', 'bytes', 'since', 'npcs')

    def __init__(self):
        self.uuid = None
        self.room = None
        self.state = {'wings': '', 'hat': ''}
        self.emote = ''
        self.tokens = float(BURST)
        self.last = time.monotonic()
        self.bytes = 0
        self.npcs = {}
        self.since = self.last


async def send(ws, obj):
    try:
        await ws.send(json.dumps(obj, separators=(',', ':')))
    except Exception:
        pass


async def broadcast(room, sender, obj):
    for ws in list(rooms.get(room, {})):
        if ws is not sender:
            await send(ws, obj)


async def handler(ws, args):
    info = Info()
    challenge = secrets.token_hex(16)
    try:
        await send(ws, {'t': 'challenge', 'c': challenge})
        async for raw in ws:
            now = time.monotonic()
            info.tokens = min(float(BURST), info.tokens + (now - info.last) * REFILL)
            info.last = now
            if info.tokens < 1.0:
                continue  # sending too fast, drop it
            info.tokens -= 1.0
            try:
                msg = json.loads(raw)
                if not isinstance(msg, dict):
                    continue
            except ValueError:
                continue
            kind = msg.get('t')
            if len(raw) > 2048 and kind not in ('sfx_data', 'npc'):
                continue

            if kind == 'hello' and info.uuid is None:
                uuid = str(msg.get('uuid', ''))
                room = str(msg.get('room', ''))[:MAX_ROOM].lower()
                if not UUID_RE.match(uuid) or not room:
                    await ws.close(4002, 'bad hello')
                    return
                if not args.offline:
                    name, nonce = str(msg.get('name', '')), str(msg.get('nonce', ''))[:64]
                    server_id = hashlib.sha1(f'ogutils-relay:{challenge}:{nonce}'.encode()).hexdigest()
                    real = await asyncio.to_thread(mojang_uuid, name, server_id) if NAME_RE.match(name) else None
                    if real != uuid.replace('-', '').lower():
                        await ws.close(4001, 'login not verified')
                        return
                members = rooms.setdefault(room, {})
                if len(members) >= MAX_PER_ROOM:
                    await ws.close(4003, 'room full')
                    return
                for other, oinfo in list(members.items()):  # same player reconnecting replaces the old connection
                    if oinfo.uuid == uuid:
                        members.pop(other, None)
                        await other.close(4004, 'replaced')
                info.uuid, info.room = uuid.lower(), room
                members[ws] = info
                await send(ws, {'t': 'welcome'})
                # tell the newcomer about everyone already here
                for other, oinfo in members.items():
                    if other is ws:
                        continue
                    await send(ws, {'t': 'state', 'uuid': oinfo.uuid, **oinfo.state})
                    if oinfo.emote:
                        await send(ws, {'t': 'emote', 'uuid': oinfo.uuid, 'e': oinfo.emote})
                    for npc in list(oinfo.npcs.values()):
                        await send(ws, npc)
                continue

            if info.uuid is None:
                continue  # must say hello first

            if kind == 'state':
                wings, hat = str(msg.get('wings', '')), str(msg.get('hat', ''))
                if not (ID_RE.match(wings) and ID_RE.match(hat)):
                    continue
                info.state = {'wings': wings, 'hat': hat}
                await broadcast(info.room, ws, {'t': 'state', 'uuid': info.uuid, **info.state})
            elif kind == 'emote':
                e = str(msg.get('e', ''))
                if not EMOTE_RE.match(e):
                    continue
                info.emote = e
                await broadcast(info.room, ws, {'t': 'emote', 'uuid': info.uuid, 'e': e})
            elif kind in ('npc', 'npc_emote', 'npc_del'):
                n = str(msg.get('n', ''))
                if not NPC_RE.match(n):
                    continue
                out = {'t': kind, 'uuid': info.uuid, 'n': n}
                e = str(msg.get('e', ''))
                if not EMOTE_RE.match(e):
                    continue
                if kind == 'npc':
                    if n not in info.npcs and len(info.npcs) >= 20:
                        continue
                    for k, limit in (('name', 16), ('skin', 44000), ('dim', 100), ('x', 32), ('y', 32), ('z', 32), ('yaw', 32)):
                        out[k] = str(msg.get(k, ''))[:limit]
                    out['e'] = e
                    info.npcs[n] = out
                elif kind == 'npc_emote':
                    out['e'] = e
                    if n in info.npcs:
                        info.npcs[n]['e'] = e
                else:
                    info.npcs.pop(n, None)
                await broadcast(info.room, ws, out)
            elif kind in ('sfx_play', 'sfx_stop', 'sfx_need', 'sfx_data'):
                sid = str(msg.get('id', ''))
                if kind != 'sfx_stop' and not HASH_RE.match(sid):
                    continue
                out = {'t': kind, 'uuid': info.uuid, 'id': sid}
                if kind == 'sfx_data':
                    if now - info.since > 60:
                        info.since, info.bytes = now, 0
                    info.bytes += len(raw)
                    if info.bytes > SOUND_BYTES_PER_MINUTE:
                        continue
                    out.update({k: str(msg.get(k, '')) for k in ('i', 'n', 'd')})
                await broadcast(info.room, ws, out)
            # 'ping' and anything else is ignored; receiving it keeps the connection alive
    except websockets.ConnectionClosed:
        pass
    finally:
        if info.uuid and info.room in rooms:
            rooms[info.room].pop(ws, None)
            await broadcast(info.room, ws, {'t': 'bye', 'uuid': info.uuid})
            if not rooms[info.room]:
                rooms.pop(info.room, None)


async def main():
    p = argparse.ArgumentParser(description='OG Utils relay')
    p.add_argument('--host', default='0.0.0.0')
    p.add_argument('--port', type=int, default=int(os.environ.get('PORT', 8765)))
    p.add_argument('--offline', action='store_true', help='skip the Mojang login check (testing only)')
    args = p.parse_args()
    def health(connection, request):  # hosts check the service with a plain web request
        if request.headers.get('Upgrade') is None:
            return connection.respond(200, 'ok\n')

    async with websockets.serve(lambda ws: handler(ws, args), args.host, args.port, max_size=65536,
                                ping_interval=20, ping_timeout=40, process_request=health):
        print(f'OG Utils relay listening on port {args.port}', flush=True)
        await asyncio.Future()


if __name__ == '__main__':
    asyncio.run(main())
