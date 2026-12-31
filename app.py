import asyncio
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import websockets

GATEWAY = "wss://gateway.discord.gg/?v=10&encoding=json"

# القيم تجي من Environment في Render (1 = مقفل، 0 = مفتوح)
settings = {"mute": os.environ.get("MUTE", "1") == "1",
            "deaf": os.environ.get("DEAF", "1") == "1",
            "guild": os.environ["GUILD_ID"].strip(),
            "channel": os.environ["CHANNEL_ID"].strip()}
current = {"ws": None}


async def heartbeat(ws, interval, state):
    while True:
        await asyncio.sleep(interval)
        await ws.send(json.dumps({"op": 1, "d": state["seq"]}))


async def join(ws):
    await ws.send(json.dumps({"op": 4, "d": {
        "guild_id": settings["guild"],
        "channel_id": settings["channel"],
        "self_mute": settings["mute"],
        "self_deaf": settings["deaf"],
    }}))


async def session(token):
    async with websockets.connect(GATEWAY, max_size=None) as ws:
        hello = json.loads(await ws.recv())
        state = {"seq": None}
        beat = asyncio.create_task(
            heartbeat(ws, hello["d"]["heartbeat_interval"] / 1000, state))
        try:
            await ws.send(json.dumps({"op": 2, "d": {
                "token": token,
                "properties": {"os": "windows", "browser": "chrome", "device": ""},
            }}))
            my_id = None
            async for raw in ws:
                msg = json.loads(raw)
                if msg.get("s") is not None:
                    state["seq"] = msg["s"]
                if msg["op"] in (7, 9):  # ديسكورد يطلب إعادة الاتصال
                    return
                if msg.get("t") == "READY":
                    my_id = msg["d"]["user"]["id"]
                    current["ws"] = ws
                    await join(ws)
                    print("دخلت الروم")
                elif msg.get("t") == "VOICE_STATE_UPDATE":
                    d = msg["d"]
                    if (d["user_id"] == my_id and d.get("guild_id") == settings["guild"]
                            and d.get("channel_id") != settings["channel"]):
                        await asyncio.sleep(10)
                        await join(ws)
        finally:
            current["ws"] = None
            beat.cancel()


async def run(token):
    while True:
        try:
            await session(token)
        except websockets.ConnectionClosed as e:
            if e.rcvd and e.rcvd.code == 4004:
                print("التوكن غلط")
                os._exit(1)
            print("انقطع الاتصال")
        except OSError:
            print("مشكلة في النت")
        await asyncio.sleep(15)


class Page(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"OK")


def web():
    port = int(os.environ.get("PORT", 10000))
    HTTPServer(("0.0.0.0", port), Page).serve_forever()


threading.Thread(target=web, daemon=True).start()
asyncio.run(run(os.environ["TOKEN"].strip()))
