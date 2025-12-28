from typing import Dict
from fastapi import WebSocket
class ConnectionManager:
    def __init__(self):
        self.active: Dict[int, WebSocket] = {}

    async def connect(self, user_id: int, ws: WebSocket):
        await ws.accept()
        self.active[user_id] = ws

    def disconnect(self, user_id: int):
        self.active.pop(user_id, None)

    def is_connected(self, user_id: int) -> bool:
        return user_id in self.active

    async def send(self, user_id: int, data: dict):
        ws = self.active.get(user_id)
        if ws:
            try:
                await ws.send_json(data)
            except Exception:
                self.disconnect(user_id)

    async def broadcast(self, data: dict):
        for uid, ws in list(self.active.items()):
            try:
                await ws.send_json(data)
            except Exception:
                self.disconnect(uid)

    def get_online_ids(self):
        return list(self.active.keys())