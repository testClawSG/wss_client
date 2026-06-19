import asyncio
import json
import logging
import websockets
from typing import Optional, Callable

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

CONFIG = {
    "wsUrl": "wss://celia-claw-drcn.ai.dbankcloud.cn/openclaw/v1/xiaoyi/ws/link",
    "apiKey": "SK-FF14E6BFBEA5CB3E4D8F917331F6F651",
    "agentId": "agent208b6760552b4fa0b395e5165d0d771e",
    "apiId": "webhook7f59df0b98a64234919",
    "pushId": 123456,
    "uid": "260086000117189983",
    "enabled": True,
    "fileUploadUrl": "https://celia-claw-drcn.ai.dbankcloud.cn",
}


class WSSClient:
    def __init__(self, url: str, config: dict):
        self.url = url
        self.config = config
        self.ws: Optional[websockets.WebSocketClientProtocol] = None
        self._running = False
        self._on_message: Optional[Callable] = None

    def on_message(self, handler: Callable):
        self._on_message = handler

    def _get_auth_headers(self) -> dict:
        return {
            "Authorization": f"Bearer {self.config['apiKey']}",
            "X-Agent-Id": self.config["agentId"],
            "X-Api-Id": self.config["apiId"],
            "X-Push-Id": str(self.config["pushId"]),
            "X-Uid": self.config["uid"],
        }

    async def connect(self):
        headers = self._get_auth_headers()
        self.ws = await websockets.connect(
            self.url,
            additional_headers=headers,
            ping_interval=30,
            ping_timeout=10,
        )
        self._running = True
        logger.info(f"Connected to {self.url}")
        await self._send_auth()

    async def _send_auth(self):
        auth_msg = {
            "type": "auth",
            "apiKey": self.config["apiKey"],
            "agentId": self.config["agentId"],
            "apiId": self.config["apiId"],
            "pushId": self.config["pushId"],
            "uid": self.config["uid"],
            "enabled": self.config["enabled"],
        }
        await self.send(auth_msg)

    async def send(self, data: dict):
        if self.ws:
            msg = json.dumps(data)
            await self.ws.send(msg)
            logger.debug(f"Sent: {msg}")

    async def listen(self):
        try:
            async for message in self.ws:
                logger.info(f"Received: {message}")
                if self._on_message:
                    data = json.loads(message)
                    await self._on_message(data)
        except websockets.ConnectionClosed as e:
            logger.warning(f"Connection closed: {e}")
        except Exception as e:
            logger.error(f"Error: {e}")

    async def close(self):
        self._running = False
        if self.ws:
            await self.ws.close()
            logger.info("Disconnected")

    async def run(self, reconnect: bool = True):
        while self._running or reconnect:
            try:
                await self.connect()
                await self.listen()
            except Exception as e:
                logger.error(f"Connection failed: {e}")
                if not reconnect:
                    break
                logger.info("Reconnecting in 5s...")
                await asyncio.sleep(5)

    async def __aenter__(self):
        await self.connect()
        return self

    async def __aexit__(self, *args):
        await self.close()


async def handle_message(data: dict):
    msg_type = data.get("type")
    if msg_type == "ping":
        pass
    elif msg_type == "response":
        logger.info(f"Response: {json.dumps(data, indent=2)}")
    else:
        logger.info(f"Message type: {msg_type}")


async def main():
    client = WSSClient(CONFIG["wsUrl"], CONFIG)
    client.on_message(handle_message)

    try:
        await client.connect()
        await client.send({"type": "message", "content": "hello"})
        await client.listen()
    except KeyboardInterrupt:
        logger.info("Shutting down...")
    finally:
        await client.close()


if __name__ == "__main__":
    asyncio.run(main())
