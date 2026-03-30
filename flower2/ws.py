"""WebSocket connection manager.

Handles subscribing/unsubscribing clients and fanning out messages from
the broadcaster to each connected WebSocket.
"""

from __future__ import annotations

import asyncio
import json
import logging

from fastapi import WebSocket, WebSocketDisconnect

from .monitor import broadcaster

logger = logging.getLogger(__name__)


class ConnectionManager:
    """Tracks all active WebSocket connections."""

    def __init__(self) -> None:
        self._active: list[WebSocket] = []

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self._active.append(ws)
        logger.debug("WS client connected (%d total)", len(self._active))

    def disconnect(self, ws: WebSocket) -> None:
        try:
            self._active.remove(ws)
        except ValueError:
            pass
        logger.debug("WS client disconnected (%d total)", len(self._active))

    async def handle(self, ws: WebSocket) -> None:
        """Main per-client handler: subscribe to broadcaster and forward msgs."""
        await self.connect(ws)
        queue = broadcaster.subscribe()
        try:
            while True:
                # Wait for next event with a periodic keepalive heartbeat
                try:
                    msg = await asyncio.wait_for(queue.get(), timeout=20)
                    await ws.send_text(json.dumps(msg, default=str))
                except asyncio.TimeoutError:
                    # Send a lightweight heartbeat so the client knows we're alive
                    await ws.send_text(
                        json.dumps({"type": "heartbeat", "ts": asyncio.get_running_loop().time()})
                    )
                except WebSocketDisconnect:
                    break
                except Exception as exc:
                    logger.debug("WS send error: %s", exc)
                    break
        finally:
            broadcaster.unsubscribe(queue)
            self.disconnect(ws)


ws_manager = ConnectionManager()
