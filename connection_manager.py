import asyncio
from typing import Dict, List, Optional
from fastapi import WebSocket


class EdgeConnectionManager:
    """
    Tracks active reverse-outbound WebSocket connections from on-premise Edge Servers
    and serializes outbound control commands (`start_stream` / `stop_stream`).
    """

    def __init__(self):
        self._lock = asyncio.Lock()
        self._connections: Dict[str, WebSocket] = {}
        self._send_locks: Dict[str, asyncio.Lock] = {}

    async def connect(self, edge_node_id: str, websocket: WebSocket):
        """Registers an authenticated Edge Server WebSocket, replacing any stale socket."""
        old_ws: Optional[WebSocket] = None
        async with self._lock:
            old_ws = self._connections.get(edge_node_id)
            self._connections[edge_node_id] = websocket
            self._send_locks[edge_node_id] = asyncio.Lock()

        if old_ws is not None and old_ws is not websocket:
            try:
                await old_ws.close(code=1000, reason="Replaced by newer edge connection")
            except Exception:
                pass

    async def disconnect(self, edge_node_id: str, websocket: Optional[WebSocket] = None):
        """Removes the active WebSocket if it matches the disconnecting socket."""
        async with self._lock:
            current = self._connections.get(edge_node_id)
            if current is None:
                return
            if websocket is not None and current is not websocket:
                return
            self._connections.pop(edge_node_id, None)
            self._send_locks.pop(edge_node_id, None)

    async def is_connected(self, edge_node_id: str) -> bool:
        async with self._lock:
            return edge_node_id in self._connections

    async def connected_nodes(self) -> List[str]:
        async with self._lock:
            return list(self._connections.keys())

    async def send_command(self, edge_node_id: str, action: str, cam_id: str) -> bool:
        """Sends a JSON control command (`start_stream` | `stop_stream`) to an Edge Server."""
        async with self._lock:
            ws = self._connections.get(edge_node_id)
            send_lock = self._send_locks.get(edge_node_id)

        if ws is None or send_lock is None:
            return False

        payload = {"action": action, "cam_id": cam_id}
        try:
            async with send_lock:
                await ws.send_json(payload)
            return True
        except Exception as exc:
            print(f"[EdgeConnectionManager] Failed sending {action} for {cam_id} to {edge_node_id}: {exc}")
            return False
