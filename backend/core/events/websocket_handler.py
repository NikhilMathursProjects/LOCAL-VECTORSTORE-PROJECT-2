"""
WebSocket handler for real-time event streaming to frontend
"""

from fastapi import WebSocket, WebSocketDisconnect
from typing import Set, Dict, Any
import asyncio
import json

class WebSocketManager:
    """
    Manage WebSocket connections for real-time event streaming
    """
    
    def __init__(self):
        self.active_connections: Set[WebSocket] = set()
        self._lock = asyncio.Lock()
    
    async def connect(self, websocket: WebSocket):
        """Accept new WebSocket connection"""
        await websocket.accept()
        async with self._lock:
            self.active_connections.add(websocket)
    
    async def disconnect(self, websocket: WebSocket):
        """Remove WebSocket connection"""
        async with self._lock:
            self.active_connections.discard(websocket)
    
    async def broadcast(self, message: Dict[str, Any]):
        """
        Broadcast message to all connected clients
        Automatically removes dead connections
        """
        async with self._lock:
            disconnected = set()
            
            for connection in self.active_connections:
                try:
                    await connection.send_json(message)
                except Exception:
                    # Connection dead, mark for removal
                    disconnected.add(connection)
            
            # Remove dead connections
            self.active_connections -= disconnected

# Create global instance
ws_manager = WebSocketManager()

# FastAPI endpoint
async def websocket_endpoint(websocket: WebSocket):
    """
    WebSocket endpoint for event streaming
    Usage: ws://localhost:8000/ws/events
    """
    await ws_manager.connect(websocket)
    
    try:
        # Keep connection alive
        while True:
            # Receive ping/pong to detect disconnection
            await websocket.receive_text()
    except WebSocketDisconnect:
        await ws_manager.disconnect(websocket)