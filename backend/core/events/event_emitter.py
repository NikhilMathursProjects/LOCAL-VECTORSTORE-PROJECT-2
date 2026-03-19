"""
Event Emitter for Observability
Buffers events and writes asynchronously
"""

import json
import os
from pathlib import Path
from datetime import datetime
from typing import Dict, Any
from queue import Queue, Empty
import threading
import uuid


class EventEmitter:
    """Thread-safe event emitter with background writing"""
    
    def __init__(self, log_dir: str = "logs/events", buffer_size: int = 100):
        self.log_dir = Path(log_dir)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        
        self.current_log = self._get_log_file()
        self.event_queue = Queue(maxsize=1000)
        self.buffer_size = buffer_size
        self.ws_manager = None
        self._shutdown = False
        
        self._writer_thread = threading.Thread(target=self._writer_loop, daemon=True)
        self._writer_thread.start()
    
    def _get_log_file(self):
        date_str = datetime.utcnow().strftime("%Y-%m-%d")
        return self.log_dir / f"events_{date_str}.jsonl"
    
    def emit(self, event: Dict[str, Any]):
        if "event_id" not in event:
            event["event_id"] = f"ev_{uuid.uuid4().hex[:8]}"
        
        if "timestamp" in event and isinstance(event["timestamp"], float):
            event["timestamp_iso"] = datetime.fromtimestamp(event["timestamp"]).isoformat()
        elif "timestamp" not in event:
            event["timestamp"] = datetime.utcnow().timestamp()
            event["timestamp_iso"] = datetime.utcnow().isoformat()
        
        try:
            self.event_queue.put(event, block=True, timeout=0.1)
        except:
            pass
    
    def _writer_loop(self):
        buffer = []
        while not self._shutdown:
            try:
                event = self.event_queue.get(timeout=0.1)
                buffer.append(event)
                
                if len(buffer) >= self.buffer_size:
                    self._flush_buffer(buffer)
                    buffer = []
            except Empty:
                if buffer:
                    self._flush_buffer(buffer)
                    buffer = []
    
    def _flush_buffer(self, buffer: list):
        try:
            log_file = self._get_log_file()
            if log_file != self.current_log:
                self.current_log = log_file
            
            with open(log_file, 'a') as f:
                for event in buffer:
                    f.write(json.dumps(event) + '\n')
        except Exception as e:
            print(f"Failed to write events: {e}")
    
    def shutdown(self):
        self._shutdown = True
        self._writer_thread.join(timeout=1.0)


_global_emitter = None
_emitter_lock = threading.Lock()

def get_global_emitter():
    global _global_emitter
    if _global_emitter is None:
        with _emitter_lock:
            if _global_emitter is None:
                _global_emitter = EventEmitter()
    return _global_emitter