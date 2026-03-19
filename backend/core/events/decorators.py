"""
Event Tracing Decorators
"""

from functools import wraps
import time
import uuid
from contextvars import ContextVar
from typing import Optional

current_operation_id = ContextVar('operation_id', default=None)


def traced_operation(operation_name: Optional[str] = None):
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            emitter = _get_emitter(args)
            
            op_id = current_operation_id.get()
            if not op_id:
                op_id = f"op_{uuid.uuid4().hex[:8]}"
                current_operation_id.set(op_id)
            
            op_name = operation_name or func.__name__
            
            emitter.emit({
                "event": "operation.start",
                "operation_id": op_id,
                "operation": op_name,
                "timestamp": time.time()
            })
            
            start_time = time.perf_counter()
            
            try:
                result = func(*args, **kwargs)
                end_time = time.perf_counter()
                duration_ms = (end_time - start_time) * 1000
                
                emitter.emit({
                    "event": "operation.complete",
                    "operation_id": op_id,
                    "operation": op_name,
                    "duration_ms": round(duration_ms, 2),
                    "timestamp": time.time()
                })
                
                return result
            except Exception as e:
                end_time = time.perf_counter()
                duration_ms = (end_time - start_time) * 1000
                
                emitter.emit({
                    "event": "operation.error",
                    "operation_id": op_id,
                    "operation": op_name,
                    "error": str(e),
                    "error_type": type(e).__name__,
                    "duration_ms": round(duration_ms, 2),
                    "timestamp": time.time()
                })
                raise
        return wrapper
    return decorator


def traced_step(step_name: str):
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            emitter = _get_emitter(args)
            op_id = current_operation_id.get()
            
            if not op_id:
                return func(*args, **kwargs)
            
            start_time = time.perf_counter()
            
            try:
                result = func(*args, **kwargs)
                end_time = time.perf_counter()
                duration_ms = (end_time - start_time) * 1000
                
                emitter.emit({
                    "event": "step.complete",
                    "operation_id": op_id,
                    "step": step_name,
                    "duration_ms": round(duration_ms, 2),
                    "timestamp": time.time()
                })
                
                return result
            except Exception as e:
                end_time = time.perf_counter()
                duration_ms = (end_time - start_time) * 1000
                
                emitter.emit({
                    "event": "step.error",
                    "operation_id": op_id,
                    "step": step_name,
                    "error": str(e),
                    "error_type": type(e).__name__,
                    "duration_ms": round(duration_ms, 2),
                    "timestamp": time.time()
                })
                raise
        return wrapper
    return decorator


def _get_emitter(args):
    if args and hasattr(args[0], 'events'):
        return args[0].events
    else:
        try:
            from core.events.event_emitter import get_global_emitter
            return get_global_emitter()
        except ImportError:
            class NoOpEmitter:
                def emit(self, event):
                    pass
            return NoOpEmitter()