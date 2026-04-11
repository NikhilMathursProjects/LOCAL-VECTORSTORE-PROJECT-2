
"""
Metadata Manager for O(1) Index Lookups
"""

import json
import os
import threading
from pathlib import Path
from datetime import datetime
from typing import Dict, Any, Optional, List


class MetadataManager:
    """Fast O(1) index metadata lookups"""
    
    def __init__(self, metadata_file: str = "snapshots/metadata_index.json"):
        self.metadata_file = Path(metadata_file)
        self.metadata_file.parent.mkdir(parents=True, exist_ok=True)
        
        self._index: Dict[str, Dict[str, Any]] = {}
        self._lock = threading.RLock()
        
        self._load()
    
    def _make_key(self, *parts) -> str:
        return ".".join(str(p) for p in parts)
    
    def _load(self):
        if not self.metadata_file.exists():
            self._persist()
            return
        
        try:
            with open(self.metadata_file, 'r') as f:
                data = json.load(f)
                self._index = data.get("indexes", {})
        except Exception as e:
            print(f"Failed to load metadata: {e}")
            self._index = {}
    
    def _persist(self):
        tmp_file = self.metadata_file.with_suffix('.tmp')
        
        data = {
            "version": 2,
            "last_updated": datetime.utcnow().isoformat(),
            "indexes": self._index
        }
        
        try:
            with open(tmp_file, 'w') as f:
                json.dump(data, f, indent=2)
                f.flush()
                os.fsync(f.fileno())
            print("file saved")
            tmp_file.replace(self.metadata_file)
            print("file replaced")
        except Exception as e:
            print(f"Failed to persist metadata: {e}")
            if tmp_file.exists():
                tmp_file.unlink()
    
    def get(self, index_id: str) -> Optional[Dict[str, Any]]:
        """
        index_id is preferebly dbname.colname.id
        but it can work for just id
        """
        with self._lock:
            self._load()
            # print("INDEX ID:",index_id)
            # print("INDEXES:",self._index,"\n\n")
            if index_id in self._index:
                return self._index[index_id].copy()
            
            for key, value in self._index.items():
                if value.get("index_id") == index_id:
                    return value.copy()
            
            return None
    
    def add(self, index_info: Dict[str, Any]):
        with self._lock:
            required = ["index_id", "database", "collection"]
            for field in required:
                if field not in index_info:
                    raise ValueError(f"Missing required field: {field}")
            
            key = self._make_key(
                index_info["database"],
                index_info["collection"],
                index_info["index_id"]
            )
            print("KEY:",key)
            
            if "created_at" not in index_info:
                index_info["created_at"] = datetime.utcnow().isoformat()
            
            index_info["last_updated"] = datetime.utcnow().isoformat()
            details={
                "dbname":index_info.get("database"),
                "collname":index_info.get("collection"),
                "index_id":index_info.get("index_id"),
                "created_at":datetime.utcnow().isoformat(),
                "last_updated":datetime.utcnow().isoformat(),
                "total_snapshots":0,
                "snapshots":[]
            }
            # print("DETAILS:",details)
            self._index[key] = details
            # print("INDEX:",self._index)
            self._persist()
    
    def update(self, index_id: str, updates: Dict[str, Any]):
        """
        Always update in this format:

        Example:
            .. code-block:: python
                updates={
                        "dbname":index_info.get("database"),
                        "collname":index_info.get("collection"),
                        "index_id":index_info.get("index_id"),
                        "total_snapshots":0,
                        # "created_at":datetime.utcnow().isoformat(), DO NOT WRITE THIS IN CAUSE THAT WILL CHANGE THE CREATED AT TIME
                        "last_updated":datetime.utcnow().isoformat(),
                        "snapshots":[]
                    }
            ..
        """
        with self._lock:
            key = None
            for k, v in self._index.items():
                if v.get("index_id") == index_id:
                    key = k
                    break
            
            if not key:
                raise ValueError(f"Index not found: {index_id}")
            
            for k,v in updates.items():
                if k =='snapshots':
                    self._index[key]["snapshots"].append(v)
                else:
                    self._index[key][k]=v
        
            self._index[key]["total_snapshots"]=len(self._index[key]["snapshots"])

            # self._index[key].update(updates)
            # self._index[key]["last_updated"] = datetime.utcnow().isoformat()
            self._persist()
    
    def delete(self, index_id: str):
        with self._lock:
            key_to_delete = None
            for key, value in self._index.items():
                if value.get("index_id") == index_id:
                    key_to_delete = key
                    break
            
            if key_to_delete:
                del self._index[key_to_delete]
                self._persist()
            else:
                raise ValueError(f"Index not found: {index_id}")
    
    def list_all(self) -> List[Dict[str, Any]]:
        with self._lock:
            return [v.copy() for v in self._index.values()]  