"""
Binary Write-Ahead Log Manager
Production-ready with CRC checksums
"""

import os
import struct
import time
import zlib
import pickle
from pathlib import Path
from typing import Dict, Any, Optional, List
from enum import IntEnum
from dataclasses import dataclass
import threading


class RecordType(IntEnum):
    BEGIN_TXN = 0x01
    INSERT = 0x02
    DELETE = 0x03
    UPDATE = 0x04
    COMMIT_TXN = 0x05
    ABORT_TXN = 0x06
    CHECKPOINT = 0x07


@dataclass
class WALRecord:
    lsn: int
    record_type: RecordType
    data: Dict[str, Any]
    timestamp: float
    crc: int = 0
    
    def to_bytes(self) -> bytes:
        data_bytes = pickle.dumps(self.data)
        data_length = len(data_bytes)
        
        header = struct.pack('<QBI', self.lsn, self.record_type, data_length)
        timestamp_bytes = struct.pack('f', self.timestamp)
        record_without_crc = header + data_bytes + timestamp_bytes
        
        crc = zlib.crc32(record_without_crc) & 0xFFFFFFFF
        crc_bytes = struct.pack('I', crc)
        
        return record_without_crc + crc_bytes
    
    @staticmethod
    def from_bytes(data: bytes) -> 'WALRecord':
        lsn, record_type, data_length = struct.unpack('<QBI', data[:13])
        
        data_start = 13
        data_end = data_start + data_length
        data_bytes = data[data_start:data_end]
        
        timestamp = struct.unpack('f', data[data_end:data_end+4])[0]
        stored_crc = struct.unpack('I', data[data_end+4:data_end+8])[0]
        
        record_without_crc = data[:data_end+4]
        calculated_crc = zlib.crc32(record_without_crc) & 0xFFFFFFFF
        
        if calculated_crc != stored_crc:
            raise ValueError(f"CRC mismatch!")
        
        record_data = pickle.loads(data_bytes)
        
        return WALRecord(
            lsn=lsn,
            record_type=RecordType(record_type),
            data=record_data,
            timestamp=timestamp,
            crc=stored_crc
        )


class WALManager:
    """Binary WAL Manager with group commit"""
    
    def __init__(self, wal_path: str, buffer_size: int = 10):
        self.wal_path = Path(wal_path)
        self.wal_path.parent.mkdir(parents=True, exist_ok=True)
        
        self.buffer_size = buffer_size
        self.wal_fd = open(self.wal_path, 'ab+')
        self.current_lsn = self._recover_last_lsn()
        
        self.buffer: List[WALRecord] = []
        self.buffer_lock = threading.RLock()
        self.active_transactions: Dict[str, int] = {}

        self.timer=time.time()
    
    def _recover_last_lsn(self) -> int:
        """
        looks through the complte file to find the last used lsn, basically can see how many logs we have
        """
        if self.wal_path.stat().st_size == 0:
            return 1
        
        try:
            self.wal_fd.seek(0)
            last_lsn = 0
            
            while True:
                header_data = self.wal_fd.read(13)
                if len(header_data) < 13:
                    break
                
                lsn, record_type, data_length = struct.unpack('<QBI', header_data)
                last_lsn = max(last_lsn, lsn)
                self.wal_fd.seek(data_length + 8, os.SEEK_CUR)
            
            return last_lsn + 1
        except:
            return 1
        finally:
            self.wal_fd.seek(0, os.SEEK_END)
    
    def _allocate_lsn(self) -> int:
        """
        locks the thread to increment the lsn
        """
        with self.buffer_lock:
            lsn = self.current_lsn
            self.current_lsn += 1
            return lsn
    
    def _write_record(self, record: WALRecord):
        """
        To our wal file (which is in binary) , 
        we get our Dict records which is WALRecord type (which is basically just a defined dict)
        and convert it into bytes ti write to the file.
        The file is constantly open to ensure we can write to it quickly
        """
        record_bytes = record.to_bytes()
        self.wal_fd.write(record_bytes)
    
    def _flush(self):
        """
        used to flush/clear the buffer, so any ops in it, will be written to our binary file
        and then fsync to ensure completely written to disk so safe from crash
        """
        print("flushing")
        start = time.perf_counter()
        if not self.buffer:
            return
        
        for record in self.buffer:
            self._write_record(record)
        
        self.wal_fd.flush()
        os.fsync(self.wal_fd.fileno())
        self.buffer.clear()
        print(f"flushed to wal: {time.perf_counter()-start}")
    
    def _log_record(self, record_type: RecordType, data: Dict[str, Any]) -> int:
        """
        locks thread to write to log by allocating the lsn
        creating the WALRecord type from record
        appending 
        """
        with self.buffer_lock:
            lsn = self._allocate_lsn()
            
            record = WALRecord(
                lsn=lsn,
                record_type=record_type,
                data=data,
                timestamp=time.time()
            )
            
            self.buffer.append(record)
            
            # if len(self.buffer) >= self.buffer_size:
            #     self._flush()
            print("BUFFER SIZE:",len(self.buffer))
            # if time.time()-self.timer >5:
            #     self.timer=time.time()
            #     self._flush()
            if len(self.buffer)>=self.buffer_size:
                self._flush()
            # if time.time()-self.timer >0.5 or len(self.buffer)>=self.buffer_size:
            #     print(time.time()-self.timer)
            #     self.timer=time.time()
            #     self._flush()
            
            return lsn
    
    def begin_transaction(self, operation_id: str) -> int:
        print("wal manager being txn")
        lsn = self._log_record(RecordType.BEGIN_TXN, {"operation_id": operation_id})
        with self.buffer_lock:
            self.active_transactions[operation_id] = lsn
        return lsn
    
    def commit_transaction(self, operation_id: str) -> int:
        lsn = self._log_record(RecordType.COMMIT_TXN, {"operation_id": operation_id})
        with self.buffer_lock:
            self._flush()
            self.active_transactions.pop(operation_id, None)
        return lsn
    
    def abort_transaction(self, operation_id: str) -> int:
        lsn = self._log_record(RecordType.ABORT_TXN, {"operation_id": operation_id})
        with self.buffer_lock:
            self._flush()
            self.active_transactions.pop(operation_id, None)
        return lsn
    
    def log_insert(self, operation_id: str, batch_num: int, mongo_ids: List[str], faiss_ids: List[int], **metadata) -> int:
        return self._log_record(RecordType.INSERT, {
            "operation_id": operation_id,
            "batch_num": batch_num,
            "mongo_ids": mongo_ids,
            "faiss_ids": faiss_ids,
            **metadata
        })
    
    def log_delete(self, operation_id: str, mongo_ids: List[str], faiss_ids: List[int], deleted_records: List[Dict[str,Any]], **metadata) -> int:
        return self._log_record(RecordType.DELETE, {
            "operation_id": operation_id,
            "mongo_ids": mongo_ids,
            "faiss_ids": faiss_ids,
            "deleted_records":deleted_records,
            **metadata
        })
    
    def log_update_delete(self, operation_id: str, mongo_ids: List[str], faiss_ids: List[int], deleted_records: List[Dict[str,Any]],**metadata):
        return self._log_record(RecordType.DELETE,{
            "operation_id": operation_id,
            "mongo_ids": mongo_ids,
            "faiss_ids": faiss_ids,
            "deleted_records": deleted_records,
            **metadata
        })
    
    def checkpoint(self, snapshot_record: Dict, **metadata) -> int:
        print("wal checkpoint")
        lsn = self._log_record(RecordType.CHECKPOINT, {"snapshot_record":snapshot_record})
        with self.buffer_lock:
            self._flush()
        return lsn
    
    def read_records(self, from_lsn: int = 1, to_lsn: Optional[int] = None) -> List[WALRecord]:
        with self.buffer_lock:
            self._flush()
        
        records = []
        with open(self.wal_path, 'rb') as f:
            while True:
                header_data = f.read(13)
                if len(header_data) < 13:
                    break
                
                lsn, record_type, data_length = struct.unpack('<QBI', header_data)
                record_size = data_length + 8
                record_data = f.read(record_size)
                
                if len(record_data) < record_size:
                    break
                
                if lsn < from_lsn:
                    continue
                if to_lsn and lsn > to_lsn:
                    break
                
                try:
                    full_record_data = header_data + record_data
                    record = WALRecord.from_bytes(full_record_data)
                    records.append(record)
                except ValueError:
                    continue
        
        return records
    
    def get_last_checkpoint(self) -> Optional[WALRecord]:
        records = self.read_records()
        for record in reversed(records):
            if record.record_type == RecordType.CHECKPOINT:
                return record
        return None
    
    def get_uncommitted_transactions(self) -> List[str]:
        records = self.read_records()
        begun = set()
        committed = set()
        
        for record in records:
            op_id = record.data.get("operation_id")
            if not op_id:
                continue
            
            if record.record_type == RecordType.BEGIN_TXN:
                begun.add(op_id)
            elif record.record_type in (RecordType.COMMIT_TXN, RecordType.ABORT_TXN):
                committed.add(op_id)
        
        return list(begun - committed)
    
    def close(self):
        with self.buffer_lock:
            self._flush()
        self.wal_fd.close()
