"""
Recovery Manager for Crash Recovery
"""

import logging
from typing import Dict, List, Any, Optional, Set
from pathlib import Path
import numpy as np
from bson import ObjectId

from core.wal.wal_manager_binary import WALManager, WALRecord, RecordType

logger = logging.getLogger(__name__)


class RecoveryManager:
    """Manages crash recovery"""
    
    def __init__(self, wal_path: str, mongodb_collection, snapshot_manager):
        self.wal_path = Path(wal_path)
        self.mongodb_collection = mongodb_collection
        self.snapshot_manager = snapshot_manager
        self.wal = WALManager(str(wal_path))
        
        logger.info(f"Recovery manager initialized for {wal_path}")
    
    def recover(self) -> Dict[str, Any]:
        logger.info("STARTING CRASH RECOVERY")
        
        report = {
            "status": "unknown",
            "checkpoint_found": False,
            "transactions_replayed": 0,
            "transactions_rolled_back": 0,
            "errors": []
        }
        
        try:
            # Find last checkpoint (WALRECORD TYPE)
            checkpoint = self.wal.get_last_checkpoint()
                                                                                                              
            if checkpoint:
                report["checkpoint_found"] = True
                report["checkpoint_lsn"] = checkpoint.lsn
                logger.info(f"Found checkpoint at LSN {checkpoint.lsn}")
            
            # Analyze WAL
            from_lsn = checkpoint.lsn if checkpoint else 1
            wal_records = self.wal.read_records(from_lsn=from_lsn)
            
            transactions = self._analyze_transactions(wal_records)
            
            # Rollback uncommitted
            for op_id in transactions['uncommitted']:
                logger.info(f"Rolling back: {op_id}")
                try:
                    self._rollback_transaction(op_id, None)
                    report["transactions_rolled_back"] += 1
                except Exception as e:
                    logger.error(f"Rollback failed: {e}")
                    report["errors"].append(str(e))
            
            report["status"] = "success" if not report["errors"] else "completed_with_errors"
            
            logger.info(f"RECOVERY COMPLETE: {report['status']}")
            return report
            
        except Exception as e:
            logger.exception("Recovery failed")
            report["status"] = "failed"
            report["errors"].append(str(e))
            return report
    
    def _analyze_transactions(self, records: List[WALRecord]) -> Dict[str, Set[str]]:
        begun = set()
        committed = set()
        # opid_based_ids ={
        #     "opid":{
        #         "faiss_add":[],
        #         "faiss_delete":[],
        #         "mongo_add":[],
        #         "mongo_delete":[]
        #     }
        # }
        index_ids_per_opid ={}

        for record in records:
            op_id = record.data.get("operation_id",None)
            faiss_ids=record.data.get("faiss_ids",[])
            mongo_ids=record.data.get("mongo_ids",[])
            
            if not op_id:
                continue
            
            if record.record_type == RecordType.BEGIN_TXN:
                index_ids_per_opid[op_id] = {
                    "faiss_add" : [],
                    "faiss_delete" : [],
                    "mongo_add" : [],
                    "mongo_delete" : []
                }
                begun.add(op_id)

            elif record.record_type == RecordType.COMMIT_TXN:
                committed.add(op_id)
            
            elif record.record_type == RecordType.INSERT:
                index_ids_per_opid[op_id]["faiss_add"].extend(faiss_ids)
                index_ids_per_opid[op_id]["mongo_add"].extend(mongo_ids)

            elif record.record_type == RecordType.DELETE:
                index_ids_per_opid[op_id]["faiss_delete"].extend(faiss_ids)
                index_ids_per_opid[op_id]["mongo_delete"].extend(mongo_ids)

        
        return {
            "added_faiss_ids":faiss_add_completed,
            "added_mongo_ids":mongo_add_completed,
            "deleted_faiss_ids":faiss_delete_completed,
            "deleted_mongo_ids":mongo_delete_completed,
            "committed": committed,
            "uncommitted": begun - committed,
            "aborted": set()
        }
    
    def _rollback_transaction(self, operation_id: str, vector_store_state):
        docs = list(self.mongodb_collection.find({"operation_id": operation_id}))
        
        if not docs:
            return
        
        logger.info(f"Rolling back {len(docs)} documents")
        
        result = self.mongodb_collection.delete_many({"operation_id": operation_id})
        logger.info(f"Deleted {result.deleted_count} documents")