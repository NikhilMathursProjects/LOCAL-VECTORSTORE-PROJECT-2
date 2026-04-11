"""
Recovery Manager for Crash Recovery
"""

import logging
from typing import Dict, List, Any, Optional, Set, Annotated
from pathlib import Path
import numpy as np
from bson import ObjectId

from core.wal.wal_manager_binary import WALManager, WALRecord, RecordType

logger = logging.getLogger(__name__)


class RecoveryManager:
    """Manages crash recovery"""
    
    def __init__(self, wal_path: str, mongodb_collection, snapshot_manager,class_metadata):
        self.wal_path = Path(wal_path)
        self.mongodb_collection = mongodb_collection
        self.snapshot_manager = snapshot_manager
        self.wal = WALManager(str(wal_path))
        self.class_metadata = class_metadata

        logger.info(f"Recovery manager initialized for {wal_path}")
    
    def recover(self,faiss_index,faiss_mongo_mappings:Dict[str,Any],deleted_ids_set:Set[Any]) -> Dict[str, Any]:
        """
        On startup and crash recovery!
        """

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
        """
        run through all records from checkpoint onwards and keep all faiss/mongo deleted, added.
        index_ids_per_opid : {
            opid1: {
                
            }
        }
        """
        begun = set()
        committed = set()
        # index_ids_per_opid ={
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
            deleted_records = record.data.get("deleted_records",[])
            if not op_id:
                continue
            if not deleted_records:
                print(f"NO DELETED RECORDS,opid:{op_id}")
            
            if record.record_type == RecordType.BEGIN_TXN:
                index_ids_per_opid[op_id] = {
                    "faiss_add" : [],
                    "faiss_delete" : [],
                    "mongo_add" : [],
                    "mongo_delete" : [],
                    "deleted_records" : []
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
                index_ids_per_opid[op_id]["deleted_records"].extend(deleted_records)

        
        return {
            # "added_faiss_ids":faiss_add_completed,
            # "added_mongo_ids":mongo_add_completed,
            # "deleted_faiss_ids":faiss_delete_completed,
            # "deleted_mongo_ids":mongo_delete_completed,
            "index_metadata":index_ids_per_opid,
            "committed": committed,
            "uncommitted": begun - committed,
            "aborted": set()
        }
    

    def convert_to_ObjectId(self,ids:Optional[List[str]]=None)->List[ObjectId]:
        if not ids:
            return None
        object_ids=list(map(ObjectId,ids))
        return object_ids
    

    # def recoverer(self,index_type:str,faiss_index,checkpoint_mappings:Dict[str,Any],checkpoint_deleted:Set[Any],checkpoint_next_faiss_ids:int):
    #     logger.info("STARTING CRASH RECOVERY")
    #     print("index_type:",index_type)
        
    #     report = {
    #         "status": "unknown",
    #         "checkpoint_found": False,
    #         "transactions_replayed": 0,
    #         "transactions_rolled_back": 0,
    #         "errors": []
    #     }

    #     try:
    #         print("getting recent checkpoint")
    #         checkpoint = self.wal.get_last_checkpoint()

    #         if checkpoint:
    #             report["checkpoint_found"] = True
    #             report["checkpoint_lsn"] = checkpoint.lsn
    #             logger.info(f"Found checkpoint at LSN {checkpoint.lsn}")

    #         print("doing from lsn")
    #         from_lsn = checkpoint.lsn if checkpoint else 1
    #         wal_records = self.wal.read_records(from_lsn=from_lsn)
    #         print("WAL RECORDS LENGTH:",len(wal_records))
    #         transactions = self._analyze_transactions(wal_records)
    #         print("TRANSACTIONS:------:\n\n",transactions)
    #         index_metadata = transactions["index_metadata"]
    #         committed = transactions["committed"]
    #         uncommitted = transactions["uncommitted"]
            

    #         steady_mappings,new_faiss_ids , steady_deleted, steady_next_faiss_id = self.run_committed(
    #             checkpoint_mappings=checkpoint_mappings,
    #             checkpoint_deleted=checkpoint_deleted,
    #             checkpoint_next_faiss_ids = checkpoint_next_faiss_ids,
    #             records=wal_records,
    #             committed=committed
    #         )
    #         #always delete records that are in mongodb but dont exist in the steady state

    #         #now rollback uncommitted
    #         for opid in uncommitted:
    #             logger.info(f"Rolling back:{opid}")
    #             try:
    #                 metadata = index_metadata[opid]
    #                 #either add or delete
    #                 faiss_add = metadata["faiss_add"]
    #                 faiss_delete = metadata["faiss_delete"] #because it can be either faiss_add is empty and faiss_delete is full, or vice versa [].extend([1,2,3])
    #                 mongo_add = [ str(mid) for mid in metadata["mongo_add"]]
    #                 mongo_delete =[ str(mid) for mid in metadata["mongo_delete"] ] #same reason
    #                 deleted_records = metadata["deleted_records"] #signifies that the operation was a delete and that it was an update op

    #                 if faiss_add and not faiss_delete: #uncommitted add
    #                     obj_mongo_ids = self.convert_to_ObjectId(mongo_add)
    #                     deletion_result = self._collection.delete_many({
    #                         '_id': {'$in': obj_mongo_ids}
    #                     })
                    
    #                 elif faiss_delete and not faiss_add: #uncommitted delete
    #                     obj_mongo_ids = self.convert_to_ObjectId(mongo_delete)
    #                     doc_by_id = {str(doc["_id"]):doc for doc in deleted_records}

    #                     if len(deleted_records)>0:
    #                         for obj_id in obj_mongo_ids:
    #                             existing = self._collection.find_one({"_id": obj_id})

    #                             if existing is None: #that means that the dcoument was deleted
    #                                 original_doc = doc_by_id.get(str(obj_id),None)
    #                                 if original_doc:
    #                                     self._collection.insert_one(original_doc)

    #                             else: #doc still exists in mongodb, but still in deleting state
    #                                 if existing.get("state") == "DELETING" and existing.get("delete_operation_id") == opid:
    #                                     self._collection.update_one(
    #                                         {"_id": obj_id},
    #                                         {
    #                                             "$set": {"state": "ACTIVE"},
    #                                             "$unset": {"delete_operation_id": "", "delete_timestamp": ""}
    #                                         }
    #                                     )
    #                 elif faiss_add and faiss_delete: #uncommitted update
    #                     #reverse its process, first delete the added doc if it exists, then add the old doc back
    #                     #all the added mongo ids (if they even exist) This is the add text part of the update. rollback the add if any
    #                     added_obj_mongo_ids = self.convert_to_ObjectId(mongo_add) 
    #                     deletion_result = self._collection.delete_many({
    #                         '_id': {'$in': added_obj_mongo_ids}
    #                     })

    #                     #now rollback the delete if any
    #                     deleted_obj_mongo_ids = self.convert_to_ObjectId(mongo_delete)
    #                     doc_by_id = {str(doc["_id"]):doc for doc in deleted_records}

    #                     if len(deleted_records)>0:
    #                         for obj_id in deleted_obj_mongo_ids:
    #                             existing = self._collection.find_one({"_id": obj_id})

    #                             if existing is None: #that means that the dcoument was deleted
    #                                 original_doc = doc_by_id.get(str(obj_id),None)
    #                                 if original_doc:
    #                                     self._collection.insert_one(original_doc)

    #                             else: #doc still exists in mongodb, but still in deleting state
    #                                 if existing.get("state") == "DELETING" and existing.get("delete_operation_id") == opid:
    #                                     self._collection.update_one(
    #                                         {"_id": obj_id},
    #                                         {
    #                                             "$set": {"state": "ACTIVE"},
    #                                             "$unset": {"delete_operation_id": "", "delete_timestamp": ""}
    #                                         }
    #                                     )
    #                 report["transactions_rolled_back"] += 1
    #             except Exception as e:
    #                 logger.error(f"Failed to rollback {opid}: {e}")
    #                 report["errors"].append(str(e))
            
    #         faiss_to_mongo_id = steady_mappings
    #         deleted_ids_set = steady_deleted
    #         next_faiss_id = steady_next_faiss_id

    #         #checkpoint and steady faiss ids
    #         checkpoint_ids = set(checkpoint_mappings.keys())
    #         steady_ids = set(steady_mappings.keys())
                
    #         # to_remove = (checkpoint_ids - steady_ids) | steady_deleted
    #         # to_add = steady_ids - checkpoint_ids

    #         #step 1 , delete from the checkpoint index
    #         to_delete = list(steady_deleted - checkpoint_deleted)
    #         to_delete_np = np.array(to_delete).astype('int64')
    #         if hasattr(faiss_index,"remove_ids") and index_type!="hnsw":
    #             faiss_index.remove_ids(to_delete_np)
            
    #         #step 2 , delete the new ids from checkpoint index (incase there is an updated id where they have the same id, but diff embeddings)
    #         new_to_delete = list(new_faiss_ids)
    #         new_to_delete_np = np.array(new_to_delete).astype('int64')
    #         if hasattr(faiss_index,"remove_ids") and index_type!="hnsw":
    #             faiss_index.remove_ids(new_to_delete_np)
            
    #         #step 3 , add the new ids back into the index with their respective embeddings
    #         #ordered
    #         new_to_add = list(new_faiss_ids)
    #         mongo_ids = [str(steady_mappings[fid]) for fid in new_to_add]
    #         obj_mongo_ids = self.convert_to_ObjectId(mongo_ids)

    #         documents = list(self.mongodb_collection.find(
    #             {
    #                 "_id": {"$in": obj_mongo_ids}
    #             }
    #         ))
            
    #         id_to_embeddings = {}
    #         print("HERE:",self.class_metadata)
    #         for doc in documents:
    #             id_to_embeddings[str(doc["_id"])] = doc[self.class_metadata["embedding_key"]]
            
    #         ordered_embeddings = []
    #         for fid in new_to_add:
    #             mongo_id = str(steady_mappings[fid])
    #             emb = id_to_embeddings.get(mongo_id,None)
    #             if emb is None:
    #                 # Should not happen if data is consistent; handle gracefully
    #                 raise ValueError(f"Embedding not found for faiss id {fid} (mongo id {mongo_id})")
    #             ordered_embeddings.append(emb)
            
    #         faiss_ids_np = np.array(new_to_add).astype("int64")
    #         ordered_embeddings_np = np.array(ordered_embeddings).astype('float32')
    #         if hasattr(faiss_index,'add_with_ids'):
    #             faiss_index.add_with_ids(ordered_embeddings_np,faiss_ids_np)
    #         else:
    #             faiss_index.add(ordered_embeddings_np)
            
    #         #so now faiss is updated, i have the steady mappings, steady deleted, steady_next_id | so i return these back

    #         return faiss_index,steady_mappings,steady_deleted,steady_next_faiss_id
    #     except Exception as e:
    #         logger.error(f"Failed to rollback: {e}")
    #         report["errors"].append(str(e))
    #         print("REPORT:",report)


    def recoverer(self,index_type:str,faiss_index,checkpoint_mappings:Dict[str,Any],checkpoint_deleted:Set[Any],checkpoint_next_faiss_ids:int):
        logger.info("STARTING CRASH RECOVERY")
        # print("index_type:",index_type)
        
        report = {
            "status": "unknown",
            "checkpoint_found": False,
            "transactions_replayed": 0,
            "transactions_rolled_back": 0,
            "errors": []
        }
        print("getting recent checkpoint")
        checkpoint = self.wal.get_last_checkpoint()

        if checkpoint:
            report["checkpoint_found"] = True
            report["checkpoint_lsn"] = checkpoint.lsn
            logger.info(f"Found checkpoint at LSN {checkpoint.lsn}")

        print("doing from lsn")
        from_lsn = checkpoint.lsn if checkpoint else 1
        wal_records = self.wal.read_records(from_lsn=from_lsn)

        #if there is only a checkpoint returned
        if len(wal_records) == 1:
            return faiss_index,checkpoint_mappings,checkpoint_deleted,checkpoint_next_faiss_ids
        
        print("WAL RECORDS LENGTH:",len(wal_records))
        transactions = self._analyze_transactions(wal_records)
        # print("TRANSACTIONS:------:\n\n",transactions)
        index_metadata = transactions["index_metadata"]
        committed = transactions["committed"]
        uncommitted = transactions["uncommitted"]
        

        steady_mappings,new_faiss_ids , steady_deleted, steady_next_faiss_id = self.run_committed(
            checkpoint_mappings=checkpoint_mappings,
            checkpoint_deleted=checkpoint_deleted,
            checkpoint_next_faiss_ids = checkpoint_next_faiss_ids,
            records=wal_records,
            committed=committed
        )
        #always delete records that are in mongodb but dont exist in the steady state

        #now rollback uncommitted
        for opid in uncommitted:
            logger.info(f"Rolling back:{opid}")
        
            metadata = index_metadata[opid]
            #either add or delete
            faiss_add = metadata["faiss_add"]
            faiss_delete = metadata["faiss_delete"] #because it can be either faiss_add is empty and faiss_delete is full, or vice versa [].extend([1,2,3])
            mongo_add = [ str(mid) for mid in metadata["mongo_add"]]
            mongo_delete =[ str(mid) for mid in metadata["mongo_delete"] ] #same reason
            deleted_records = metadata["deleted_records"] #signifies that the operation was a delete and that it was an update op

            if faiss_add and not faiss_delete: #uncommitted add | can mean that there is overextended data (which is not written in the wal)<the add cannot be from an update because then there would be a delete with it>
                # obj_mongo_ids = self.convert_to_ObjectId(mongo_add)

                # del_res = []
                # batch_size = 10000
                # obj_mongo_batches = [ obj_mongo_ids[i:i+batch_size] for i in range(0,len(obj_mongo_ids),batch_size)]
                # del obj_mongo_ids

                # for obj_mongo_ids in obj_mongo_batches:
                #     deletion_result = self.mongodb_collection.delete_many({
                #         '_id': {'$in': obj_mongo_ids}
                #     })
                #dont do anything | i just let whatever has been inserted into mongodb exist, but i have to update the wal with the inserted data, the faiss ids, and mongo ids
                continue
            
            elif faiss_delete and not faiss_add: #uncommitted delete
                obj_mongo_ids = self.convert_to_ObjectId(mongo_delete)
                doc_by_id = {str(doc["_id"]):doc for doc in deleted_records}

                if len(deleted_records)>0:
                    for obj_id in obj_mongo_ids:
                        existing = self.mongodb_collection.find_one({"_id": obj_id})

                        if existing is None: #that means that the dcoument was deleted
                            original_doc = doc_by_id.get(str(obj_id),None)
                            if original_doc:
                                self.mongodb_collection.insert_one(original_doc)

                        else: #doc still exists in mongodb, but still in deleting state
                            if existing.get("state") == "DELETING" and existing.get("delete_operation_id") == opid:
                                self.mongodb_collection.update_one(
                                    {"_id": obj_id},
                                    {
                                        "$set": {"state": "ACTIVE"},
                                        "$unset": {"delete_operation_id": "", "delete_timestamp": ""}
                                    }
                                )
            elif faiss_add and faiss_delete: #uncommitted update
                #reverse its process, first delete the added doc if it exists, then add the old doc back
                #all the added mongo ids (if they even exist) This is the add text part of the update. rollback the add if any
                added_obj_mongo_ids = self.convert_to_ObjectId(mongo_add) 
                batch_size = 10000
                obj_mongo_batches = [ added_obj_mongo_ids[i:i+batch_size] for i in range(0,len(added_obj_mongo_ids),batch_size)]
                del added_obj_mongo_ids

                for obj_mongo_ids in obj_mongo_batches:
                    deletion_result = self.mongodb_collection.delete_many({
                        '_id': {'$in': obj_mongo_ids}
                    })

                #now rollback the delete if any
                deleted_obj_mongo_ids = self.convert_to_ObjectId(mongo_delete)
                doc_by_id = {str(doc["_id"]):doc for doc in deleted_records}

                if len(deleted_records)>0:
                    for obj_id in deleted_obj_mongo_ids:
                        existing = self.mongodb_collection.find_one({"_id": obj_id})

                        if existing is None: #that means that the dcoument was deleted
                            original_doc = doc_by_id.get(str(obj_id),None)
                            if original_doc:
                                self.mongodb_collection.insert_one(original_doc)

                        else: #doc still exists in mongodb, but still in deleting state
                            if existing.get("state") == "DELETING" and existing.get("delete_operation_id") == opid:
                                self.mongodb_collection.update_one(
                                    {"_id": obj_id},
                                    {
                                        "$set": {"state": "ACTIVE"},
                                        "$unset": {"delete_operation_id": "", "delete_timestamp": ""}
                                    }
                                )
            report["transactions_rolled_back"] += 1
        
        faiss_to_mongo_id = steady_mappings
        deleted_ids_set = steady_deleted
        next_faiss_id = steady_next_faiss_id

        #checkpoint and steady faiss ids
        checkpoint_ids = set(checkpoint_mappings.keys())
        steady_ids = set(steady_mappings.keys())
            
        # to_remove = (checkpoint_ids - steady_ids) | steady_deleted
        # to_add = steady_ids - checkpoint_ids

        #step 1 , delete from the checkpoint index
        to_delete = list(steady_deleted - checkpoint_deleted)
        if to_delete:
            to_delete_np = np.array(to_delete).astype('int64')
            if hasattr(faiss_index,"remove_ids") and index_type!="hnsw":
                faiss_index.remove_ids(to_delete_np)
        
        #step 2 , delete the new ids from checkpoint index (incase there is an updated id where they have the same id, but diff embeddings)
        new_to_delete = list(new_faiss_ids)
        if new_to_delete:
            new_to_delete_np = np.array(new_to_delete).astype('int64')
            if hasattr(faiss_index,"remove_ids") and index_type!="hnsw":
                faiss_index.remove_ids(new_to_delete_np)
        
        #step 3 , add the new ids back into the index with their respective embeddings
        #ordered
        new_to_add = list(new_faiss_ids)
        if new_to_add:
            mongo_ids = [str(steady_mappings[fid]) for fid in new_to_add]
            obj_mongo_ids = self.convert_to_ObjectId(mongo_ids)

            if obj_mongo_ids:
                documents = list(self.mongodb_collection.find(
                    {
                        "_id": {"$in": obj_mongo_ids}
                    }
                ))
        
                id_to_embeddings = {}
                for doc in documents:
                    id_to_embeddings[str(doc["_id"])] = doc[self.class_metadata["embedding_key"]]
                
                ordered_embeddings = []
                for fid in new_to_add:
                    mongo_id = str(steady_mappings[fid])
                    emb = id_to_embeddings.get(mongo_id,None)
                    if emb is None:
                        # Should not happen if data is consistent; handle gracefully
                        raise ValueError(f"Embedding not found for faiss id {fid} (mongo id {mongo_id})")
                    ordered_embeddings.append(emb)
        
                faiss_ids_np = np.array(new_to_add).astype("int64")
                ordered_embeddings_np = np.array(ordered_embeddings).astype('float32')
                if hasattr(faiss_index,'add_with_ids'):
                    faiss_index.add_with_ids(ordered_embeddings_np,faiss_ids_np)
                else:
                    faiss_index.add(ordered_embeddings_np)
        
        #so now faiss is updated, i have the steady mappings, steady deleted, steady_next_id | so i return these back

        return faiss_index,steady_mappings,steady_deleted,steady_next_faiss_id


            

                    
    def run_committed(self,checkpoint_mappings:Dict[str,Any],checkpoint_deleted:Set[Any],checkpoint_next_faiss_ids:int,records:List[WALRecord],committed:Set[Any]):

        steady_mappings = checkpoint_mappings.copy()
        print("first steady:",steady_mappings)
        steady_deleted = checkpoint_deleted.copy()
        steady_next_faiss_ids = checkpoint_next_faiss_ids
        new_faiss_ids = set()

        for rec in records:
            opid = rec.data.get("operation_id",None)

            if not opid or opid not in committed:
                continue

            if rec.record_type == RecordType.INSERT:
                faiss_ids = rec.data.get("faiss_ids",[])
                mongo_ids = rec.data.get("mongo_ids",[])
                obj_mongo_ids = self.convert_to_ObjectId(mongo_ids)

                for fid,mid in zip(faiss_ids,obj_mongo_ids):
                    steady_mappings[fid] = mid
                    new_faiss_ids.add(fid)

                    if fid in steady_deleted:
                        steady_deleted.remove(fid)
                    else:
                        steady_next_faiss_ids+=1
                    # steady_deleted.discard(fid)

            elif rec.record_type == RecordType.DELETE:
                faiss_ids = rec.data.get("faiss_ids",[])
                for fid in faiss_ids:
                    steady_mappings.pop(fid,None)
                    new_faiss_ids.discard(fid)
                    steady_deleted.add(fid) 
        return steady_mappings,new_faiss_ids, steady_deleted,steady_next_faiss_ids



    def run_through(self,records:List[WALRecord], index_ids_per_opid:Dict[str,Any],committed:Set[Any],uncommitted:Set[Any]):
        """
        Method to sequentially run through all operations and linearly:
        - add onto the checkpointed faiss index , or delete from it
        - delete data from mongodb or add data back from uncommited operations
        - reach a steady state to just before the crash occurred
        """
        mapper = {
        }

        for record in records:
            """this can be a begin, insert,delete,update_delete,commit"""
            opid = record.data.get("operation_id",None)
            
            if not opid or opid not in committed:
                continue

            if record.record_type == RecordType.BEGIN_TXN:
                continue

            elif record.record_type == RecordType.INSERT:
                #this means that faiss is to be updated with the embeddings from the mongo ids(collect embeddings from mongo ids in mongodb) and faiss ids must be supplied directly
                #i need to get an array of faiss ids | embeddings to add to faiss
                #i also need to update the mapping (faiss_to_mongo_ids)
                # so i cant update sequentially because if user adds 1 then deletes 1 , 1 does not exist in mongodb and thus its embeddings dont exist, so i cant do anything

                faiss_ids = record.data.get("faiss_ids",[])
                mongo_ids = record.data.get("mongo_ids",[])
                mapper = dict(zip(faiss_ids,mongo_ids))







    def _rollback_transaction(self, mongo_ids: List[str], vector_store_state):
        docs = list(self.mongodb_collection.find( {"_id": {"$in": mongo_ids}} ))
        
        if not docs:
            return
        
        logger.info(f"Rolling back {len(docs)} documents")
        
        result = self.mongodb_collection.delete_many({"_id": {"$in": mongo_ids}})
        logger.info(f"Deleted {result.deleted_count} documents")