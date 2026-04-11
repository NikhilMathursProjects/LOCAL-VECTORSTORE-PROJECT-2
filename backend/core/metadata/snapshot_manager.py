"""
Snapshot Manager for Index Persistence
"""

from core.wal.wal_manager_binary import WALManager
from core.metadata.metadata_manager import MetadataManager
from core.events.decorators import traced_operation
import faiss
import json
from typing import Any,Optional,Dict,Union
from bson import encode,ObjectId,BSON
from pathlib import Path
import uuid
from datetime import datetime

class SnapshotManager:
    """Manages Saving / Loading the index and metadata"""

    def __init__(
            self,
            snapshot_dir:str,
            wal:WALManager,
            metadata_manager:MetadataManager,
            dbname:str,
            collname:str,
            index_id:Any,
            faiss_index:Any=None,
            faiss_to_mongo_id:Dict[str,Any]={},
            deleted_ids_set:int=set(),
            index_metadata:Dict={}
        ):
        self.snapshot_dir=snapshot_dir
        self.wal=wal
        self.metadata_manager=MetadataManager()

        self.index_id=index_id
        self.dbname=dbname
        self.collname=collname
        
        snapshot_metadata=self.get_snapshot_metadata()
        # print("on start snapshot metadata:",snapshot_metadata)
        if not snapshot_metadata:
            #create the snapshot
            index_info={
                "database":dbname,
                "collection":collname,
                "index_id":index_id
            }
            #updates metadata
            self.metadata_manager.add(index_info=index_info)
            print("initializing snapshot")

            #creates snapshot
            self.create_snapshot(
                faiss_index=faiss_index,
                faiss_to_mongo_id=faiss_to_mongo_id,
                deleted_ids_set=deleted_ids_set,
                index_metadata=index_metadata,
                first=True
            )
            return 

        return


    def get_snapshot_metadata(self):
        snapshot_metadata=self.metadata_manager.get(index_id=self.index_id)
        return snapshot_metadata


    def create_snapshot(self,faiss_index,faiss_to_mongo_id,deleted_ids_set,index_metadata,first=False):
        print("creating snapshot first:",first)
        snapshot_id=uuid.uuid4().hex[:8]
        snapshot_path=f"{self.snapshot_dir}/snapshot_{snapshot_id}"
        print("snapshot_path:",snapshot_path)
        Path(snapshot_path).mkdir(exist_ok=True,parents=True) #always required to make the directory

        faiss_index_path=f"{snapshot_path}/faiss_index.index"
        faiss_id_map_path=f"{snapshot_path}/id_mapping.bson"
        deleted_ids_path=f"{snapshot_path}/deleted_ids.bson"
        index_metadata_path=f"{snapshot_path}/index_metadata.json"
        checkpoint_marker=f"{snapshot_path}/checkpoint.marker"

        try:
            faiss.write_index(faiss_index,faiss_index_path)
            with open(faiss_id_map_path,'wb') as f:
                mapped_ids={str(key):value for key,value in faiss_to_mongo_id.items()}
                f.write(BSON.encode(mapped_ids))
                f.close()
            with open(deleted_ids_path,"wb") as f:
                deleted_map={"deleted_ids":list(deleted_ids_set)}
                f.write(BSON.encode(deleted_map))
                f.close()
            with open(index_metadata_path,'w') as f:
                json.dump(index_metadata,f)
                f.close()
            print("completely written to path")
            #telling WAL that snapshot write is complete (basically write to wal CHECKPOINT)
            snapshot_update_time=datetime.utcnow().isoformat()
            snapshot_metadata={
                "snapshot_id":snapshot_id,
                "snapshot_path":snapshot_path,
                "last_update":snapshot_update_time
            }
            self.wal.checkpoint(
                snapshot_metadata
            )
            #write to metadata manager only if this is not the first time the snapshot is created (on first start)
            if not first:
                updates={
                    "snapshots":snapshot_metadata
                }
                # print("PRINT:",updates)
                self.metadata_manager.update(index_id=self.index_id,updates=updates)
            # return {
            #     "faiss_index":faiss_index,
            #     "faiss_to_mongo_id":faiss_to_mongo_id,
            #     "deleted_ids":deleted_ids_set,
            #     "next_faiss_id":index_metadata["next_faiss_id"],
            #     "snapshot_id":snapshot_id,
            #     "snapshot_path":snapshot_path
            # }
            return {"snapshot_path":snapshot_path,"snapshot_id":snapshot_id}
            # return {"success":f"snapshot {snapshot_id} stored at {snapshot_path}"}
        except Exception as e:
            return {"error":str(e)}

    @traced_operation("loading recent snapshot")
    def load_recent_snapshot(self):
        print("at load snap funct")
        snapshot_metadata=self.get_snapshot_metadata()
        # print("SNAPSHOT METADATA:",snapshot_metadata)
        if snapshot_metadata and snapshot_metadata["snapshots"]:
            recent_snapshot_metadata=snapshot_metadata["snapshots"][-1]
            # print("recent snapshot:",recent_snapshot_metadata)
            recent_snapshot_path=recent_snapshot_metadata["snapshot_path"]
            # print("recent snapshot path:",recent_snapshot_path)
            snapshot_path=Path(recent_snapshot_path)

            faiss_index_path=f"{snapshot_path}/faiss_index.index"
            faiss_id_map_path=f"{snapshot_path}/id_mapping.bson"
            deleted_ids_path=f"{snapshot_path}/deleted_ids.bson"
            index_metadata_path=f"{snapshot_path}/index_metadata.json"
            checkpoint_marker=f"{snapshot_path}/checkpoint.marker"

            try:
                faiss_index=faiss.read_index(faiss_index_path)
                with open(faiss_id_map_path,'rb') as f:
                    mapped_ids = BSON.decode(f.read())
                    faiss_to_mongo_id={int(key):value for key,value in mapped_ids.items()}
                    f.close()
                with open(deleted_ids_path,'rb') as f:
                    deleted_map=BSON.decode(f.read())
                    deleted_faiss_ids=set(deleted_map["deleted_ids"])
                    f.close()
                with open(index_metadata_path,'r') as f:
                    index_metadata=json.load(f)
                    next_faiss_id=index_metadata["next_faiss_id"]
                    print("next!!! faiss id:",next_faiss_id)
                    f.close()
                
                return {
                    "faiss_index":faiss_index,
                    "faiss_to_mongo_id":faiss_to_mongo_id,
                    "deleted_ids":deleted_faiss_ids,
                    "next_faiss_id":next_faiss_id,
                    "snapshot_id":recent_snapshot_metadata["snapshot_id"],
                }
            except Exception as e:
                return {
                    "error":str(e)
                }