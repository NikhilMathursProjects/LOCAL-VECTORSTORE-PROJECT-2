from __future__ import annotations
import logging
from typing import (
    TYPE_CHECKING,
    Annotated,
    Generator,
    Callable,
    Optional,
    Iterable,
    TypeVar,
    Tuple,
    Union,
    List,
    Dict,
    Any,
)
import os
import json
import uuid
import math
import faiss
import time
import datetime
import threading
import numpy as np
import pandas as pd
from bson import BSON
from pathlib import Path
from pymongo import UpdateOne
from datetime import datetime
from bson import ObjectId,encode
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor, as_completed

from langchain_core.documents import Document
from langchain_core.embeddings import Embeddings
from langchain_core.vectorstores import VectorStore

from core.wal.wal_manager_binary import WALManager
from core.wal.recovery_manager import RecoveryManager
from core.events.event_emitter import EventEmitter
from core.events.decorators import traced_operation,traced_step
from core.metadata.metadata_manager import MetadataManager
from core.metadata.snapshot_manager import SnapshotManager
# from wal_timer import wal_tracer

if TYPE_CHECKING:
    from pymongo.collection import Collection

logger = logging.getLogger(__name__)
DEFAULT_INSERT_BATCH_SIZE = 100
MongoDBDocumentType = TypeVar("MongoDBDocumentType", bound=Dict[str, Any])

#embedding pool helpers | so a user can reuse the same embedding model with copy on write on LINUX ONLY | for windows im using threads
#ONLY LINUX --------------------
_embedding_pools: Dict[tuple, ProcessPoolExecutor] = {}
_pool_registry_lock = threading.Lock()
_worker_embedder = None #global process embedder


def _init_worker(embedder_params: dict):
    """
    Runs once per subprocess when the pool starts.
    Reconstructs the embedder from serializable params.
    """
    global _worker_embedder

    class_module = embedder_params.pop("_class_module")
    class_name   = embedder_params.pop("_class_name")

    import importlib
    module = importlib.import_module(class_module)
    EmbedderClass = getattr(module, class_name)

    _worker_embedder = EmbedderClass(**embedder_params)


def _embed_batch_worker_process(texts: list) -> list:
    """
    Runs in a subprocess. Model is already loaded by _init_worker.
    Returns a list of embedding lists (plain Python, pickle-safe).
    """
    start = time.perf_counter()
    embedding = _worker_embedder.embed_documents(texts)
    print(f"embedding docs in :{time.perf_counter() - start}")
    return embedding



def _get_embedder_params(embedder) -> dict:
    """Extract pickle-safe reconstruction params from a Langchain embedder."""
    import pickle
    params = {
        "_class_module": type(embedder).__module__,
        "_class_name":   type(embedder).__name__,
    }
    for attr in ["model_name", "model", "model_kwargs", "encode_kwargs",
                 "cache_folder", "api_key", "base_url", "deployment"]:
        val = getattr(embedder, attr, None)
        if val is not None:
            try:
                pickle.dumps(val)
                params[attr] = val
            except Exception:
                pass
    return params

#ONLY LINUX ----------------

def _embed_batch_worker_thread(texts: list, embedder) -> list:
    """
    Used by ThreadPoolExecutor on Windows.
    The embedder object is passed directly — no pickling needed.
    PyTorch releases the GIL during inference so threads run in parallel.
    """
    start = time.perf_counter()
    embedding = embedder.embed_documents(texts)
    print(f"embedding docs in :{time.perf_counter() - start}")
    return embedding

#OS CHECKER
def _is_windows() -> bool:
    return os.name == 'nt' or sys.platform == 'win32' or sys.platform =='win64'


def _get_or_create_pool(embedder_params: dict, max_workers: int, embedder=None):
    """
    On Windows: returns a ThreadPoolExecutor (shared model, no spawning). pool = ThreadPoolExecutor
    On Linux:   returns a ProcessPoolExecutor (separate processes, fork/spawn). pool = ProcessPoolExecutor
    """
    
    pool_key = (
        embedder_params.get("_class_name"),
        embedder_params.get("model_name", ""),
        max_workers,
        "thread" if _is_windows() else "process",
    )
    with _pool_registry_lock:
        if pool_key not in _embedding_pools:
            if _is_windows():
                # Threads: no subprocess overhead, GIL released during PyTorch ops
                pool = ThreadPoolExecutor(max_workers=max_workers)
            else:
                # Processes: true parallelism on Linux via fork
                pool = ProcessPoolExecutor(
                    max_workers=max_workers,
                    initializer=_init_worker,
                    initargs=(dict(embedder_params),),
                )
            _embedding_pools[pool_key] = pool
        return _embedding_pools[pool_key]


def normalize_embeddings(embeddings: Any, expected_len: int) -> List[List[float]]:
    """
    Convert user-provided embeddings into a plain Python list of lists
    with shape (expected_len, embedding_dim).
    """
    if embeddings is None:
        return None

    # 1. Handle pandas Series/DataFrame
    if isinstance(embeddings, (pd.Series, pd.DataFrame)):
        arr = embeddings.to_numpy()
    # 2. Handle already a list/array-like
    else:
        arr = np.asarray(embeddings)

    # 3. Ensure 2D shape
    if arr.ndim == 1:
        # Single embedding? Replicate it? Or assume it's one embedding per text?
        # Usually a single 1D array means the user passed a single vector.
        # But we expect shape (len(texts), dim). We'll treat it as one embedding.
        if expected_len == 1:
            arr = arr.reshape(1, -1)
        else:
            raise ValueError(
                f"Embeddings array is 1D but {expected_len} texts were provided. "
                "Expected shape ({expected_len}, embedding_dim)."
            )
    elif arr.ndim != 2:
        raise ValueError(f"Embeddings must be 1D or 2D, got {arr.ndim}D")

    # 4. Check length matches
    if arr.shape[0] != expected_len:
        raise ValueError(
            f"Embeddings length ({arr.shape[0]}) does not match texts length ({expected_len})"
        )

    # 5. Convert to list of lists (for easy batching and downstream use)
    return arr.tolist()


#FAISS index creation helper functions
def euclid_flat_faiss(dimensions:int,*kwargs: Any):
    """Returns a FAISS Flat Euclidean index (exact search)."""
    index = faiss.IndexFlatL2(dimensions)
    index = faiss.IndexIDMap(index)
    return index

def euclid_hnsw_faiss(
        dimensions:int,
        neighbours:int=32, 
        efSearch:int=64, 
        efConstruction:int=200
    ):
    """Returns a FAISS HNSW index with Euclidean distance."""
    index = faiss.IndexHNSWFlat(dimensions, neighbours, faiss.METRIC_L2)
    index.hnsw.efSearch = efSearch
    index.hnsw.efConstruction = efConstruction
    index = faiss.IndexIDMap(index)
    return index

def dot_flat_faiss(dimensions,*kwargs:Any):
    """Returns a FAISS Flat index with Dot Product (exact search)."""
    index=faiss.IndexFlat(dimensions, faiss.METRIC_INNER_PRODUCT)
    index = faiss.IndexIDMap(index)
    return index

def dot_hnsw_faiss(
        dimensions:int, 
        neighbours:int=32, 
        efSearch:int=64, 
        efConstruction:int=200
    ):
    """Returns a FAISS HNSW index with Dot Product."""
    index = faiss.IndexHNSWFlat(dimensions, neighbours, faiss.METRIC_INNER_PRODUCT)
    index.hnsw.efSearch = efSearch
    index.hnsw.efConstruction = efConstruction
    index = faiss.IndexIDMap(index)
    return index

def cosine_flat_faiss(dimensions,**kwargs:Any):
    """Returns a FAISS Flat index with Cosine similarity (via inner product)."""
    index=faiss.IndexFlat(dimensions, faiss.METRIC_INNER_PRODUCT)
    index = faiss.IndexIDMap(index)
    return index

def cosine_hnsw_faiss(
        dimensions:int, 
        neighbours:int=32, 
        efSearch:int=64, 
        efConstruction:int=200
    ):
    """Returns a FAISS HNSW index with Cosine similarity."""
    index = faiss.IndexHNSWFlat(dimensions, neighbours, faiss.METRIC_INNER_PRODUCT)
    index.hnsw.efSearch = efSearch
    index.hnsw.efConstruction = efConstruction
    index = faiss.IndexIDMap(index)
    return index

# FAISS index map
faiss_creator = {
    'euclidean': {
        'flat': euclid_flat_faiss,
        'hnsw': euclid_hnsw_faiss,
    },
    'dot': {
        'flat': dot_flat_faiss,
        'hnsw': dot_hnsw_faiss,
    },
    'cosine': {
        'flat': cosine_flat_faiss,
        'hnsw': cosine_hnsw_faiss,
    }
}

valid_params=['metric','index_type','index_params','efSearch','efConstruction','neighbours','dimensions']
def is_param_valid(param:str)->bool:
    if param in valid_params:
        return True
    return False

def convert_to_ObjectId(ids:Optional[List[str]]=None)->List[ObjectId]:
    if not ids:
        return None
    object_ids=list(map(ObjectId,ids))
    return object_ids

class MongoDBLocalVectorSearch(VectorStore):
    """`MongoDB Local Vector Search` vector store.
    To use, install:
    - the ``pymongo`` python package
    - the ``bson`` python package
    - the ``os`` python package
    - the ``numpy`` python package
    - the ``faiss-cpu`` or ``faiss-gpu`` python package
    - A MongoDB connection

    Example:
        .. code-block:: python
            from langchain_community.vectorstores import MongoDBLocalVectorSearch
            from langhchain_community.embeddings.openai import OpenAIEmbeddings
            from pymongo import MongoClient

            mongo_client=MongoClient('<Mongo_URI_Connection_String>')
            collection=mongo_client['<database_name>']['<collection_name>']
            embedder=OpenAIEmbeddings()
            vectorstore=MongoDBLocalVectorStore(collection,embedder)
        ..

    This vector store will enable a developer to simulate Atlas vector store in their local testing server. """

    @traced_operation("initialize VS class")
    def __init__(
            self,
            index_id, #uuid /ObjectId
            collection: Collection[MongoDBDocumentType],
            embedder_model: Optional[Embeddings] = None,
            *,
            index_name:str='default',
            text_key:str='text',
            embedding_key:str='embedding',
            faiss_config: Optional[Dict[str, Any]] = None,
            **kwargs
    ):
        """Args:
            collection: The MongoDB collection that we add data to.
            embedder_model: The embedding model used.
            index_name: Name of the vector search index.
            text_key: MongoDB field that contains data for each document.
            embedding_key: MongoDB field that contains the embedded data for the documents.
            faiss_config: FAISS configuration('metric': The similarity score to use, 'index_type': The type of FAISS index to use)
            next_faiss_id
        """
        self._index_id=index_id
        self._collection=collection
        self._embedder_model=embedder_model
        self._index_name=index_name
        self._text_key=text_key
        self._embedding_key=embedding_key
        self._faiss_config = faiss_config or {
            'metric': 'euclidean',
            'index_type': 'hnsw'
        }
        self._dimensions=kwargs.get("dimensions",364)
        #Initializes the index to none and the faiss_to_mongo id mapping to an empty dict
        self._faiss_index: Any = None #faiss index
        self._faiss_to_mongo_id: Dict[str|Any] = {} #id mapping dict
        self._deleted_faiss_ids=set() #all deleted ids dict
        self._next_faiss_id: int=0 #helper variable for data insertion
        self._index_metadata:Dict={
            "next_faiss_id":self._next_faiss_id,
            "faiss_config":self._faiss_config
        }
        #for a user to apply a max workers for the embedding process, otherwise it will spawn it on its own
        self._max_embed_workers = kwargs.get("max_embed_workers", None) 

        # self._total_embeddings:int=0 #helper for ivf training
        self.db = self._collection.database
        self.db_name=self.db.name
        self.coll_name=self._collection.name

        #for visibility and debugging WEBSOCKET
        oplog_file_name=f"oplog_{self.db.name}_{self._collection.name}_{self._index_id}.jsonl"
        self.oplog_dir=Path(f"logs/operation_logs")
        self.oplog_dir.mkdir(parents=True,exist_ok=True)

        self.syslog_file = "logs/system_logs/syslog.jsonl"
        self.oplog_file="logs/operation_logs/"+oplog_file_name

        #init components 
        self.events = EventEmitter()
        self.metadata = MetadataManager()

        #for WAL 
        wal_path = f"logs/wal/{self.db_name}_{self.coll_name}_{self._index_id}.wal"
        self.wal = WALManager(wal_path)

        #ADD TO RECOVERY
        
            
        # if not self._embedder_model:
        #     self._no_embedder_init_faiss_index(dimensions=self._dimensions)
        

        #for snapshot [persistence]
        self.snapshot_dir=f"snapshots/snapshot_{self.db.name}_{self._collection.name}_{self._index_id}"
        self.snapshot_manager=SnapshotManager(
            snapshot_dir=self.snapshot_dir,
            wal=self.wal,
            metadata_manager=self.metadata,
            dbname=self.db_name,
            collname=self.coll_name,
            index_id=self._index_id,
            faiss_index=self._faiss_index,
            faiss_to_mongo_id=self._faiss_to_mongo_id,
            deleted_ids_set=self._deleted_faiss_ids,
            index_metadata=self._index_metadata
        )

        #for recovery | ON STARTUP | ON CRASH
        class_metadata = self._faiss_config
        class_metadata.update({"embedding_key":self._embedding_key})
        # print(class_metadata)
        self.recovery = RecoveryManager( 
            wal_path=wal_path, 
            mongodb_collection=self._collection, 
            snapshot_manager=self.snapshot_manager,
            class_metadata=class_metadata
        )

        key = f"{self.db_name}.{self.coll_name}.{self._index_id}"
        snapshot_metadata = self.metadata.get(index_id=self._index_id) #very imp
        # print(snapshot_metadata)

        if snapshot_metadata["total_snapshots"]==0:
            self._initialize_faiss_index()
        
        if snapshot_metadata["total_snapshots"]>0:
            self.load_faiss() #which updates all my variables related  |  loads most recent snapshot
            output = self.recovery.recoverer(index_type=self._faiss_config["index_type"],faiss_index=self._faiss_index,checkpoint_mappings=self._faiss_to_mongo_id,checkpoint_deleted=self._deleted_faiss_ids,checkpoint_next_faiss_ids=self._next_faiss_id) #which loads the index from checkpoint and recovers the index and other metadata to safe state just before the crash
            print(type(output))
            self._faiss_index, self._faiss_to_mongo_id,self._deleted_faiss_ids,self._next_faiss_id = output
            print("completed recovery")
            self.save_faiss()
            print("saving")

    # @traced_operation
    def _no_embedder_init_faiss_index(self,dimensions:int=364):
        """
        init when no embedder model provided
        """
        #Gets the metric,index_type from the config
        metric=self._faiss_config.get('metric','cosine')
        index_type=self._faiss_config.get('index_type','flat')

        if metric not in faiss_creator or index_type not in faiss_creator[metric]:
            raise ValueError(f"Unsupported Faiss metric:{metric} or index_type: {index_type}")
        
        index_params=self._faiss_config.get('index_params',{})

        #removing duplicate dimensions
        params_copy=dict(index_params)
        params_copy.pop('dimensions',None)

        for param in params_copy:
            if not is_param_valid(param):
                raise ValueError(f"Invalid FAISS parameter: {param}. Valid parameters are: {valid_params}")
        self._faiss_index=faiss_creator[metric][index_type](dimensions,**params_copy)

    @traced_operation("initialize faiss index")
    def _initialize_faiss_index(self):
        """
        Initializes the FAISS index based on the current configuration(faiss_config)
        """
        sample_embedding=self._embedder_model.embed_query('sample_query')
        dimensions=len(sample_embedding)
        #Gets the metric,index_type from the config
        metric=self._faiss_config.get('metric','cosine')
        index_type=self._faiss_config.get('index_type','flat')

        if metric not in faiss_creator or index_type not in faiss_creator[metric]:
            raise ValueError(f"Unsupported Faiss metric:{metric} or index_type: {index_type}")
        
        index_params=self._faiss_config.get('index_params',{})

        #removing duplicate dimensions
        params_copy=dict(index_params)
        params_copy.pop('dimensions',None)

        for param in params_copy:
            if not is_param_valid(param):
                raise ValueError(f"Invalid FAISS parameter: {param}. Valid parameters are: {valid_params}")
        self._faiss_index=faiss_creator[metric][index_type](dimensions,**params_copy)
        self.save_faiss()
        # self._requires_training = 'ivf' in index_type

    @traced_operation("loading recent snapshot")
    def load_faiss(
            self,
    ):
        """
        Loads the faiss index to the class variable and the id mapping from disk.
        """
        print("loading!!")
        snapshot_data=self.snapshot_manager.load_recent_snapshot()
        if not snapshot_data:
            return {"error":"couldnt load snapshot"}
        if "error" in snapshot_data:
            return {"error":snapshot_data["error"]}
        self._faiss_index=snapshot_data["faiss_index"]
        self._faiss_to_mongo_id=snapshot_data["faiss_to_mongo_id"]
        self._deleted_faiss_ids=snapshot_data["deleted_ids"]
        self._next_faiss_id=snapshot_data["next_faiss_id"]
        snapshot_id=snapshot_data["snapshot_id"]
        return {"success":f"snapshot {snapshot_id} loaded"}
    
    
    @traced_operation("creating snapshot")
    def save_faiss(
            self,
    ):
        """Saves FAISS index and id mapping to disk.
        """
        create_snapshot_data=self.snapshot_manager.create_snapshot(
            faiss_index=self._faiss_index,
            faiss_to_mongo_id=self._faiss_to_mongo_id,
            deleted_ids_set=self._deleted_faiss_ids,
            index_metadata={
                "next_faiss_id":self._next_faiss_id,
                "faiss_config":self._faiss_config
            }
        )
        
        if "error" in create_snapshot_data:
            return create_snapshot_data["error"]
        self.wal.checkpoint(
            snapshot_record=create_snapshot_data
        )
        return create_snapshot_data

    @property
    def embedder(self)->Embeddings:
        return self._embedder_model

    @classmethod
    def from_connection_string(
        cls,
        connection_string:str,
        namespace:str,
        embedder:Embeddings,
        **kwargs: Any
    ):
        """
        Constructs a `MongoDBLocalVectorSearch` vector store using a Mongo URI, `db.collection` namespace and an embedder.
        
        Args:
            connection_string: A valid MongoDB connection URI.
            namespace: A valid MongoDB namespace (database and collection).
            embedding: The text embedding model to use for the vector store.

        Returns:
            A new MongoDVLocalVectorSearch instance.


        """
        try:
            from importlib.metadata import version
            from pymongo import MongoClient
            from pymongo.driver_info import DriverInfo
        except ImportError:
            raise ImportError(
                "Could not import pymongo, install it with:" 
                "`pip install pymongo`."
            )
        client:MongoClient=MongoClient(
            connection_string,
            driver=DriverInfo(name="langchain",version=version('langchain')),
        )
        db_name,collection_name=namespace.split('.')
        collection=client[db_name][collection_name]
        return cls(collection,embedder,**kwargs)


    
    #im thinking that instead of updating on every batch of data inserted,
    #ill just update(train) the faiss ivf index at the end of all inserts
    @traced_operation("adding texts")
    def add_texts(
            self,
            texts:Iterable[str],
            metadatas:Optional[List[Dict[str,Any]]]=None,
            updating:bool = False,
            **kwargs:Any
    )->List:
        """ This helps batch insertion of text
            Batching Text for a specified or default size to insert into the collection.
            Batched list of text is embedded and inserted into the MongoDB collection

            Args:
                texts: Iterable of strings to add to the vectorstore.
                metadatas: Optional list of metadatas associated with the texts.
                batch_size: Optional integer for size of data to be inserted at a time (Default=100).

            Returns:
                List of ids from adding the texts into the vectorstore.
        """ 
        operation_id =  kwargs.get("operation_id",f"op_insert_{uuid.uuid4().hex[:8]}")
        if not updating:
            self.wal.begin_transaction(operation_id=operation_id)

        texts = list(texts)
        _metadatas:Union[List|Generator] = metadatas or [{} for _ in texts]
        embeddings = normalize_embeddings(kwargs.get("embeddings"), len(texts))


        cpu_count = os.cpu_count() or 1
        max_cap = math.ceil(cpu_count / 2) if not _is_windows() else min(cpu_count, 4)
        # max_cap = math.ceil(cpu_count / 2) 
        # max_cap = 4
        max_workers = min(
            kwargs.get("max_embed_workers", None) or getattr(self, "_max_embed_workers", None) or max_cap,
            max_cap, 
        )

        #REMEMBER TO CHANGE THIS SO THAT IT BATCHES LARGE AMOUNTS AND THEN INSERTS 
        #ALSO RTEMEMBER TO WRITE TO THE WAL AND COMMIT FOR EVERY BATCH SIZE INSERTS 
        #BECAUSE DATA CONSISTENCY IS IMPORTANT AND EACH BATCH SHOULD BE TREATED LIKE A TRANSACTION

        batch_size = kwargs.get("batch_size", min(1000, max(100, len(texts) // (max_workers * 2))))
        # batch_size=max(100, math.ceil(len(texts) // 100))
        total_batches = math.ceil(len(texts) / batch_size)
        max_workers = min(max_workers, total_batches)

        text_batches = [texts[i : i + batch_size]     for i in range(0, len(texts), batch_size)]
        meta_batches = [_metadatas[i : i + batch_size] for i in range(0, len(_metadatas), batch_size)]
        if embeddings is not None: 
            embedding_batches = [
                embeddings[i : i + batch_size]
                for i in range(0, len(embeddings), batch_size)
            ]
            print(f"batch lengths , text:{len(text_batches)} and embeddings:{len(embedding_batches)}")
        else:
            embedding_batches = [None] * len(text_batches)

        embedder_params = _get_embedder_params(self._embedder_model)
        embedder = self._embedder_model  # direct reference for thread path
        try:
            if embeddings is not None or max_workers <= 1 or total_batches == 1:
                # Sequential insertion path (covers both pre‑embedded and small workloads)
                result_ids = []
                for batch_num, (tb, mb, emb) in enumerate(
                    zip(text_batches, meta_batches, embedding_batches), start=1
                ):
                    result_ids.extend(
                        self.insert_texts(
                            texts=tb,
                            metadatas=mb,
                            embeddings=emb,          # will be None if not provided
                            batch_number=batch_num,
                            total_batches=total_batches,
                            operation_id=operation_id,
                            updating=updating,
                        )
                    )
                if not updating:
                    self.wal.commit_transaction(operation_id=operation_id)
                return result_ids
            else:
                #-----Parallel embedding path -------------------
                pool = _get_or_create_pool(embedder_params, max_workers, embedder)

                result_ids = []

                if _is_windows():
                    future_to_batch = {
                        pool.submit(_embed_batch_worker_thread,tb,embedder) : (idx,tb,mb) 
                        for idx, (tb,mb) in enumerate(zip(text_batches,meta_batches))
                    }
                else:
                    # Submit all batches at once. The pool queues them — workers
                    # pick up tasks as they finish previous ones.
                    future_to_batch = {
                        pool.submit(_embed_batch_worker_process, tb): (idx, tb, mb)
                        for idx, (tb, mb) in enumerate(zip(text_batches, meta_batches))
                    }

                #insert each batch the moment its complete
                # embeddings are ready,the other batches keep embedding in parallel
                starter = time.perf_counter()
                for future in as_completed(future_to_batch):
                    print("START OF FUTURE",time.perf_counter()-starter)
                    starter = time.perf_counter()

                    start = time.perf_counter()
                    idx, tb, mb = future_to_batch[future]
                    resultwait = time.perf_counter()
                    embeddings = future.result()  # raises if worker threw
                    print(f"time to get the embeddings : {time.perf_counter()-resultwait}")
                    uno_completion_time = time.perf_counter()
                    result_ids.extend(self.insert_texts(
                        texts        = tb,
                        metadatas    = mb,
                        embeddings   = embeddings,      # pre-computed, skip re-embedding
                        batch_number = idx + 1,
                        total_batches= total_batches,
                        operation_id = operation_id,
                        updating     = updating,
                    ))
                    del future_to_batch[future]
                    if future in future_to_batch:
                        print("FUTURE NOT DELETED, MEMORY NOT SAVED")
                    print(f"1 insertion time : {time.perf_counter() - uno_completion_time}")
                    print("1 FULL ",time.perf_counter()-start)

            if not updating:
                self.wal.commit_transaction(operation_id=operation_id)
            return result_ids   

        except Exception:
            self.wal.abort_transaction(operation_id=operation_id)
            raise




    def insert_texts(
            self,
            texts:List[str],
            metadatas:List[Dict[str,Any]],
            updating:bool = False,
            **kwargs
    )->List:
        if not texts:
            return []
        # operation_id=ObjectId()
        operation_id=kwargs.get("operation_id")
        batch_number=kwargs.get("batch_number")
        batch_size=kwargs.get("batch_size")
        total_batches=kwargs.get("total_batches")
        embeddings = kwargs.get("embeddings")

        print(f"INSERT TEXTS , TEXT LEN:{len(texts)}")
        print("creating embeddings")
        embed_start = time.time()
        if embeddings is None:
            embeddings=self._embedder_model.embed_documents(texts) #automatically embed the texts
        
        if not isinstance(embeddings, np.ndarray):
            embeddings_np = np.array(embeddings, dtype=np.float32)
        else:
            embeddings_np = embeddings.astype(np.float32, copy=False)

        print("completed embeddings:",time.time()-embed_start)

        if self._faiss_config.get('metric')=='cosine':
            faiss.normalize_L2(embeddings_np)

        #----------------------BUILDING FAISS IDS WITH RE USING DELETED IDS--------------------
        faiss_ids=[]
        if hasattr(self._faiss_index,'add_with_ids') and hasattr(self._faiss_index,"remove_ids") and self._faiss_config["index_type"] != 'hnsw':
            print("reusing ids:")
            while self._deleted_faiss_ids and len(faiss_ids)<len(texts):
                reused_id=self._deleted_faiss_ids.pop()
                # print("reused_id:",reused_id)
                faiss_ids.append(reused_id)

        remaining_length=len(texts)-len(faiss_ids)
        
        if remaining_length>0:
            if self._faiss_to_mongo_id:
                start_index=max(self._next_faiss_id,max(self._faiss_to_mongo_id.keys())+1)
            else:
                start_index=self._next_faiss_id
            new_ids=np.arange(start_index,start_index+remaining_length).astype('int64')
            faiss_ids.extend(new_ids)
            self._next_faiss_id=start_index+remaining_length
        faiss_ids=np.array(faiss_ids).astype('int64')
        print("completed faiss ids creation")
        if embeddings_np.shape[0] != len(faiss_ids):
            raise ValueError("Embedding count and FAISS ID count mismatch.")
        #---------------------------------------------------------------INSERTING DATA--------------------------------------------------------------------------
        
        #inserting all old and new ids int the db with the new text,metadata etc.
        #the old ids are now re used here, but
        inserting=[]
        for i,(text,metadata,embedding) in enumerate(zip(texts,metadatas,embeddings)):
            doc = {
                self._text_key: text,
                self._embedding_key: embedding,
                **metadata,
                'faiss_id': int(faiss_ids[i]),
                'state' : 'ACTIVE'
            }
            inserting.append(doc)
        #inserting the data
        print("inserting the docs")
        mongo_insert_time = time.perf_counter()
        insertion_result=self._collection.insert_many(inserting)
        print(f"inserted into mongo in {time.perf_counter()-mongo_insert_time}")
        
        if hasattr(self._faiss_index,'add_with_ids'):
            self._faiss_index.add_with_ids(embeddings_np,faiss_ids)
        else:
            logger.warning(f"FAISS index {self._faiss_config['index_type']} does not support add_with_ids, adding the ids normally")
            self._faiss_index.add(embeddings_np)
        #we always save the ids to the mapping dict after insertion
        print("added to faiss")
        result_ids=[]
        for i,inserted_id in enumerate(insertion_result.inserted_ids):
            faiss_id=int(faiss_ids[i])
            self._faiss_to_mongo_id[faiss_id]=inserted_id #this is an OBJECTID
            result_ids.append(str(inserted_id))
        print("updated the mappings")
        # if not updating:
        self.wal.log_insert(
            operation_id=operation_id,
            batch_num=batch_number,
            mongo_ids=result_ids,
            faiss_ids=faiss_ids
        )
        print("wal updated")
        return result_ids #STRINGS NOT OBJECT ID



    def queryfilter(
            self,
            query:Dict[str,Any]
    )->Tuple[List[int],List[str]]:
        """
        Helper function to get the faiss ids and document ids for any query on the db.
        """
        #returns the faiss ids and mongodb _ids for the query
        docs=list(self._collection.find(query,{'_id':1,'faiss_id':1}))
        
        faiss_ids= [int(doc['faiss_id']) for doc in docs]
        mongo_ids=[str(doc['_id']) for doc in docs]
        if len(faiss_ids)!=len(mongo_ids):
            raise ValueError("Mismatch between length of faiss ids and mongo ids found by queryfilter().")
        return faiss_ids,mongo_ids

    """
    WAL
    UPDATE BEGIN OPID 1
    -----DELETE,
    LOG UPDATE DELETE (FAISS IDS[], MONGO IDS[],DELETED RECORDS[{}])
    --------
    CRASH here, then rollback the delete, if crash in delete func, no issue, if after delete then add, it will still rollback the delete function
    -----ADD
    LOG UPDATE ADD (FAISS IDS[], MONGO IDS[])
    crash before commit written, it will rollback too
    """


    @traced_operation("deleting texts")
    def delete(
        self,
        query: Optional[Dict[str, Any]] = None,
        ids: Optional[List[ObjectId]] = None,
        updating:bool = False,
        **kwargs: Any
    ) -> Tuple:
        """
        Deletes documents with proper isolation using operation IDs.
        
        Returns:
            Dict with 'deleted_count' and 'deleted_ids'
        """
        operation_id =kwargs.get("operation_id",f"op_delete_{uuid.uuid4().hex[:8]}")
        if not updating:
            self.wal.begin_transaction(operation_id=operation_id)
        try:
            if not query and not ids:
                raise ValueError("Must provide either query or ids")
            
            #dont write to the wal if updating is true
            #only write once both delete and add are completd and we come back to update, where we then commit, more advanced version can be applied by actually logging both delete and add, but it means changing some data written to wal when we do begin,commit,insert,delete.
            #too much extra work
            # Build query
            faiss_ids_to_delete = []
            mongo_ids = []
            
            if ids:
                id_query = {'_id': {'$in': ids}}
                faiss_ids_to_delete_ids, mongo_ids_id = self.queryfilter(id_query)
                faiss_ids_to_delete.extend(faiss_ids_to_delete_ids)
                mongo_ids.extend(mongo_ids_id)
            
            if query:
                faiss_ids_to_delete_query, mongo_query = self.queryfilter(query)
                faiss_ids_to_delete.extend(faiss_ids_to_delete_query)
                mongo_ids.extend(mongo_query)
            
            # Remove duplicates
            faiss_ids_to_delete = list(set(faiss_ids_to_delete))
            mongo_ids = list(set(mongo_ids))
            
            if not faiss_ids_to_delete or not mongo_ids:
                self.wal.commit_transaction(operation_id=operation_id)
                return []
            

            obj_mongo_ids = convert_to_ObjectId(mongo_ids)
            faiss_ids_np = np.array(faiss_ids_to_delete).astype('int64')
            
            deleted_records = self._collection.find(
                {
                    "_id": {"$in": obj_mongo_ids},
                }
            )
            for doc in deleted_records:
                doc["_id"] = str(doc["_id"])

            self.wal.log_delete(
                operation_id=operation_id,
                mongo_ids=mongo_ids,
                faiss_ids=faiss_ids_to_delete,
                deleted_records = list(deleted_records)
            )

            # STEP 1: Mark as DELETING with operation_id (FIXED) , so if it crashes before this, doesnt really matter cause we never did anything in completion
            self._collection.update_many(
                {"_id": {"$in": obj_mongo_ids}},
                {
                    '$set': {
                        'state': 'DELETING',
                        'delete_operation_id': operation_id,  # tag with this operation's ID
                        'delete_timestamp': datetime.utcnow()  # for debugging/cleanup
                    }
                }
            )
            
            # STEP 2: Remove from FAISS , doesnt really matter if it crashes here, cause same reason as above, and faiss will be updated from checkpoint
            if hasattr(self._faiss_index, 'remove_ids') and self._faiss_config["index_type"] != 'hnsw':
                self._faiss_index.remove_ids(faiss_ids_np)
            else:
                logger.warning(f"FAISS index {self._faiss_config['index_type']} does not support remove_ids. Marking IDs as deleted in memory, will have to refresh (perform stat analysis or manual refresh)")
            # if not updating:
            #     self._deleted_faiss_ids.update(faiss_ids_to_delete) 
            self._deleted_faiss_ids.update(faiss_ids_to_delete) 


            # STEP 3: Remove from mapping , also same as above for recovery
            for fid in faiss_ids_to_delete:
                if fid in self._faiss_to_mongo_id:
                    del self._faiss_to_mongo_id[fid]
            
            # STEP 4: Hard delete ONLY docs from THIS operation (FIXED), This is very important, cause if proc crashes before this, doesnt matter, 
            # but if it crashes after this delete and before the commit to wal, i will be cooked. 
            # so i first write to wal, then delete, it means that in my recovery , 
            # all i have to do is check for state : DELETING and i can remove them without any issues
            # #because in mongodb if i see state: DELETING , that means that there was an issue in deleting it, so i can go ahead and delete it considering that it was already marked for deletion 

            # VERY IMPORTANT
            #if it crashes here, doesnt matter => in the wal , i gather all deletes mongo ids, and check in mongodb
            #if they exist in mongodb with key("delete_operation_id") and the opid matches for that delete op, i will delete the record
            #if they dont exist in mongodb , all good, just move on. 
            #basically if the wal has said committed, and data is not deleted from mongodb, then i can go ahead and delete it. [wal contains faiss_deleted_id =[..] , mongo_id = [..] ]
            #if the wal doesnt commit, means that the delete many never happened, so we can leave all data uncommited, or choose to delete it [ wal can contain faiss_ids = [..], mongo_ids = [..] ]
            #since wal can contain the data, but it never commits, we must not delete from the db (safer this way i think)
            deletion_result = self._collection.delete_many({
                '_id': {'$in': obj_mongo_ids},           # NEW: Specific IDs
                'delete_operation_id': operation_id       # NEW: Only this operation's docs
            }) 

            if not updating:
                self.wal.commit_transaction(operation_id=operation_id)

            return (deletion_result,obj_mongo_ids,faiss_ids_to_delete)
        
        except Exception as e:
            self.wal.abort_transaction(operation_id=operation_id)
            raise


    @traced_operation("updating texts")
    #FOR UPDATES, CHANGE THE FUNCTIONALITY THAT COMPLETELY REPLACES METADATA WITH NONE, IF USER DOESNT PASS IT
    #THIS HAPPENS BECAUSE HERE METADATA IS PASSED AS NONE, AND WHEN WE DELETE THE INDEX, WE ARE NOT UPDATING METADATA TO BE THE DELTED ONE, AND THEN IT INSERTS INTO THE DB THE NONE METADATA
    #SO INSTEAD OF DIRECTLY DELETING, INSTEAD ACTUALLY UPDATE EACH ID THAT MATCHES IDS AND REPLACE ONLY THOSE THAT THE USER INPUTS FIGURE THIS OUT LATER. BUT MAIN IDEA WORKS
    def update(
            self,
            texts:List[str],
            metadatas:Optional[List[Dict[str,Any]]]=None,
            query:Optional[Dict[str,Any]]=None,
            ids:Optional[List[ObjectId]]=None,
            **kwargs:Any
    )->List:
        #either get existing opid, or create a new one
        operation_id=kwargs.get("operation_id",f"op_update_{uuid.uuid4().hex[:8]}") 
        self.wal.begin_transaction(operation_id=operation_id)
        deletion_result,deleted_mongo_ids,deleted_faiss_id=self.delete(
            query=query,
            ids=ids,
            operation_id=operation_id,
            updating=True,
            **kwargs
        ) #returns a dict acknowleding the delete, not the deleted ids 
        #if it commits the delete, then crashes, what will i do ?
        # print("return from deleted ids in update:", deleted_mongo_ids,deleted_faiss_id)
        added_ids=self.add_texts(
            texts=texts,
            metadatas=metadatas,
            operation_id=operation_id,
            updating=True,
            **kwargs
        )
        self.wal.commit_transaction(operation_id=operation_id)
        return added_ids


        

    # def update(
    #         self,
    #         texts:Optional[List[str]],
    #         query:Optional[Dict[str,Any]]=None,
    #         metadatas:Optional[List[Dict[str,Any]]]=None,
    #         ids:Optional[List[ObjectId]]=None,
    #         **kwargs:Any
    # )->List:
    #     """
    #     Updates the documents that match with the query / ids with the specified texts,metadata 
    #     """
        
    #     """Updates documents that match the query filter with new text and/or metadata.

    #         Args:
    #             query: A MongoDB query filter to identify documents to update.
    #             texts: Optional list of new texts to update the documents.
    #             metadatas: Optional list of new metadatas to update the documents.
    #             ids: Optional List of mongo ids to update with text,metadata.
            
    #         Returns:
    #             List of ids that were updated in the vectorstore.
    #     """

    #     #2 ways to update the faiss index and database
    #     """if faiss has the attribute to add with ids, then i can remove all ids that are to be removed, then add them back with the new embeddings
    #        so basically calling delete(query) then add_text(texts,metadatas)
           
    #        Otherwise i have to perform a delete for those ids, which means adding them into the deleted set and then remaking/adding data with new ids into the db 
    #        basically,

    #        update data(query):
    #         since no attr
    #         i have to delete the ids related to the query, can only add ids to delted set and skip over them if found in sim search
    #         then have to re add the data into the faiss index
    #     """
    #     _metadatas:Union[List|Generator]=metadatas or [{} for _ in texts]
    #     batch_size=kwargs.get('batch_size',DEFAULT_INSERT_BATCH_SIZE)
    #     faiss_ids_to_update=[]
    #     if ids:
    #         id_query={
    #             '_id':{
    #                 '$in':ids
    #             }
    #         }
    #         faiss_ids_to_update_ids,mongo_ids=self.queryfilter(id_query)
    #         faiss_ids_to_update.extend(faiss_ids_to_update_ids)
    #     if query:
    #         faiss_ids_to_update_query,mongo_query=self.queryfilter(query)
    #         faiss_ids_to_update.extend(faiss_ids_to_update_query)
    #     else:
    #         raise ValueError(f"Mongo query: '{query}' cannot be None while mongo ids: '{ids}' are also None, Remember to provide atleast 1 of them to update")
    #     if not faiss_ids_to_update:
    #         return []
        
    #     faiss_ids_to_update_np=np.array(faiss_ids_to_update).astype('int64')
    #     #updated_ids=[] #to return
    #     text_embeddings=self._embedder_model.embed_documents(texts) #all text embeddings
    #     if self._faiss_config.get('metric') == 'cosine':
    #         faiss.normalize_L2(text_embeddings)

    #     text_embeddings=np.array(text_embeddings).astype('float32')
    #     faiss_ids=[]
    #     if hasattr(self._faiss_index,'add_with_ids'):
    #         self._faiss_index.remove_ids(faiss_ids_to_update_np)
    #         self._faiss_index.add_with_ids(text_embeddings,faiss_ids_to_update_np)
    #         #dont have to change faiss_to_mongoid mapping since none of the faiss ids or mongoids are changing, only the data
    #         #and the vector in faiss is the only thing that changes essentially, which doesnt need remap
    #         #so i make no appends to faiss_ids arr
    #         faiss_ids=faiss_ids_to_update
    #     else:
    #         #Basically just delete and add again
    #         #add all faiss ids to be deleted into the deleted set
    #         self._deleted_faiss_ids.update(faiss_ids_to_update) #essentially marked as removed, so in sim search we skip these
    #         #must delete mapping right now
    #         #if i delete the mapping, i cannot re use it ofc so i need to make new mappings with new faiss ids but same mongo ids
    #         for fid in faiss_ids_to_update:
    #             del self._faiss_to_mongo_id[fid]
            
    #         remaining_length=len(faiss_ids_to_update)
    #         if self._faiss_to_mongo_id:
    #             start_index=max(self._next_faiss_id,max(self._faiss_to_mongo_id.keys())+1)
    #         else:
    #             start_index=self._next_faiss_id
    #         new_ids=np.arange(start_index,start_index+remaining_length).astype('int64')
    #         faiss_ids.extend(new_ids)
    #         self._next_faiss_id=start_index+remaining_length

    #         #add the embeddings into faiss
    #         self._faiss_index.add(text_embeddings)

    #         logger.warning("FAISS index does not support removing ids. Deleted ids will be ignored or replaced during search/inserts." \
    #         "It is recommended to re-train the index to maintain a good search experience.")
    
    #     for fid,mid in zip(faiss_ids,mongo_ids):
    #         self._faiss_to_mongo_id[fid]=mid
        
    #     updates=[]
    #     for mid, fid, text, embedding, metadata in zip(mongo_ids,faiss_ids,texts,text_embeddings,_metadatas):
    #         updates.append(
    #             UpdateOne(
    #                 {"_id": mid},
    #                 {"$set": {
    #                     self._text_key: text,
    #                     self._embedding_key: embedding,
    #                     **metadata,
    #                     "faiss_id": int(fid)
    #                 }}
    #             )
    #         )
    #     if updates:
    #         self._collection.bulk_write(updates, ordered=False)
    #     return mongo_ids
    




    @traced_operation("similarity search")
    def _similarity_search_with_score(
        self,
        query: str,
        query_embedding: Optional[List[float]] = None,
        k: int = 4,
        pre_filter_query:Optional[Dict[str,Any]] = None,
        post_filter_query: Optional[Dict[str, Any]] = None
    ) -> List[Tuple[Document, float]]:
        """Perform FAISS similarity search and return top-k (Document, score) tuples."""
        #ensure no error
        if self._faiss_index is None or not self._faiss_to_mongo_id:
            logger.warning("No FAISS index or mappings found; cannot perform search.")
            return []

        #query embedding
        query_embedding = np.array(
            query_embedding or self._embedder_model.embed_query(query),
            dtype='float32'
        ).reshape(1,-1)

        if self._faiss_config.get('metric') == 'cosine':
            faiss.normalize_L2(query_embedding)

        candidates = []
        if post_filter_query:
            overfetch_factor = self._faiss_config.get('overfetch_factor', 5)
            distances, indices = self._faiss_index.search(query_embedding, k * overfetch_factor)
            allowed_mongo_ids = None
            _, mids = self.queryfilter(post_filter_query)
            allowed_mongo_ids = set(mids)
            for dist, idx in zip(distances[0], indices[0]):
                if idx == -1 or idx not in self._faiss_to_mongo_id or idx in self._deleted_faiss_ids:
                    continue
                mongo_id = self._faiss_to_mongo_id[idx]
                if allowed_mongo_ids and mongo_id not in allowed_mongo_ids:
                    continue
                candidates.append((idx, mongo_id, dist))
                # if len(candidates) >= k * 2:  # safety cap
                #     break
        elif pre_filter_query:
            fids,mids=self.queryfilter(pre_filter_query)
            selector = faiss.IDSelectorBatch(fids)
            params = faiss.SearchParameters() # Or specific one like SearchParametersIVF
            params.sel = selector
            distances,indices=self._faiss_index.search(query_embedding,k,params=params)
            for dist, idx in zip(distances[0], indices[0]):
                if idx == -1 or idx not in self._faiss_to_mongo_id or idx in self._deleted_faiss_ids:
                    continue
                mongo_id = self._faiss_to_mongo_id[idx]
                candidates.append((idx, mongo_id, dist))
        else:
            if self._faiss_config["index_type"] == "hnsw":
                overfetch_factor = self._faiss_config.get('overfetch_factor', 5)
            distances,indices=self._faiss_index.search(query_embedding,k * overfetch_factor) if self._faiss_config["index_type"] == "hnsw" else self._faiss_index.search(query_embedding,k) 
            for dist, idx in zip(distances[0], indices[0]):
                if idx == -1 or idx not in self._faiss_to_mongo_id or idx in self._deleted_faiss_ids:
                    print(idx)
                    continue
                mongo_id = self._faiss_to_mongo_id[idx] #this is object id already
                candidates.append((idx, mongo_id, dist))
        
        print("ALL CANDIDATES",candidates)
        if not candidates:
            return []
        candidates=candidates[:k]
        print("TOP K CANDIDATES:",candidates)
        #batch fetching
        mongo_ids = [mid for _, mid, _ in candidates] #obj mongo id list
        # obj_mongo_ids = convert_to_ObjectId(mongo_ids)
        # print(obj_mongo_ids)
        docs = list(self._collection.find(
            {"_id": {"$in": mongo_ids}},
            {self._embedding_key: 0}
        ))
        doc_map = {doc["_id"]: doc for doc in docs} #object id : some doc
        print("DOC MAP:",doc_map)
        results = []
        for fid, mid, dist in candidates:
            doc = doc_map.get(mid)
            if not doc:
                continue
            text = doc.get(self._text_key, "")
            metadata = {
                k: v for k, v in doc.items()
                if k not in [self._text_key, self._embedding_key, "_id", "faiss_id"]
            }
            # [Document,Distance] 1_000_000 * 382 * 4 = 1.528GB
            results.append((Document(page_content=text, metadata=metadata), float(dist)))
            if len(results) >= k:
                break
        return results

    




    def similarity_search_with_score(
            self,
            query:str,
            query_embedding:List['float']=None,
            k:int=5,
            pre_filter_query:Optional[Dict[str,Any]] = None,
            post_filter_query: Optional[List[Dict[str,Any]]]=None,
        )->List[Tuple[Document,float]]:

            result=self._similarity_search_with_score(
                query=query,
                query_embedding=query_embedding,
                k=k,
                pre_filter_query=pre_filter_query,
                post_filter_query=post_filter_query
            )
            return result       




    def similarity_search(
            self,
            query:str,
            query_embedding:List['float']=None,
            k:int=5,
            pre_filter_query:Optional[Dict[str,Any]] = None,
            post_filter_query:Optional[List[Dict[str,Any]]]=None,
        )->List[Document]:
        result=self._similarity_search_with_score(
            query=query,
            query_embedding=query_embedding,
            k=k,
            pre_filter_query=pre_filter_query,
            post_filter_query=post_filter_query
        )
        return result
        # return result[0][0]
    


    @classmethod
    def from_texts(
        cls,
        texts: List[str],
        embedding: Embeddings,
        metadatas: Optional[List[Dict]] = None,
        collection: Optional[Collection[MongoDBDocumentType]] = None,
        **kwargs: Any,
    ) -> MongoDBLocalVectorSearch:
        """
        Constructs a `MongoDB Local Vector Store` vector store using raw documents.

        This is a user friendly interface that:
            1. Embeds the documents.
            2. Adds the documents to the provided MongoDB collection while keeping FAISS updated.
        
        This is intended to be a quick way to get started.

        Args:
            - texts: List of strings to add to the vectorstore.
            - metadatas: Optional list of metadatas associated with the texts.

        Example:
            .. code-block:: python
                from pymongo import MongoClient
                from langchain_community.vectorstores import MongoDBLocalVectorSearch
                from langchain_community.embeddings import OpenAIEmbeddings

                mongo_client = MongoClient("<CONNECTION STRING>")
                collection = mongo_client["<DATABASE_NAME>"]["<COLLECTION_NAME>"]
                embeddings = OpenAIEmbeddings()
                vectorstore = MongoDBLocalVectorSearch.from_texts(
                    texts,
                    embeddings,
                    metadatas=metadatas,
                    collection=collection
                )
            ..

        """
        if collection is None:
            raise ValueError("MongoDB `collection` can not be NULL/None, provide a valid `collection` parameter")
        vectorstore=cls(collection,embedding,**kwargs)
        vectorstore.add_texts(texts,metadatas=metadatas)
        return vectorstore
        
