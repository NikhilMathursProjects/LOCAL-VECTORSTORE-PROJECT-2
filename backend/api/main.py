from fastapi import FastAPI, HTTPException, Body
from pydantic import BaseModel
from fastapi.middleware.cors import CORSMiddleware

import os
# import bson
import json
import logging
from pymongo import MongoClient
from typing import (
    Any,
    List, 
    Dict, 
    Any, 
    Optional,
    )
from langchain_core.embeddings import Embeddings
import numpy as np
import hashlib


# Import the backend library
try:
    from backend.mongodb_local import MongoDBLocalVectorSearch
except ImportError:
    import sys
    sys.path.append(os.path.join(os.path.dirname(__file__), "../.."))
    from backend.mongodb_local import MongoDBLocalVectorSearch


# Configure Logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="MongoDB Vector Store Workstation,FAISS API's")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], # Allow all for local dev convenience with dynamic ports
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# --- Mock Embeddings ---
class MockEmbeddings(Embeddings):
    def __init__(self, dimensions: int = 384):
        self.dimensions = dimensions

    def embed_documents(self, texts: List[str]) -> List[List[float]]:
        return [self.embed_query(text) for text in texts]

    def embed_query(self, text: str) -> List[float]:
        seed = int(hashlib.sha256(text.encode('utf-8')).hexdigest(), 16) % (2**32)
        np.random.seed(seed)
        vector = np.random.rand(self.dimensions).astype("float32")
        norm = np.linalg.norm(vector)
        return (vector / norm).tolist() if norm > 0 else vector.tolist()



#may require app.state 


# --- Models ---
class ConnectionRequest(BaseModel):
    uri: str

# class DBListRequest(BaseModel):
#     uri: str
class CollectionListRequest(ConnectionRequest):
    # uri: str
    database: str

class FetchDataRequest(CollectionListRequest):
    collection:str
    n:int

class MongoQueryRequest(CollectionListRequest):
    collection:str
    mongo_query:Dict[str,Any]

#----VECTOR SEARCH MODELS-------



class VectorActionRequest(BaseModel):
    uri: str
    database: str
    collection: str
    
class SearchRequest(VectorActionRequest):
    query: str
    k: int = 5
    filter: Optional[Dict[str, Any]] = None

class AddDocsRequest(VectorActionRequest):
    texts: List[str]
    metadatas: Optional[List[Dict[str, Any]]] = None

class SearchResult(BaseModel):
    content: str
    metadata: Dict[str, Any]
    score: float




# --- Helpers ---
#will replace with lru cache or mongoclient class {} helper
# or replace with on app.on_event('startup/shutdown') 
#so every function doesnt need to connect to mongoclient and return it
#use a client Class to make a client based on some uri (or default) and then use it here (like recom system)
def get_client(uri: str) -> MongoClient:
    try:
        return MongoClient(uri, serverSelectionTimeoutMS=2000)
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Invalid Connection String: {e}")

def fetch_n_data(collection,n:int):
    docs = list(collection.find({}, {}).limit(n))
    for doc in docs:
        doc['_id']=str(doc['_id'])
    return docs


def get_vector_store(uri: str, db_name: str, coll_name: str) -> MongoDBLocalVectorSearch:
    client = get_client(uri)
    collection = client[db_name][coll_name]
    embedder = MockEmbeddings(dimensions=384)
    # Default FAISS config
    faiss_config = {
        'metric': 'cosine',
        'index_type': 'hnsw',
        'index_params': {'dimensions': 384, 'neighbours': 16, 'efSearch': 64, 'efConstruction': 200}
    }
    return MongoDBLocalVectorSearch(
        collection=collection,
        embedder_model=embedder,
        faiss_config=faiss_config
    )

# can you tell me the file structures, folder structures, what im thinking is this:
# data dir: stores all csv data that a user inserts to add data into the db, i store the csv in data dir, and use it to write to syslog that user wants to add data:operation, operation id, dataitem:itemname_id,status:pending.
# And now that the syslog is updated , i look into the csv and see how many lines, len(data), and then get a batch_size=1% of len(data) or 100 .
# Then i write batch_size lines into my oplog (operation_log_<index_name>_<index_id>_<collection_name>).
# logs dir: 
# operation_logs dir: here i have multiple of (operation_log_<index_name>_<index_id>_<collection_name>) files, here i write the batch_size_lines into the log, and keep status :pending .like this:
# log: INSERT batch 0/100 status=PENDING
# log: INSERT batch 1/100 status=PENDING
# ...
# log: INSERT batch 99/100 status=PENDING

# (i want to know how to update the status if a batch is completed(what file type do i use, and how do i update filed like that ?) ) 

# system_log:
# Here theres just 1 file syslog where i write basic overview logs of all things happening, if a snapshot is to be done, i write opid:id,op:snapshot, status:pending , etc (what all things could i write for syslog)
# or opid:id,operation:add_text,data_item, status:pending


# and basically what i do is this:

# @app.post('/vector/add_text')
# def vs_add_text(req:addtext): addtext:csvdata, collectionname, 
#     save csv
#     write into syslog {opid,operation,dataitemid,status:pending}
#     get number of batches (batch_size) {size=len(dataitem) batch_size=1% size}
#     write into oplog (for number of batches: INSERT batch_number , status=pending)
#     for i in range(0,1_000_00 (basically size), batch_size):
#         texts=csvdata[i+batch_size]
#         metadata=csvdata[i+batch_size]
#         perform vectorstore.add_text(texts,metadata,batch_size=batch_size) #this will insert the amount of texts,metadatas split by batch_size, so if i apply the same size as the texts/metadata, it will insert it directly
#         operation i/batch_size completed, so i write into oplog current_batch_number, status=completed
#     now that all batches are completed and written into oplog,
#     write into syslog status completed for this operation opid.

# @app.post('/vector/add_text')
# def vs_add_text(req:addtext): addtext:csvdata, collectionname, 
#     save csv
#     write into syslog {opid,operation,dataitemid,status:pending}
#     get number of batches (batch_size) {size=len(dataitem) batch_size=1% size}
#     for i in range(0,1_000_00 (basically size), batch_size):
#         write into oplog (for batche: operation:INSERT ,batch_number , status=pending,opid,source='path.csv',offset=)  
#         texts=csvdata[i+batch_size]
#         metadata=csvdata[i+batch_size]
#         perform vectorstore.add_text(texts,metadata,batch_size=batch_size) #this will insert the amount of texts,metadatas split by batch_size, so if i apply the same size as the texts/metadata, it will insert it directly
#         operation i/batch_size completed, so i write into oplog current_batch_number, status=completed
#     now that all batches are completed and written into oplog,
#     write into syslog status completed for this operation opid.

# --- Endpoints ---

@app.get("/health")
def health_check():
    """Checks health of fastapi app"""
    return {"status": "active", "mode": "workstation"}

@app.post("/connect")
def check_connection(request: ConnectionRequest):
    """Ping the server to verify connection."""
    client = get_client(request.uri)
    try:
        # Ping command
        client.admin.command('ping')
        return {"status": "connected", "message": "Connection successful"}
    except Exception as e:
        logger.error(f"Connection failed: {e}")
        raise HTTPException(status_code=400, detail=f"Connection failed: {str(e)}")
#only listing dbs and collections since listing connections doesnt really matter for the same mongo uri
@app.post("/databases")
def list_databases(request: ConnectionRequest):
    """
    Returns a list of all databases in a mongo uri
    """
    client = get_client(request.uri)
    try:
        # Exclude system DBs if desired, or keep them. keeping 'local' is useful sometimes.
        dbs = client.list_database_names()
        return {"databases": dbs}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/collections")
def list_collections(request: CollectionListRequest):
    """Returns a list of collections in a specific database."""
    client = get_client(request.uri)
    try:
        db = client[request.database]
        colls = db.list_collection_names()
        # Optional: Get stats for each connection? For now just names.
        return {"collections": colls}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post('/fetch_data')
def fetch_data(req: FetchDataRequest):
    """Returns n data items"""
    client=get_client(req.uri)
    try:
        collection=client[req.database][req.collection]
    except Exception as e:
        raise HTTPException(status_code=400,detail='Database not connected error : {e}') 
    docs=fetch_n_data(collection,req.n)
    return {
        "count": len(docs),
        "data_item_list": docs
    }

# @app.post('fetch_index')

@app.post('/querydb')
def querydb(req:MongoQueryRequest):
    """
    Base MongoDB query (Exact Search)
    Returns:
    - count: amount of data
    - data : the data items in a list
    """
    print('QUERYING DB')
    print('query::',req.mongo_query)
    # query=json.loads(req.mongo_query)
    # print('json query : ',query)
    client=get_client(req.uri)
    try:
        collection=client[req.database][req.collection]
    except Exception as e:
        raise HTTPException(status_code=400,detail='Database not connected error : {e}')
    docs=list(collection.find(req.mongo_query))
    for doc in docs:
        doc['_id'] = str(doc['_id'])
    return{
        "count": len(docs),
        "data_item_list": docs
    }


#VECTOR SEARCH SECTION----------------------------------------



@app.post("/vector/search", response_model=List[SearchResult])
def vector_search(request: SearchRequest):
    """Perform vector search on a specific namespace."""
    try:
        vs = get_vector_store(request.uri, request.database, request.collection)
        results = vs.similarity_search_with_score(request.query, k=request.k, pre_filter_query=request.filter)
        
        response = []
        for doc, score in results:
            response.append(SearchResult(
                content=doc.page_content,
                metadata=doc.metadata,
                score=score
            ))
        return response
    except Exception as e:
        logger.exception("Search failed")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/vector/add")
def add_documents(request: AddDocsRequest):
    """Add documents to a specific namespace."""
    try:
        vs = get_vector_store(request.uri, request.database, request.collection)
        ids = vs.add_texts(texts=request.texts, metadatas=request.metadatas)
        return {"status": "success", "inserted_count": len(ids), "ids": [str(id) for id in ids]}
    except Exception as e:
        logger.exception("Add docs failed")
        raise HTTPException(status_code=500, detail=str(e))

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("__main__:app", host="0.0.0.0",reload=True, port=8000)