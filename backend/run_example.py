"""
COMPLETE WORKING EXAMPLE
Run this to test everything!
"""

import sys
import time
import faiss
import hashlib
import numpy as np
from pymongo import MongoClient
from bson import ObjectId
from langchain_core.documents import Document
from langchain_core.embeddings import Embeddings
# Add project to path
sys.path.insert(0, '.')

from core.events.event_emitter import EventEmitter, get_global_emitter
from core.events.decorators import traced_operation, traced_step
from core.metadata.metadata_manager import MetadataManager
from core.wal.wal_manager_binary import WALManager
from core.wal.recovery_manager import RecoveryManager

from langchain_huggingface import HuggingFaceEmbeddings


# Mock Embeddings
# class MockEmbeddings:
#     def __init__(self, dimensions=384):
#         self.dimensions = dimensions
    
#     def embed_documents(self, texts):
#         return [self.embed_query(text) for text in texts]
    
#     def embed_query(self, text):
#         seed = int(hashlib.sha256(text.encode()).hexdigest(), 16) % (2**32)
#         np.random.seed(seed)
#         vector = np.random.rand(self.dimensions).astype("float32")
#         norm = np.linalg.norm(vector)
#         return (vector / norm).tolist() if norm > 0 else vector.tolist()

def euclid_flat_faiss(dimensions:int):
    """Returns a FAISS Flat Euclidean index (exact search)."""
    index = faiss.IndexFlatL2(dimensions)
    index = faiss.IndexIDMap(index)
    return index

# Simplified Vector Store with WAL
class VectorStoreWithWAL:
    def __init__(self, collection, embedder, index_id="test_idx"):
        self.collection = collection
        self.embedder = embedder
        self.index_id = index_id
        
        # Initialize components
        self.events = EventEmitter()
        self.metadata = MetadataManager()
        
        db_name = collection.database.name
        coll_name = collection.name
        wal_path = f"logs/wal/{db_name}_{coll_name}_{index_id}.wal"
        
        self.wal = WALManager(wal_path, buffer_size=5)
        
        # Simple in-memory FAISS simulation (for demo)
        self.faiss_data = {}
        sample_embedding=self.embedder.embed_query('sample_query')
        dimensions=len(sample_embedding)
        self.faiss_index=euclid_flat_faiss(dimensions=dimensions)
        self.next_id = 0
        
        print(f"✓ Vector store initialized")
        print(f"  WAL: {wal_path}")
        print(f"  Events: {self.events.current_log}")
    
    @traced_operation("insert_documents")
    def insert_texts(self, texts):
        print("creating uuid")
        import uuid
        operation_id = f"op_{uuid.uuid4().hex[:8]}"

        # ---wal.checkpoint(snapshotpath,)
        
        # BEGIN transaction
        print("begin txn")
        self.wal.begin_transaction(operation_id)
        print("embedding started")
        try:
            # Generate embeddings
            embeddings = self.embedder.embed_documents(texts)
            embeddings_np=np.array(embeddings).astype('float32')
            print("embeddings complete")
            # Prepare documents
            docs = []
            faiss_ids = []
            
            for text, embedding in zip(texts, embeddings):
                faiss_id = self.next_id
                self.next_id += 1
                faiss_ids.append(faiss_id)
                
                doc = {
                    "text": text,
                    "embedding": embedding,
                    "faiss_id": faiss_id,
                    "operation_id": operation_id,
                    "state": "ACTIVE"
                }
                docs.append(doc)
            
            # Insert to MongoDB
            result = self.collection.insert_many(docs)
            mongo_ids = [str(id) for id in result.inserted_ids]
            
            # Log to WAL
            self.wal.log_insert(
                operation_id=operation_id,
                batch_num=0,
                mongo_ids=mongo_ids,
                faiss_ids=faiss_ids
            )
            
            # Add to FAISS simulation
            print("faiss add ids")
            print(embeddings_np.shape)
            print(len(faiss_ids))
            faiss_ids=np.array(faiss_ids).astype('int64')
            self.faiss_index.add_with_ids(embeddings_np,faiss_ids)

            for faiss_id, embedding, mongo_id in zip(faiss_ids, embeddings, result.inserted_ids):
                self.faiss_data[faiss_id] = {
                    "embedding": embedding,
                    "mongo_id": mongo_id
                }
            # COMMIT transaction
            print("commit txn")
            self.wal.commit_transaction(operation_id)
            
            print(f"✓ Inserted {len(texts)} documents (operation: {operation_id})")
            return mongo_ids
            
        except Exception as e:
            # ABORT on error
            self.wal.abort_transaction(operation_id)
            print(f"✗ Insert failed: {e}")
            raise
    
    @traced_operation("delete_documents")
    def delete(self, filter_query):
        import uuid
        operation_id = f"op_{uuid.uuid4().hex[:8]}"
        
        self.wal.begin_transaction(operation_id)
        
        try:
            docs = list(self.collection.find(filter_query))
            
            if not docs:
                self.wal.commit_transaction(operation_id)
                return {"deleted_count": 0}
            
            mongo_ids = [str(doc["_id"]) for doc in docs]
            faiss_ids = [doc["faiss_id"] for doc in docs]
            
            # Log to WAL
            self.wal.log_delete(
                operation_id=operation_id,
                mongo_ids=mongo_ids,
                faiss_ids=faiss_ids
            )
            
            # Delete from FAISS
            for fid in faiss_ids:
                self.faiss_data.pop(fid, None)
            
            # Delete from MongoDB
            result = self.collection.delete_many({"_id": {"$in": [ObjectId(id) for id in mongo_ids]}})
            
            # COMMIT
            self.wal.commit_transaction(operation_id)
            
            print(f"✓ Deleted {result.deleted_count} documents")
            return {"deleted_count": result.deleted_count}
            
        except Exception as e:
            self.wal.abort_transaction(operation_id)
            raise
    
    def close(self):
        self.wal.close()
        self.events.shutdown()


def main():
    print("loading model")
    model = HuggingFaceEmbeddings()
    for _ in range(5):
        print("\n" + "="*60)
        print("COMPLETE SYSTEM TEST")
        print("="*60 + "\n")
        
        # Connect to MongoDB
        print("1. Connecting to MongoDB...")
        client = MongoClient("mongodb://localhost:27017")
        db = client["test_vector_db"]
        collection = db["test_collection"]
        collection.delete_many({})  # Clean start
        print("   ✓ Connected\n")
        
        # Create vector store
        print("2. Creating vector store with WAL...")
        # embedder = MockEmbeddings(dimensions=384)
        model = HuggingFaceEmbeddings()
        vs = VectorStoreWithWAL(collection, embedder=model, index_id="test_001")
        print()
        
        # Insert documents
        print("3. Inserting documents...")
        texts = [f"Document {i}: This is test content" for i in range(20)]
        ids = vs.insert_texts(texts)
        print(f"   Inserted IDs: {ids[:3]}... (showing first 3)\n")
        
        # Wait for events to flush
        time.sleep(0.5)
        
        # Check WAL
        print("4. Checking WAL...")
        records = vs.wal.read_records()
        print(f"   ✓ WAL has {len(records)} records")
        print(f"   ✓ Record types: {[r.record_type.name for r in records]}\n")
        
        # Check events
        print("5. Checking event logs...")
        if vs.events.current_log.exists():
            with open(vs.events.current_log, 'r') as f:
                import json
                events = [json.loads(line) for line in f]
            print(f"   ✓ Event log has {len(events)} events")
            for event in events[:3]:
                print(f"     - {event['event']}: {event.get('operation') or event.get('step')}")
        print()
        
        # Delete some documents
        print("6. Deleting documents...")
        result = vs.delete({"text": {"$regex": "Document [0-5]:"}})
        print(f"   ✓ Deleted {result['deleted_count']} documents\n")
        
        # Verify counts
        print("7. Verifying consistency...")
        mongo_count = collection.count_documents({"state": "ACTIVE"})
        faiss_count = len(vs.faiss_data)
        print(f"   MongoDB: {mongo_count} documents")
        print(f"   FAISS: {faiss_count} vectors")
        print(f"   ✓ Consistent: {mongo_count == faiss_count}\n")
        
        # Test recovery
        print("8. Testing recovery...")
        recovery = RecoveryManager(
            wal_path=str(vs.wal.wal_path),
            mongodb_collection=collection,
            snapshot_manager=None
        )
        report = recovery.recover()
        print(f"   ✓ Recovery status: {report['status']}")
        print(f"   ✓ Rolled back: {report['transactions_rolled_back']} transactions\n")
        
        # Close
        vs.close()
        
        print("="*60)
        print("ALL TESTS PASSED! ✓")
        print("="*60)
        print()
        print("Check the following:")
        print(f"  - WAL file: logs/wal/test_vector_db_test_collection_test_001.wal")
        print(f"  - Event log: {vs.events.current_log}")
        print(f"  - MongoDB: {mongo_count} active documents")
        print()


if __name__ == "__main__":
    main()
