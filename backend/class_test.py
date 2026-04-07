from pymongo import MongoClient
from mongodb_local import MongoDBLocalVectorSearch
import uuid
from langchain_core.documents import Document
from bson import ObjectId

from typing import Optional,List

from langchain_huggingface import HuggingFaceEmbeddings
model = HuggingFaceEmbeddings()



def convert_to_ObjectId(ids:Optional[List[str]]=None)->List[ObjectId]:
    if not ids:
        return None
    object_ids=list(map(ObjectId,ids))
    return object_ids

uri="mongodb://localhost:27017/"
dbname="tester_db"
colname="tester_coll"


client=MongoClient(uri)
collection=client[dbname][colname]
index_id=80

faiss_config={
            'metric':'euclidean',
            'index_type':'hnsw'
}
vectorstore=MongoDBLocalVectorSearch(
    index_id=index_id,
    collection=collection,
    faiss_config=faiss_config,
    embedder_model=model
    )

documents = [
            Document(page_content="Dogs are tough.", metadata={"a": 1}),
            Document(page_content="Cats have fluff.", metadata={"b": 1}),
            Document(page_content="What is a sandwich?", metadata={"c": 1}),
            Document(page_content="That fence is purple.", metadata={"d": 1, "e": 2}),
        ]



texts=[]
metadatas=[]
for doc in documents:
    texts.append(doc.page_content)
    metadatas.append(doc.metadata)

# vectorstore.load_faiss()

# inserted_ids=vectorstore.add_texts(texts=texts,metadatas=metadatas)
# print("INSERTED IDS:",inserted_ids)
# print("saving faiss")
# vectorstore.save_faiss()
# print("BEFORE DELETE:")
print("BEFORE UPDATE")
output = vectorstore.similarity_search(query="dog", k=1)
print(output)
print(vectorstore._faiss_to_mongo_id)

# mongo_ids_deleted=vectorstore.delete(ids=[ObjectId(inserted_ids[0])])
# mongo_ids_updated = vectorstore.update(texts=["Updated dogs are goated"],metadatas=[{"a":20}], ids=[ObjectId(inserted_ids[0])])
# print("AFTER DELETE:")
# print("AFTER UPDATE:")
# print("mongo mapping:",vectorstore._faiss_to_mongo_id)
# print("sim search:")
# output=vectorstore.similarity_search(query="dog",k=1)
# print(output)
# vectorstore.save_faiss()
# print("mongo_ids_deleted:",mongo_ids_deleted)

# vs=MongoDBLocalVectorSearch(
#     index_id=index_id,
#     collection=collection,
#     embedder_model=model,
#     faiss_config=faiss_config
# )
# loader=vs.load_faiss()
# print(loader)
# output = vs.similarity_search(query="sandwich", k=1)
# print(output)
