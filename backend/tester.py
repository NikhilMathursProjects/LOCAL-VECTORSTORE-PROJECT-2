# from pymongo import MongoClient
# from mongodb_local import MongoDBLocalVectorSearch
# import uuid
# from langchain_core.documents import Document
# from bson import ObjectId

# from typing import Optional,List

# from langchain_huggingface import HuggingFaceEmbeddings
# model = HuggingFaceEmbeddings()



# def convert_to_ObjectId(ids:Optional[List[str]]=None)->List[ObjectId]:
#     if not ids:
#         return None
#     object_ids=list(map(ObjectId,ids))
#     return object_ids

# uri="mongodb://localhost:27017/"
# dbname="tester_db"
# colname="tester_coll"


# client=MongoClient(uri)
# collection=client[dbname][colname]
# index_id=6

# faiss_config={
#             'metric':'euclidean',
#             'index_type':'hnsw'
# }
# vectorstore=MongoDBLocalVectorSearch(
#     index_id=index_id,
#     collection=collection,
#     faiss_config=faiss_config,
#     embedder_model=model
#     )

# documents = [
#             Document(page_content="Dogs are tough.", metadata={"a": 1}),
#             Document(page_content="Cats have fluff.", metadata={"b": 1}),
#             Document(page_content="What is a sandwich?", metadata={"c": 1}),
#             Document(page_content="That fence is purple.", metadata={"d": 1, "e": 2}),
#         ]



# texts=[]
# metadatas=[]
# for doc in documents:
#     texts.append(doc.page_content)
#     metadatas.append(doc.metadata)

# inserted_ids=vectorstore.add_texts(texts=texts,metadatas=metadatas)
# print("INSERTED IDS:",inserted_ids)


# opid= None
# if not opid:
#     print("MEOW")


ops ={}
ops[1]={
    "meow":[1]
}

ops[1]["meow"].extend([2])

ops[1]["meow"].extend([])
print(ops)