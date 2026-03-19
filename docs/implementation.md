
FAISS INDEXIDMAP FOR FLAT FAISS INDEX
I learnt that Faiss indexidmap, indexidmap2 can work with faiss flat indexes, and it allows the index to use user specified int64 ids
So, i can use add_with_ids and remove_ids and i dont have to update my mapping by decrementing each index that comes after a deleted index, it manages all that itself, essentially working like a vector from c++
So , i can keep mapping like :
Faiss indexes:[0,1,2,3,4] #simulated index and vector array , basically at each index is a vector 
Faisstomongoid map: {0:id1,1:id2,2:id3,3:id4,4:id5}
so when addwithids, i actually provice (o,1,2,3,4) as i have it as int64 ints mapped to the mongoid 
and remove ids works the same
            0     0    mongoid1
            1     1    mongoid2  
            2     2    mongoid3
            3     3    mongoid4
 faiss index     faisstomongoid mapping

remove_ids also completely removes the related ids, so i can re use the deleted ids to add data to the vectorstore, so current implementation works fine for add,delete,update


FAISS INDEXIDMAP FOR HNSW FAISS INDEX
I learnt that FAISS IndexIDMap cannot remove_with_ids for HNSW indexes.
We can add_with_ids() but, cannot remove with ids, so will have to retrain the index after a while, can perform stat analysis for that (which will help in the performance analyzer plots for each index) [Stress Testing]
Implementation is fine for add,delete,update


OPERATIONS LOGGING
my directory => logs/operation_logs contains logs for each db.collection.faiss_index 
So this means that it will contain a log within the class that i am using.
So within my MongodbVS class , i will get the collection through the user first, this is the main thing i get, as it binds mongodb and my class together.
Once i have the collection, i can get the db(dbname).
Once the faiss index has been initialized by the user on the frontend, this class obj will be created giving it
indexid (this is created at runtime, once the user calls the api to init index, it creates a uuid for the index)
collection,
faiss config
embedder model (either given or not given at first, but to perform any inserts, we need an embedder model, unless they give the exact data we want[texts, metadata, embeddings(text)] so we can insert these 3 into mongodb and embeddings into faiss with our own faiss index) <WILL HAVE TO IMPLEMENT LATER>
index name (give by user, if not given it will default to "default")
faiss index path will be written by either creating it at runtime(if new index , or grabbing it from the existing files[if not new, means we arent doing init index, so we already have snapshot and logs, so we can get collectionname, dbname, faiss index id [on api call all this will be sent per db.coll where it will show each faiss index, name , id],]) 


SNAPSHOTS
I am using the snapshot_metadata.json to help my api get info about all persisted indexes and their metadata, so that the frontend can get this data to be able to actually see any indexes, otherwise i will have to for loop through the snapshots dir and see each dbname_collname_index_id folder, ALSO i wont know where the dbname ends and collname starts eg:
chatbot_db_chat_messages_1234/
here:
dbname = chatbot_db
collname=chat_messages
index_id=1234
BUT I WOULDNT BE ABLE TO KNOW THAT, code wont be able to know that unless i use # in between but it just gets weird, best use metadata.json
eg:- of snapshot_metadata.json
{
  "version": 2,
  "last_updated": "2026-03-02T04:56:07.002416",
  "indexes": {
    "dbname.collname.index_id":{
      "dbname":"",
      "collname":"",
      "index_id":"",
      "metadata":{}
    }
  }
}
for snapshots, i am creating a SnapshotManager class , which will use the MetadataManager class to ensure that the snapshot metadata is saved properly, and to check if index id exist etc.
{
  "version": 2,
  "last_updated": "2026-03-02T04:56:07.002416",
  "indexes": {
    "dbname.collname.index_id":{
      "dbname":"",
      "collname":"",
      "index_id":"",
      "metadata":{},
      get length of array below, 
      "snapshots":[{}], //THIS HELPS MY SNAPSHOT MANAGER GET THE MOST RECENT SNAPSHOT CREATED array[-1]

    }
  }
}

if i am in the middle of running , in my memory i have faiss index, mapping , deleted set and metadata.
so , if a user decides to save index, or its been a while since it saved(will write persistence timing checker in snapshot manager)
the save index / save snapshot will make a tmp folder where it will write the index,mapping,deleted set, metadata and once its completely done, as in written to the wal

on crash or even startup, the wal will be checked, to see if there is no issues. basically
eg:-

addtext
...
...
...
CHECKPOINT metadata:{key:db.coll.id,snapshot_id:uuid4}
addtext
...
...
UNEXPECTED CRASH

so on start, recovery manager will check the wal, to see if there was a crash or not
it sees a crash as in uncommited op ids (incomplete opids)
so it gets the most recent checkpoint and checks the metadata to get the snapshot id and the specific key
from that it checks the metadata.json 
where it can get the snapshot path and load the most recent snapshot into memory (mongodb is still diff)
so now, recovery walks through each process that happened, and counts all uncommitted ids(basically ids that exist in mongodb but not in our faiss to mongo mapping)
and at the end deltes them (ROLLBACK)
metadata.json
{
  "version": 2,
  "last_updated": "2026-03-02T04:56:07.002416",
  "indexes": {
    "db.coll.1":{
      "dbname":"",
      "collname":"",
      "index_id":"",
      "metadata":{
        "total_snapshots":2
      },
      "snapshots":[
        {
          "snapshot_id":"uuid",
          "snapshot_path":"snapshots/snapshot_db_coll_id/snapshot_uuid/",
          "timestamp_created":"",
          "timestamp_loaded":""
        },
        {
          "snapshot_id":"uuid2",
          "snapshot_path":"snapshots/snapshot_db_coll_id/snapshot_uuid2/",
          "timestamp_created":"",
          "timestamp_loaded":""
        }
      ]
    }
  }
}

create snapshot:
create snapshot id
create snapshot path
create individual paths(indexpath, mapping path)
write to the paths 
Once write is over, tell wal that it is complete, so that it can write it in as CHECKPOINT and write associated metadata [for recovery]
Then write to metadata.json




So, recovery will happen on startup, where it will get to nearest checkpoint(snapshot), load it into memory, and then move forward per lsn and check the operation, opid and see if it begin(opid)....commit(opid), then for these ops, we can rebuild faiss as i am writing to the wal the mongoids(which helps get the text,metadata,embeddings from mongodb), faiss ids
Checkpoint {loads the snapshot}
Begin op1
Insert 1/2
Insert 2/2
Commit op1
Begin op2
Insert 1/3
CRASH -- nothing written here the log ends


CHECKPOINT {checkpoint metadata}
BEGIN{
  "operation_id":1
}
INSERT{
  "operation_id":1
  "batch":1
  "faiss_ids":[1,2,3,4]
  "mongo_ids":["1","2","3","4"]
}
COMMIT{
  "operation_id":1
}
BEGIN{
  "operation_id":2
}
DELETE{
  "operation_id":2
  "faiss_ids":[1]
  "mongo_ids":["1"]
}
COMMIT{
  "operation_id":2
}
BEGIN{
  "operation_id":3
}
DELETE{
  "operation_id":3
  "faiss_ids":[2,3]
  "mongo_ids":["2","3"]
}
--- NO COMMIT MARKER ---- CRASH



THIS WAL ONLY WORKS IF 1 ENTIRE OP HAPPENS ONCE 1 IS FINISHED, IT IS NOT ASYNC 
I DONT KNOW IF ITS POSSIBLE TO MAKE IT ASYNC AND HAVE IT RUN NORMALLY CAUSE FAISS IS SYNC, SO IF I WANT TO HAVE MY INDEX UPDATE AND THEN DELETE:
IT WILL FIRST UPDATE , THEN DELETE
NO WAY TO HAVE IT UPDATE WHILE DELETING

BEGIN{
  OP
}
DELETE{
  OP
}
ADD{
  OP
}
COMMIT{
  OP
}
