from pymongo import MongoClient
URI='mongodb://localhost:27017/'
client=MongoClient(URI)
collection=client['chatbot_db']['chat_messages']
print(type(collection))
cursor = collection.find({}).limit(25)
# Note: cursor.count() is deprecated in newer pymongo
for document in cursor:
    # Process each document here (e.g., print it, add to a list, etc.)
    # Using dumps() for pretty printing JSON documents
    print(document)