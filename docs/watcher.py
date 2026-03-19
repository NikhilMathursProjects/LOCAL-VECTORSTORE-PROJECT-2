import pymongo
from pymongo import MongoClient
import json
import time

# Replace with your MongoDB connection string
# Ensure your connection string includes replica set information (e.g., in MongoDB Atlas)
MONGO_URI = "mongodb://localhost:27017"

def watch_all_changes():
    try:
        client = MongoClient(MONGO_URI)
        print("Connected to MongoDB, starting change stream for the entire deployment.")
        
        # Calling watch() on the MongoClient instance monitors all databases/collections
        # We can also use an aggregation pipeline to filter specific operation types or fields
        # Here we use an empty pipeline to catch all changes
        pipeline = [] 
        
        # Optional: set full_document="updateLookup" to receive the complete document 
        # as it looks after an update operation (requires MongoDB 6.0+)
        # options = {'full_document': 'updateLookup'}
        
        with client.watch(pipeline) as change_stream:
            for change in change_stream:
                print("\nReceived change event:")
                # Pretty print the change document
                print(json.dumps(change, indent=2))
                # You can add logic here to process the change (e.g., trigger actions, update other services)

    except pymongo.errors.ConnectionFailure as e:
        print(f"Connection failed: {e}")
        print("Ensure MongoDB is running as a replica set and the connection string is correct.")
    except Exception as e:
        print(f"An error occurred: {e}")

if __name__ == "__main__":
    watch_all_changes()
