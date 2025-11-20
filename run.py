# debug_read.py
import os
from dotenv import load_dotenv, find_dotenv
from pymongo import MongoClient

load_dotenv(find_dotenv())
conn = os.getenv("COSMOS_CONN_STRING")
db_name = os.getenv("DB_NAME")
coll = os.getenv("COLLECTION")

print("Using DB:", db_name, " Collection:", coll)
client = MongoClient(conn, tls=True, tlsAllowInvalidCertificates=True)
db = client[db_name]
collection = db[coll]

for doc in collection.find():
    print(doc)
