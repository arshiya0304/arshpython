from pymongo import MongoClient
from dotenv import load_dotenv
import os

load_dotenv()

client = MongoClient(os.getenv("COSMOS_CONN_STRING"), tls=True, tlsAllowInvalidCertificates=True)
db = client[os.getenv("DB_NAME")]
coll = db[os.getenv("COLLECTION")]

print("Total documents:", coll.count_documents({}))
for d in coll.find().limit(5):
    print(d)
