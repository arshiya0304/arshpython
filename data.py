# new.py
import os
import random
import uuid
import time
from datetime import datetime
from typing import List, Optional

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Body
from motor.motor_asyncio import AsyncIOMotorClient
from bson import ObjectId
from pymongo.errors import BulkWriteError, PyMongoError

load_dotenv()

CONN_STRING = os.getenv("COSMOS_CONN_STRING")
DB_NAME = os.getenv("DB_NAME")
COLL_NAME = os.getenv("COLLECTION")

if not CONN_STRING or not DB_NAME or not COLL_NAME:
    raise SystemExit("Please set COSMOS_CONN_STRING, DB_NAME and COLLECTION in your .env file")

app = FastAPI(title="Cosmos Mongo API - Products")

client = AsyncIOMotorClient(CONN_STRING, tls=True, tlsAllowInvalidCertificates=True)
db = client[DB_NAME]
collection = db[COLL_NAME]

# --- helpers ---------------------------------------------------------------
def _gen_uuid():
    return str(uuid.uuid4())

def _to_query_id(id_str: str):
    """
    Convert the provided id string into a query value suitable for _id.
    If it's a 24-char hex string, try ObjectId, otherwise keep as string.
    """
    if not isinstance(id_str, str):
        return id_str
    # ObjectId hex strings are 24 hex chars
    if len(id_str) == 24:
        try:
            return ObjectId(id_str)
        except Exception:
            return id_str
    return id_str

def fix_id(doc: dict):
    """
    Convert _id to id string and remove _id from returned document.
    Works whether _id is ObjectId or string.
    """
    if not doc:
        return doc
    doc = dict(doc)  # avoid mutating original motor returned doc
    doc["id"] = str(doc["_id"])
    del doc["_id"]
    return doc

# --- basic endpoints ------------------------------------------------------
@app.get("/", tags=["health"])
async def root():
    return {"message": "Cosmos App running"}

@app.post("/products", tags=["products"])
async def create_product(product: dict):
    """
    Insert a single product. If caller doesn't provide '_id', we generate a UUID string.
    Example product body:
    { "name":"Laptop X", "category":"Electronics", "price": 999.99, "inStock": true }
    """
    # ensure _id exists and is a string (using UUID)
    if "_id" not in product:
        product["_id"] = _gen_uuid()
    # insert
    result = await collection.insert_one(product)
    return {"id": str(result.inserted_id)}

@app.get("/products", tags=["products"])
async def read_product(limit: int = 100):
    """
    List products (default limit 100).
    """
    cursor = collection.find().limit(limit)
    docs = await cursor.to_list(length=limit)
    return [fix_id(p) for p in docs]

@app.get("/products/{id}", tags=["products"])
async def get_product(id: str):
    qid = _to_query_id(id)
    product = await collection.find_one({"_id": qid})
    if not product:
        raise HTTPException(status_code=404, detail="Product not Found")
    return fix_id(product)

@app.put("/products/{id}", tags=["products"])
async def update_item(id: str, data: dict = Body(...)):
    qid = _to_query_id(id)
    result = await collection.update_one({"_id": qid}, {"$set": data})
    if result.matched_count == 0:
        raise HTTPException(status_code=404, detail="Product not Found")
    return {"message": "Updated", "modified_count": result.modified_count}

@app.delete("/products/{id}", tags=["products"])
async def delete_product(id: str):
    qid = _to_query_id(id)
    result = await collection.delete_one({"_id": qid})
    if result.deleted_count == 0:
        raise HTTPException(status_code=404, detail="Product not Found")
    return {"message": "Deleted Successfully"}


# --- seeding logic (100 products, exactly 10 null prices) ------------------
CATEGORIES = {
    "Electronics": (["Laptop", "Smartphone", "Mouse", "Keyboard", "Headphones", "Monitor"], (1000.0, 150000.0)),
    "Soft Toys": (["Teddy Bear", "Panda Plush", "Bunny Plush", "Fox Plush"], (200.0, 3000.0)),
    "Books": (["Novel", "Comics", "Notebook", "Diary", "Guidebook"], (50.0, 1500.0)),
    "Groceries": (["Rice Bag", "Oil Bottle", "Sugar Pack", "Milk Packet", "Flour Pack"], (20.0, 3000.0)),
    "Fashion": (["T-Shirt", "Jeans", "Shoes", "Cap", "Dress"], (150.0, 8000.0)),
    "Sports": (["Dumbbells", "Yoga Mat", "Treadmill", "Skipping Rope"], (100.0, 80000.0))
}

def _random_price_for_category(cat: str) -> float:
    rng = CATEGORIES[cat][1]
    return round(random.uniform(rng[0], rng[1]), 2)

async def _insert_batch_with_retries(batch: List[dict], max_retries: int = 3, backoff: float = 1.0):
    """
    Try insert_many for the batch; on BulkWriteError fallback to insert_one per document.
    Returns (inserted_count, failed_docs)
    """
    inserted = 0
    failed = []
    try:
        # Motor returns InsertManyResult but can raise BulkWriteError if some docs fail
        await collection.insert_many(batch, ordered=False)
        inserted = len(batch)
        return inserted, failed
    except BulkWriteError as bwe:
        # Fall back to single inserts for problematic batch
        # We don't rely on bwe.details content here; we try single inserts
        for doc in batch:
            tries = 0
            while tries <= max_retries:
                try:
                    await collection.insert_one(doc)
                    inserted += 1
                    break
                except Exception as e:
                    tries += 1
                    await asyncio_sleep(backoff * (2 ** (tries - 1)))
            else:
                failed.append(doc)
        return inserted, failed
    except PyMongoError as e:
        # general pymongo error -> try single inserts
        for doc in batch:
            tries = 0
            while tries <= max_retries:
                try:
                    await collection.insert_one(doc)
                    inserted += 1
                    break
                except Exception:
                    tries += 1
                    await asyncio_sleep(backoff * (2 ** (tries - 1)))
            else:
                failed.append(doc)
        return inserted, failed
    except Exception as e:
        # Unexpected
        return inserted, batch  # all failed

async def asyncio_sleep(t):
    # small helper to avoid direct import in multiple places
    import asyncio
    await asyncio.sleep(t)

@app.post("/seed", tags=["admin"])
async def seed_products(n: int = Body(100), nulls: int = Body(10), batch_size: int = Body(10)):
    """
    Seed the collection with n products, exactly nulls of them with price=None.
    Example POST body:
    { "n":100, "nulls":10, "batch_size":10 }
    """
    if nulls > n:
        raise HTTPException(status_code=400, detail="nulls cannot be greater than n")

    products = []
    null_indices = set(random.sample(range(n), nulls))
    cats = list(CATEGORIES.keys())

    for i in range(n):
        cat = random.choice(cats)
        name_base = random.choice(CATEGORIES[cat][0])
        variant = random.choice(["A", "B", "Pro", "X", "2024", "Lite", "S"])
        name = f"{name_base} {variant}"
        price = None if i in null_indices else _random_price_for_category(cat)
        doc = {
            "_id": _gen_uuid(),
            "name": name,
            "category": cat,
            "price": price,
            "inStock": random.choice([True, True, True, False]),
            "meta": {"seeded_by": "api_seed", "seeded_at": datetime.utcnow().isoformat()}
        }
        products.append(doc)

    # insert in batches with fallback
    inserted_total = 0
    failed_docs = []
    for i in range(0, len(products), batch_size):
        batch = products[i:i + batch_size]
        inserted, failed = await _insert_batch_with_retries(batch)
        inserted_total += inserted
        if failed:
            failed_docs.extend(failed)
        # small delay between batches to reduce RU stress
        await asyncio_sleep(0.5)

    return {"requested": n, "inserted": inserted_total, "failed": len(failed_docs)}

# --- imputation endpoint --------------------------------------------------
@app.post("/impute", tags=["admin"])
async def impute_missing_prices(strategy: str = Body("category_avg")):
    """
    Find documents with missing price (price: null or not defined) and fill them.
    strategy currently supports:
      - category_avg : compute average price per category (ignoring nulls) and use it.
    Returns counts and sample updates.
    """
    # 1) gather category price stats
    pipeline = [
        {"$match": {"price": {"$ne": None}}},
        {"$group": {"_id": "$category", "avgPrice": {"$avg": "$price"}, "count": {"$sum": 1}}}
    ]
    stats_cursor = collection.aggregate(pipeline)
    stats = {}
    async for row in stats_cursor:
        stats[row["_id"]] = float(row["avgPrice"])

    # compute global avg as fallback
    all_prices_cursor = collection.aggregate([
        {"$match": {"price": {"$ne": None}}},
        {"$group": {"_id": None, "globalAvg": {"$avg": "$price"}}}
    ])
    global_avg = None
    async for r in all_prices_cursor:
        global_avg = float(r["globalAvg"])
    if global_avg is None:
        global_avg = 0.0

    # 2) find missing price docs
    missing_cursor = collection.find({"$or": [{"price": {"$exists": False}}, {"price": None}]})
    updates = []
    updated_count = 0
    async for doc in missing_cursor:
        cat = doc.get("category")
        if strategy == "category_avg":
            estimate = stats.get(cat, None)
            if estimate is None:
                estimate = global_avg
        else:
            estimate = global_avg

        if estimate is None:
            estimate = 0.0
        estimate = round(float(estimate), 2)
        # prepare update
        update_res = await collection.update_one(
            {"_id": doc["_id"]},
            {"$set": {"price": estimate, "imputed_by": "api_impute", "imputed_at": datetime.utcnow().isoformat()}}
        )
        if update_res.modified_count > 0:
            updated_count += 1
            updates.append({"id": str(doc["_id"]), "category": cat, "filled_price": estimate})
        # protect against accidental heavy loops
        if len(updates) >= 1000:
            break

    return {"status": "done", "updated_count": updated_count, "sample_updates": updates[:20]}


# --- small utility endpoints ------------------------------------------------
@app.get("/health", tags=["health"])
async def health():
    return {"status": "ok", "db": DB_NAME, "collection": COLL_NAME}
