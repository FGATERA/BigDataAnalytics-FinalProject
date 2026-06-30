"""
=============================================================
Part 1 - MongoDB: Data Ingestion & Aggregation Pipelines
AUCA Big Data Analytics Final Project - Jun 2026
=============================================================
This script:
  1. Connects to MongoDB (real or mock)
  2. Loads users, products, categories, and transactions
  3. Runs two non-trivial aggregation pipelines:
     - Pipeline 1: Top 10 products by revenue
     - Pipeline 2: User segmentation by purchase frequency
=============================================================
"""

import json
import time
from pathlib import Path

# ── Try real pymongo first, fall back to mongomock ──────────
try:
    from pymongo import MongoClient
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=2000)
    client.server_info()  # will raise if not reachable
    print("✅ Connected to real MongoDB")
except Exception:
    import mongomock
    client = mongomock.MongoClient()
    print("ℹ️  Using mongomock (MongoDB emulator) — switch to real MongoDB on your machine")

# ── Database and collections setup ──────────────────────────
db = client["ecommerce_analytics"]

users_col        = db["users"]
products_col     = db["products"]
categories_col   = db["categories"]
transactions_col = db["transactions"]

DATA_DIR = Path(r"F:\AUCA\Big_data_Analytics\Final_project")

# ════════════════════════════════════════════════════════════
# SECTION 1: DATA INGESTION
# ════════════════════════════════════════════════════════════

def load_collection(collection, filepath, label):
    """Load a JSON file into a MongoDB collection."""
    collection.drop()  # fresh load each run
    with open(filepath) as f:
        data = json.load(f)
    if isinstance(data, list):
        collection.insert_many(data)
        print(f"  ✅ {label}: {len(data):,} documents loaded")
    else:
        collection.insert_one(data)
        print(f"  ✅ {label}: 1 document loaded")
    return len(data) if isinstance(data, list) else 1


print("\n─── Loading Data into MongoDB ───────────────────────────")
load_collection(users_col,        DATA_DIR / "users.json",        "Users")
load_collection(products_col,     DATA_DIR / "products.json",     "Products")
load_collection(categories_col,   DATA_DIR / "categories.json",   "Categories")
load_collection(transactions_col, DATA_DIR / "transactions.json", "Transactions")
print("─────────────────────────────────────────────────────────\n")


# ════════════════════════════════════════════════════════════
# SECTION 2: AGGREGATION PIPELINE 1
# Top 10 Products by Total Revenue
#
# Business Question:
#   Which products generate the most revenue?
#   This helps the business decide which products to
#   promote, stock more of, or protect from stockouts.
#
# How it works (step by step):
#   $unwind   → flatten the items array (one doc per item)
#   $group    → group by product_id, sum revenue & units sold
#   $sort     → highest revenue first
#   $limit    → top 10 only
#   $project  → clean up the output fields
# ════════════════════════════════════════════════════════════

print("═══════════════════════════════════════════════════════")
print("PIPELINE 1: Top 10 Products by Total Revenue")
print("═══════════════════════════════════════════════════════")

pipeline_revenue = [
    # Step 1: Each transaction has an 'items' array.
    # $unwind creates one document per item in the array.
    {"$unwind": "$items"},

    # Step 2: Group by product_id and calculate totals.
    {"$group": {
        "_id":          "$items.product_id",
        "total_revenue": {"$sum": "$items.subtotal"},
        "units_sold":    {"$sum": "$items.quantity"},
        "num_orders":    {"$sum": 1}
    }},

    # Step 3: Sort by revenue descending.
    {"$sort": {"total_revenue": -1}},

    # Step 4: Keep only the top 10.
    {"$limit": 10},

    # Step 5: Rename _id to product_id for readability.
    {"$project": {
        "_id":           0,
        "product_id":    "$_id",
        "total_revenue": 1,
        "units_sold":    1,
        "num_orders":    1
    }}
]

results_revenue = list(transactions_col.aggregate(pipeline_revenue))

print(f"\n{'Rank':<5} {'Product ID':<15} {'Revenue ($)':<15} {'Units Sold':<12} {'# Orders'}")
print("-" * 60)
for i, r in enumerate(results_revenue, 1):
    print(f"{i:<5} {r['product_id']:<15} {r['total_revenue']:<15,.2f} {r['units_sold']:<12} {r['num_orders']}")


# ════════════════════════════════════════════════════════════
# SECTION 3: AGGREGATION PIPELINE 2
# User Segmentation by Purchase Frequency
#
# Business Question:
#   How are our users distributed by purchasing behavior?
#   Segmenting users helps personalize marketing:
#   - One-time buyers → re-engagement campaigns
#   - Regular buyers  → loyalty rewards
#   - Power buyers    → VIP treatment
#
# How it works (step by step):
#   $group    → count transactions per user
#   $bucket   → place users into frequency segments
#   $sort     → display in order
# ════════════════════════════════════════════════════════════

print("\n═══════════════════════════════════════════════════════")
print("PIPELINE 2: User Segmentation by Purchase Frequency")
print("═══════════════════════════════════════════════════════")

pipeline_segments = [
    # Step 1: Count how many transactions each user made.
    {"$group": {
        "_id":         "$user_id",
        "total_orders": {"$sum": 1},
        "total_spent":  {"$sum": "$total"}
    }},

    # Step 2: Bucket users into segments based on order count.
    {"$bucket": {
        "groupBy": "$total_orders",
        "boundaries": [1, 2, 4, 7, 100],   # edges of each bucket
        "default": "Other",
        "output": {
            "user_count":       {"$sum": 1},
            "avg_orders":       {"$avg": "$total_orders"},
            "avg_spend":        {"$avg": "$total_spent"},
            "total_revenue":    {"$sum": "$total_spent"}
        }
    }},

    # Step 3: Sort by bucket boundary.
    {"$sort": {"_id": 1}}
]

results_segments = list(transactions_col.aggregate(pipeline_segments))

segment_labels = {1: "One-time (1 order)", 2: "Occasional (2-3)", 4: "Regular (4-6)", 7: "Power Buyer (7+)"}

print(f"\n{'Segment':<25} {'Users':<8} {'Avg Orders':<12} {'Avg Spend ($)':<15} {'Total Revenue ($)'}")
print("-" * 75)
for r in results_segments:
    label = segment_labels.get(r["_id"], str(r["_id"]))
    print(f"{label:<25} {r['user_count']:<8} {r['avg_orders']:<12.1f} {r['avg_spend']:<15.2f} {r['total_revenue']:,.2f}")




print("\n═══════════════════════════════════════════════════════")
print("SUMMARY: Collection Document Counts")
print("═══════════════════════════════════════════════════════")
for name, col in [("users", users_col), ("products", products_col),
                  ("categories", categories_col), ("transactions", transactions_col)]:
    print(f"  {name:<15}: {col.count_documents({}):>6,} documents")

print("\n✅ MongoDB Part 1 complete.\n")