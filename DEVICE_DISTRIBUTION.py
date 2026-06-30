from pymongo import MongoClient

client = MongoClient("mongodb://localhost:27017/")
db = client["ecommerce_db"]

print("Connected ✅")

results = list(db.transactions.aggregate([
    {"$unwind": "$items"},
    {
        "$group": {
            "_id": "$items.product_id",
            "revenue": {"$sum": "$items.subtotal"}
        }
    },
    {"$sort": {"revenue": -1}},
    {"$limit": 10}
]))

print("Number of results:", len(results))
print(results[:3])

import matplotlib.pyplot as plt

categories = [r["_id"] for r in results]
revenue = [r["revenue"] for r in results]

plt.figure()
plt.bar(categories, revenue)

plt.xticks(rotation=45)
plt.xlabel("Product ID")
plt.ylabel("Revenue")
plt.title("Top 10 Products by Revenue")

plt.show()