"""
=============================================================
Part 3 - Integration: Product Affinity Analysis with Graphs
AUCA Big Data Analytics Final Project - Jun 2026
=============================================================
Business Question:
  Which products are most viewed during browsing sessions
  AND most purchased in transactions?
  How does browsing interest translate into actual sales?

Data Sources:
  - MongoDB -> transaction data: what users bought
  - HBase/session JSON -> browsing data: what users viewed
  - Spark -> joins both sources to calculate product affinity

Outputs:
  - mongo_product_purchases.json
  - hbase_product_views.json
  - product_affinity_results.csv
  - graphs/top_view_to_purchase_rate.png
  - graphs/top_revenue_per_view.png
  - graphs/converter_type_summary.png
=============================================================
"""

import os
import json
from pathlib import Path

# ── WINDOWS ENVIRONMENT CONFIGURATION ───────────────────────
# Update these paths only if your computer uses different locations.
os.environ["JAVA_HOME"] = r"C:\Program Files\Eclipse Adoptium\jdk-17.0.19.10-hotspot"
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["SPARK_HOME"] = r"C:\Users\fgakuba\AppData\Local\Programs\Python\Python311\Lib\site-packages\pyspark"
os.environ["PYSPARK_PYTHON"] = r"C:\Users\fgakuba\AppData\Local\Programs\Python\Python311\python.exe"
os.environ["PATH"] = os.environ["JAVA_HOME"] + r"\bin;" + os.environ.get("PATH", "")

# ── PROJECT PATHS ───────────────────────────────────────────
DATA_DIR = Path(r"F:\AUCA\Big_data_Analytics\Final_project")
OUTPUT_DIR = DATA_DIR / "integration_outputs"
GRAPH_DIR = OUTPUT_DIR / "graphs"
OUTPUT_DIR.mkdir(exist_ok=True)
GRAPH_DIR.mkdir(exist_ok=True)

# ── IMPORTS THAT MAY NEED INSTALLATION ──────────────────────
from pymongo import MongoClient
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round as spark_round

import pandas as pd
import matplotlib.pyplot as plt


# ════════════════════════════════════════════════════════════
# STEP 1: EXTRACT PURCHASE DATA FROM MONGODB
# ════════════════════════════════════════════════════════════
print("--- Step 1: Extracting purchase data from MongoDB ---")

mongo_client = MongoClient("mongodb://localhost:27017/")
db = mongo_client["ecommerce_analytics"]

pipeline = [
    {"$unwind": "$items"},
    {"$group": {
        "_id": "$items.product_id",
        "times_purchased": {"$sum": 1},
        "total_revenue": {"$sum": "$items.subtotal"},
        "units_sold": {"$sum": "$items.quantity"}
    }}
]

purchase_data = list(db["transactions"].aggregate(pipeline))
print(f"  Got purchase data for {len(purchase_data):,} products from MongoDB")

mongo_purchase_file = OUTPUT_DIR / "mongo_product_purchases.json"
with open(mongo_purchase_file, "w", encoding="utf-8") as f:
    for doc in purchase_data:
        doc["product_id"] = doc.pop("_id")
        json.dump(doc, f)
        f.write("\n")

mongo_client.close()


# ════════════════════════════════════════════════════════════
# STEP 2: EXTRACT BROWSING DATA FROM SESSION FILES / HBASE DATA
# ════════════════════════════════════════════════════════════
print("\n--- Step 2: Extracting browse data from sessions/HBase data ---")

session_files = [
    DATA_DIR / "sessions_0.json",
    DATA_DIR / "sessions_1.json",
    DATA_DIR / "sessions_2.json"
]

product_views = {}
loaded_sessions = 0

for session_file in session_files:
    if not session_file.exists():
        print(f"  Skipped missing file: {session_file.name}")
        continue

    with open(session_file, "r", encoding="utf-8") as f:
        sessions = json.load(f)

    loaded_sessions += len(sessions)

    for session in sessions:
        status = session.get("conversion_status", "")
        for product_id in session.get("viewed_products", []):
            if product_id not in product_views:
                product_views[product_id] = {
                    "product_id": product_id,
                    "times_viewed": 0,
                    "viewed_converted": 0,
                    "viewed_abandoned": 0
                }

            product_views[product_id]["times_viewed"] += 1

            if status == "converted":
                product_views[product_id]["viewed_converted"] += 1
            elif status == "abandoned":
                product_views[product_id]["viewed_abandoned"] += 1

print(f"  Loaded {loaded_sessions:,} browsing sessions")
print(f"  Got browse data for {len(product_views):,} products")

hbase_views_file = OUTPUT_DIR / "hbase_product_views.json"
with open(hbase_views_file, "w", encoding="utf-8") as f:
    for record in product_views.values():
        json.dump(record, f)
        f.write("\n")


# ════════════════════════════════════════════════════════════
# STEP 3: SPARK INTEGRATION - JOIN PURCHASES AND VIEWS
# ════════════════════════════════════════════════════════════
print("\n--- Step 3: Computing product affinity in Spark ---")

spark = SparkSession.builder \
    .appName("ProductAffinityIntegration_Patience") \
    .config("spark.driver.memory", "4g") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

purchases_df = spark.read.json(str(mongo_purchase_file))
views_df = spark.read.json(str(hbase_views_file))

joined_df = purchases_df.join(views_df, on="product_id", how="inner")

affinity_df = joined_df.withColumn(
    "view_to_purchase_rate",
    spark_round(col("times_purchased") / col("times_viewed"), 3)
).withColumn(
    "revenue_per_view",
    spark_round(col("total_revenue") / col("times_viewed"), 2)
).withColumn(
    "browse_to_buy_score",
    spark_round((col("times_purchased") * col("total_revenue")) / col("times_viewed"), 2)
)

affinity_df.createOrReplaceTempView("affinity")


# ════════════════════════════════════════════════════════════
# STEP 4: DISPLAY RESULTS
# ════════════════════════════════════════════════════════════
print("\n=== RESULT 1: Top 10 Products by View-to-Purchase Rate ===")
spark.sql("""
    SELECT product_id, times_viewed, times_purchased,
           units_sold, view_to_purchase_rate,
           ROUND(total_revenue, 2) AS total_revenue
    FROM affinity
    WHERE times_viewed >= 5
    ORDER BY view_to_purchase_rate DESC
    LIMIT 10
""").show(truncate=False)

print("=== RESULT 2: Top 10 Products by Revenue per View ===")
spark.sql("""
    SELECT product_id, times_viewed, times_purchased,
           revenue_per_view, ROUND(total_revenue, 2) AS total_revenue
    FROM affinity
    WHERE times_viewed >= 5
    ORDER BY revenue_per_view DESC
    LIMIT 10
""").show(truncate=False)

print("=== RESULT 3: Browse-to-Buy Score Rankings ===")
spark.sql("""
    SELECT product_id, times_viewed, times_purchased,
           ROUND(total_revenue, 2) AS total_revenue,
           view_to_purchase_rate, browse_to_buy_score
    FROM affinity
    ORDER BY browse_to_buy_score DESC
    LIMIT 10
""").show(truncate=False)

print("=== RESULT 4: Browsing Behavior Summary by Conversion Type ===")
summary_df = spark.sql("""
    SELECT
        CASE
            WHEN view_to_purchase_rate >= 0.5 THEN 'High Converter'
            WHEN view_to_purchase_rate >= 0.2 THEN 'Medium Converter'
            ELSE 'Low Converter'
        END AS converter_type,
        COUNT(*) AS num_products,
        ROUND(AVG(times_viewed), 1) AS avg_views,
        ROUND(AVG(times_purchased), 1) AS avg_purchases,
        ROUND(AVG(total_revenue), 2) AS avg_revenue
    FROM affinity
    GROUP BY converter_type
    ORDER BY avg_revenue DESC
""")
summary_df.show(truncate=False)


# ════════════════════════════════════════════════════════════
# STEP 5: SAVE RESULTS AND GRAPHS
# ════════════════════════════════════════════════════════════
print("\n--- Step 4: Saving CSV results and graphs ---")

results_pdf = affinity_df.toPandas()
csv_file = OUTPUT_DIR / "product_affinity_results.csv"
results_pdf.to_csv(csv_file, index=False)
print(f"  Saved CSV: {csv_file}")

# Chart 1: Top products by view-to-purchase rate
chart1 = results_pdf[results_pdf["times_viewed"] >= 5] \
    .sort_values("view_to_purchase_rate", ascending=False) \
    .head(10)

plt.figure(figsize=(12, 6))
plt.bar(chart1["product_id"], chart1["view_to_purchase_rate"])
plt.title("Top 10 Products by View-to-Purchase Rate")
plt.xlabel("Product ID")
plt.ylabel("View-to-Purchase Rate")
plt.xticks(rotation=45, ha="right")
plt.tight_layout()
plt.savefig(GRAPH_DIR / "top_view_to_purchase_rate.png")
plt.close()

# Chart 2: Top products by revenue per view
chart2 = results_pdf[results_pdf["times_viewed"] >= 5] \
    .sort_values("revenue_per_view", ascending=False) \
    .head(10)

plt.figure(figsize=(12, 6))
plt.bar(chart2["product_id"], chart2["revenue_per_view"])
plt.title("Top 10 Products by Revenue per View")
plt.xlabel("Product ID")
plt.ylabel("Revenue per View")
plt.xticks(rotation=45, ha="right")
plt.tight_layout()
plt.savefig(GRAPH_DIR / "top_revenue_per_view.png")
plt.close()

# Chart 3: Converter type summary
summary_pdf = summary_df.toPandas()
plt.figure(figsize=(9, 5))
plt.bar(summary_pdf["converter_type"], summary_pdf["num_products"])
plt.title("Number of Products by Converter Type")
plt.xlabel("Converter Type")
plt.ylabel("Number of Products")
plt.tight_layout()
plt.savefig(GRAPH_DIR / "converter_type_summary.png")
plt.close()

print(f"  Saved graphs in: {GRAPH_DIR}")
print("\nIntegration Part 3 with graphs complete.\n")

spark.stop()
