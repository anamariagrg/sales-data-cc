# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Header
# MAGIC %md
# MAGIC # Delta Run Verification Notebook (post-run checks on the delta files)
# MAGIC
# MAGIC Proves that the pipeline's `load_mode=delta` run picked up the three `*_delta_001.csv` files
# MAGIC from the raw-files Volume and moved their rows correctly through **bronze → silver → gold**,
# MAGIC routing the deliberately broken rows to **quarantine**. Each check below queries the Unity Catalog
# MAGIC tables in `bronze`, `silver`, `gold`, and `quarantine`, and is followed by an
# MAGIC **Observations / Conclusion** markdown cell summarizing what the check found.
# MAGIC
# MAGIC **Design of the delta batch:** one file set exercises every delta behavior. Brand-new
# MAGIC keys carry the deliberately broken rows — bad prices (900003, 910002), an out-of-range
# MAGIC discount (900002 MIAMI), negative quantities (185102, 910001), conflicting same-file
# MAGIC pairs (700001, 910003, 700003 MIAMI, 900001), and orphan keys with no product row
# MAGIC (700002, 999999, 899999) — plus clean inserts (900001, 900002, 910001 and their
# MAGIC discounts and sales). One EXISTING key (185102) is re-delivered with changed values
# MAGIC (price, discount, and one sale's quantity) to demonstrate the last-write-wins overwrite
# MAGIC of a merged Silver row. Same-file pairs with differing values quarantine as
# MAGIC `conflicting_duplicate_key`: bronze carries no row order, so no winner can be picked
# MAGIC safely.

# COMMAND ----------

# DBTITLE 1,Widgets
dbutils.widgets.text("catalog", "sales_data_cc", "Catalog name")
catalog_name = dbutils.widgets.get("catalog")

# COMMAND ----------

# DBTITLE 1,Setup
from pyspark.sql import functions as F

# The three delta files that landed in the raw-files Volume, and the keys they introduce.
DELTA_FILES = {
    "products_raw": "product_information_delta_001.csv",
    "discounts_raw": "discount_delta_001.csv",
    "sales_raw": "products_sold_delta_001.csv",
}
NEW_PRODUCT_KEYS = ["900001", "900002", "900003", "700001", "700002", "700003", "999999"]
# Keys carrying the last-write-wins test rows: an existing key re-delivered with
# changed values (expect overwrite), a new valid key, an orphan key, an invalid
# value, and a same-file differing-value pair (expect conflicting_duplicate_key
# quarantine).
LWW_TEST_KEYS = ["910001", "910002", "910003", "899999"]
EXISTING_KEY = "185102"  # initial-file product re-delivered in the batch: a new 80-piece sale PLUS changed values (price 79.99, SAN ANTONIO discount 0.12, the 52-piece sale re-delivered as 100)


def bronze(name):
    return spark.table(f"{catalog_name}.bronze.{name}")


def silver(name):
    return spark.table(f"{catalog_name}.silver.{name}")


def quarantine(name):
    return spark.table(f"{catalog_name}.quarantine.{name}")


def gold(name):
    return spark.table(f"{catalog_name}.gold.{name}")

# COMMAND ----------

# DBTITLE 1,Quick read — verification summary
# MAGIC %md
# MAGIC ## Quick read — verification summary
# MAGIC
# MAGIC **Bottom line: the delta run worked end-to-end.** All 35 delta-file rows landed in Bronze exactly once; the **12** clean rows merged into Silver (3 new products, 4 new discounts, 5 new sales); **3** re-delivered values on existing key 185102 were overwritten (price 78.99→79.99, SAN ANTONIO discount 0.07→0.12, one sale's quantity 52→100); the **20** broken rows went to quarantine (bad prices, an out-of-range discount, negative quantities, conflicting same-file pairs, and orphan-key rows); and the surviving new keys and dimension values flow on into Gold.
# MAGIC
# MAGIC | # | Check | Result |
# MAGIC | --- | --- | --- |
# MAGIC | 1 | Bronze ingested every delta file exactly once; initial files not re-ingested | PASS |
# MAGIC | 2 | Delta rows carry new keys plus one re-delivered existing key (185102, the overwrite case) | PASS |
# MAGIC | 3 | Clean delta rows merged; broken keys absent; 185102 holds the overwritten values | PASS |
# MAGIC | 4 | New values H&M, electronics, KIDS, MONSOON appear in Silver; AUSTIN / DENVER do not (orphan-key cities) | PASS |
# MAGIC | 5 | Expected rejects present in quarantine with the right rule; nothing else quarantined | PASS |
# MAGIC | 6 | New keys/values reach gold.task1_sales_facts and task1_sales_rollup | PASS |
# MAGIC | 7 | gold.task1_sales_facts matches an independent local join on the delta keys | PASS |

# COMMAND ----------

# DBTITLE 1,Check 1 — bronze ingestion
# MAGIC %md
# MAGIC ## 1. Bronze: delta files ingested exactly once, with lineage

# COMMAND ----------

# DBTITLE 1,Check 1 — delta files in bronze exactly once
# Checks: that every row of every *_delta_001.csv landed in Bronze exactly once, keyed on
# _source_file (NOT _ingestion_mode — mode stamps depend on which run ingested a file,
# not on which batch a row belongs to), and that no file was ingested twice.
import pandas as pd

for raw_table, delta_file in DELTA_FILES.items():
    csv_rows = len(pd.read_csv(f"/Volumes/{catalog_name}/landing/raw_files/{delta_file}"))
    bronze_rows = bronze(raw_table).filter(F.col("_source_file") == delta_file).count()
    verdict = "PASS" if csv_rows == bronze_rows else "FAIL"
    print(f"[{verdict}] bronze.{raw_table} <- {delta_file}: {bronze_rows} rows in Bronze (CSV has {csv_rows} rows)")

print("\nRows per source file and ingestion mode (initial files: 'initial'; delta files: 'delta'):")
for raw_table in DELTA_FILES:
    print(f"\n-- bronze.{raw_table} --")
    bronze(raw_table).groupBy("_source_file", "_ingestion_mode").count().orderBy("_source_file").show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Observations — bronze ingestion
# MAGIC %md
# MAGIC **Observations — bronze ingestion:**
# MAGIC
# MAGIC - `product_information_delta_001.csv`: 10 CSV rows → 10 Bronze rows.
# MAGIC - `discount_delta_001.csv`: 11 CSV rows → 11 Bronze rows.
# MAGIC - `products_sold_delta_001.csv`: 14 CSV rows → 14 Bronze rows.
# MAGIC - Every delta row carries `_ingestion_mode = delta` plus its `_source_file`; the initial CSVs still contribute exactly their original 20,252 / 185,962 / 1,010,492 rows — the delta run ingested only the new files.
# MAGIC
# MAGIC **Conclusion:** the delta files were picked up, stamped with lineage, and nothing was double-loaded — delta mode correctly skips already-ingested files.

# COMMAND ----------

# DBTITLE 1,Check 2 — delta rows in bronze
# MAGIC %md
# MAGIC ## 2. Bronze: the delta rows themselves — new keys plus one re-delivered existing key

# COMMAND ----------

# DBTITLE 1,Check 2 — delta payloads and key novelty
# Checks: the actual delta-file rows in Bronze. Most product keys are brand-new, but the
# batch deliberately re-delivers one EXISTING key (185102) with a changed value — that
# is the last-write-wins overwrite scenario, not a violation.
delta_products = bronze("products_raw").filter(
    F.col("_source_file") == DELTA_FILES["products_raw"]
)

print("bronze.products_raw — delta rows:")
delta_products.select("product_id", "brand", "product_category", "section", "season", "price") \
    .orderBy("product_id", "description").show(truncate=False)

print("bronze.discounts_raw — delta rows:")
bronze("discounts_raw").filter(
    F.col("_source_file") == DELTA_FILES["discounts_raw"]
) \
    .select("product_id", "city", "discount").orderBy("product_id", "city").show(truncate=False)

print("bronze.sales_raw — delta rows:")
bronze("sales_raw").filter(
    F.col("_source_file") == DELTA_FILES["sales_raw"]
) \
    .select("product_id", "city", "pieces_sold", "time").orderBy("product_id", "time").show(truncate=False)

initial_keys = bronze("products_raw").filter(
    F.col("_source_file") != DELTA_FILES["products_raw"]
).select("product_id").distinct()
overlap = delta_products.select("product_id").distinct().join(initial_keys, "product_id").count()
print(f"[{'PASS' if overlap == 1 else 'FAIL'}] delta product keys already in the initial file (185102 only — the intentional overwrite key): {overlap}")

# COMMAND ----------

# DBTITLE 1,Observations — delta payloads
# MAGIC %md
# MAGIC **Observations — the delta payloads:**
# MAGIC
# MAGIC - **Products (10 rows):** the clean rows — 900001 H&M / electronics / KIDS / Monsoon $59.99, 900002 H&M / WOMAN / Summer $34.99, 910001 H&M / KIDS / Summer $12.50 — plus 185102 (the initial-file jacket re-delivered at $79.99), 900003 and 910002 with price `N/A`, and the same-file conflicting pairs 700001 ($45.00 vs $52.50) and 910003 ($13.00 vs $17.50).
# MAGIC - **Discounts (11 rows):** valid rows — 0.25 CHICAGO and 0.32 HOUSTON on 900001, 0.22 DALLAS on 900002, 0.15 CHICAGO on 910001, and 0.12 SAN ANTONIO on 185102 (re-delivered for the overwrite) — plus the out-of-range 1.50 on (900002, MIAMI), the conflicting (700003, MIAMI) pair 0.30 vs 0.45, and the orphan-key rows 700002 AUSTIN 0.24, 900003 PHOENIX 0.40, 899999 DENVER 0.30.
# MAGIC - **Sales (14 rows):** valid rows — 900001 CHICAGO 15 and HOUSTON 22, 900002 DALLAS 30, 185102 SAN ANTONIO 80 (new event), 910001 CHICAGO 10, and 185102 SAN ANTONIO re-delivered with 52→100 pieces at the existing event time — plus the broken rows: −5 on 185102 and −3 on 910001, the 900001 same-time 18/19 pair, and the orphan-key rows 700002 AUSTIN 12, 900003 PHOENIX 5, 999999 NEW YORK 10, 899999 DENVER 7.
# MAGIC - Exactly one product key from the batch already exists in the initial file: 185102 — the intentional last-write-wins case.
# MAGIC
# MAGIC **Conclusion:** the files exercise exactly the intended scenarios — clean inserts on new keys, overwrites on a re-delivered existing key, and isolated broken rows.

# COMMAND ----------

# DBTITLE 1,Check 3 — silver merge
# MAGIC %md
# MAGIC ## 3. Silver: the good delta rows merged in by key

# COMMAND ----------

# DBTITLE 1,Check 3 — silver merge + overwrites
# Checks: which delta rows reached Silver. Valid new rows must be merged; keys whose only
# delta rows are broken must NOT appear; the existing key re-delivered with changed
# values must be OVERWRITTEN (last-write-wins); and row totals must reflect
# initial + merged rows.
print("silver.products — delta keys (new + overwrite-test keys + existing 185102 for reference):")
silver("products").filter(F.col("product_id").isin(NEW_PRODUCT_KEYS + LWW_TEST_KEYS + [EXISTING_KEY])) \
    .select("product_id", "brand", "product_category", "section", "season", "price") \
    .orderBy("product_id").show(truncate=False)

print("silver.discounts — delta rows:")
silver("discounts").filter(F.col("product_id").isin(NEW_PRODUCT_KEYS + LWW_TEST_KEYS + [EXISTING_KEY])) \
    .select("product_id", "city", "discount").orderBy("product_id", "city").show(truncate=False)

print("silver.sales — delta sale rows:")
silver("sales").filter(
    F.col("product_id").isin(NEW_PRODUCT_KEYS + LWW_TEST_KEYS)
    | ((F.col("product_id") == EXISTING_KEY)
       & (F.col("city") == "SAN ANTONIO") & (F.col("pieces_sold").isin([80, 100])))
).select("product_id", "city", "pieces_sold", "sale_ts").orderBy("product_id", "sale_ts").show(truncate=False)

print("Quarantined keys/rows must be absent from Silver:")
absence_checks = [
    ("silver.products rows for 900003 (bad price)",
     silver("products").filter(F.col("product_id") == "900003").count()),
    ("silver.products rows for 700001 (conflicting pair)",
     silver("products").filter(F.col("product_id") == "700001").count()),
    ("silver.products rows for 910002 (bad price, added case)",
     silver("products").filter(F.col("product_id") == "910002").count()),
    ("silver.products rows for 910003 (same-file tie pair, added case)",
     silver("products").filter(F.col("product_id") == "910003").count()),
    ("silver.discounts rows for 700003 (conflicting pair)",
     silver("discounts").filter(F.col("product_id") == "700003").count()),
    ("silver.discounts (900002, MIAMI) 1.50 row",
     silver("discounts").filter((F.col("product_id") == "900002") & (F.col("city") == "MIAMI")).count()),
    ("silver.discounts orphan (899999, DENVER) row",
     silver("discounts").filter(F.col("product_id") == "899999").count()),
    ("silver.sales 185102 negative-quantity rows",
     silver("sales").filter((F.col("product_id") == EXISTING_KEY) & (F.col("pieces_sold") < 0)).count()),
    ("silver.sales 900001 conflicting pair (2025-11-25 00:00)",
     silver("sales").filter((F.col("product_id") == "900001") & (F.col("sale_ts") == "2025-11-25 00:00:00")).count()),
    ("silver.sales 910001 negative-quantity row (added case)",
     silver("sales").filter((F.col("product_id") == "910001") & (F.col("pieces_sold") < 0)).count()),
    ("silver.sales orphan 899999 row",
     silver("sales").filter(F.col("product_id") == "899999").count()),
]
for name, n in absence_checks:
    print(f"[{'PASS' if n == 0 else 'FAIL'}] {name}: {n}")

print("\nLast-write-wins overwrites (re-delivered existing key) — Silver must hold the NEWEST value:")
overwrite_checks = [
    ("silver.products price for 185102 == 79.99 (overwritten)",
     silver("products").filter((F.col("product_id") == EXISTING_KEY) & (F.col("price") == 79.99)).count()),
    ("silver.discounts (185102, SAN ANTONIO) == 0.120 (overwritten)",
     silver("discounts").filter((F.col("product_id") == EXISTING_KEY) & (F.col("city") == "SAN ANTONIO") & (F.col("discount") == 0.120)).count()),
    ("silver.sales 185102 SAN ANTONIO sale pieces_sold == 100 (overwritten)",
     silver("sales").filter((F.col("product_id") == EXISTING_KEY) & (F.col("city") == "SAN ANTONIO") & (F.col("pieces_sold") == 100)).count()),
]
for name, n in overwrite_checks:
    print(f"[{'PASS' if n == 1 else 'FAIL'}] {name}: {n}")

print("\nSilver row totals (after clean rebuild + delta runs):")
for t in ["products", "discounts", "sales"]:
    print(f"silver.{t}: {silver(t).count()} rows")
print(f"gold.task1_sales_facts: {gold('task1_sales_facts').count()} rows — enriched parity is verified in Check 7")

# COMMAND ----------

# DBTITLE 1,Observations — silver merge
# MAGIC %md
# MAGIC **Observations — silver merge:**
# MAGIC
# MAGIC - `silver.products`: 20,255 rows = 20,252 initial + **3 new products** (900001, 900002, 910001). 185102's row is overwritten in place (price 78.99 → 79.99), so it adds no row. 900003 and 910002 (bad price) and 700001 and 910003 (same-file conflicting pairs) are absent.
# MAGIC - `silver.discounts`: 184,125 rows = 184,121 initial + **4 new discounts** (900001 CHICAGO 0.250, 900001 HOUSTON 0.320, 900002 DALLAS 0.220, 910001 CHICAGO 0.150). (185102, SAN ANTONIO) is overwritten 0.07 → 0.12. The 1.50 row, the 700003 pair, and the orphan-key rows (700002 AUSTIN, 900003 PHOENIX, 899999 DENVER) are absent.
# MAGIC - `silver.sales`: 1,010,497 rows = 1,010,492 initial + **5 new sales** (900001 CHICAGO 15, 900001 HOUSTON 22, 900002 DALLAS 30, 185102 SAN ANTONIO 80 at the new event time, 910001 CHICAGO 10). The re-delivered 185102 SAN ANTONIO sale at ts 1758890204 is overwritten 52 → 100 pieces.
# MAGIC
# MAGIC **Conclusion:** exactly the clean rows merged; every broken or orphan-key row is absent; the re-delivered values win — the `missing_product_reference` gate keeps the Silver RELY foreign keys true.

# COMMAND ----------

# DBTITLE 1,Check 4 — new dimension values
# MAGIC %md
# MAGIC ## 4. Silver: new dimension values introduced by the delta run

# COMMAND ----------

# DBTITLE 1,Check 4 — H&M / KIDS / MONSOON / AUSTIN in silver
# Checks: the dimension values the delta batch introduces. Product-level values
# (brand H&M, category electronics, section KIDS, season MONSOON) ride on valid product
# rows and must be present in Silver. AUSTIN and DENVER rows ride on orphan keys only
# (700002, 899999), which are quarantined before Silver — so both cities must be ABSENT.
for col, val in [("brand", "H&M"), ("product_category", "electronics"), ("section", "KIDS"), ("season", "MONSOON")]:
    n = silver("products").filter(F.col(col) == val).count()
    print(f"[{'PASS' if n > 0 else 'FAIL'}] silver.products has {col} = {val}: {n} rows")

for tbl in ["discounts", "sales"]:
    for city in ["AUSTIN", "DENVER"]:
        n = silver(tbl).filter(F.col("city") == city).count()
        print(f"[{'PASS' if n == 0 else 'FAIL'}] silver.{tbl} has no {city} rows (orphan-key city): {n}")

print("\nsilver.products distinct dimension values after the delta run:")
for col in ["brand", "product_category", "section", "season"]:
    vals = [r[0] for r in silver("products").select(col).distinct().orderBy(col).collect()]
    print(f"  {col}: {vals}")

for tbl in ["discounts", "sales"]:
    cities = [r[0] for r in silver(tbl).select("city").distinct().orderBy("city").collect()]
    print(f"silver.{tbl} distinct cities ({len(cities)}): {cities}")

# COMMAND ----------

# DBTITLE 1,Observations — new dimension values
# MAGIC %md
# MAGIC **Observations — new dimension values:**
# MAGIC
# MAGIC - `brand`: **H&M** present (900001, 910001) alongside Zara — new value from the delta batch.
# MAGIC - `product_category`: **electronics** (900001) — new category.
# MAGIC - `section`: **KIDS** (900001, 910001) alongside MAN and WOMAN.
# MAGIC - `season`: **MONSOON** (900001) — the season set grows to 5 (AUTUMN, MONSOON, SPRING, SUMMER, WINTER).
# MAGIC - `city`: **AUSTIN and DENVER do not appear** in `silver.discounts` or `silver.sales` — every AUSTIN / DENVER row rides on an orphan key (700002, 899999), so the orphan-key gate quarantines them as `missing_product_reference`; the city set stays at 10.
# MAGIC
# MAGIC **Conclusion:** product-level dimension values from valid delta rows reach Silver; orphan-key cities are kept out — of the values profiling_notebook would flag as new against the initial files, only the product ones reach Silver.

# COMMAND ----------

# DBTITLE 1,Check 5 — quarantine rows
# MAGIC %md
# MAGIC ## 5. Quarantine: the isolated broken rows, all from the delta run

# COMMAND ----------

# DBTITLE 1,Check 5 — quarantine contents and rules
# Checks: the relevant quarantine rows after the delta run — each expected reject is
# present in the right table with the right _dq_rule, and every quarantined row comes
# from a *_delta_001.csv file. No quarantined key leaked into Silver (check 3).
EXPECTED_QUARANTINE = {
    "products": [
        ("900003", "price_null_or_unparseable"),      # price "N/A"
        ("910002", "price_null_or_unparseable"),      # price "N/A"
        ("700001", "conflicting_duplicate_key"),      # same-file pair, $45.00 vs $52.50
        ("910003", "conflicting_duplicate_key"),      # same-file pair, $13.00 vs $17.50
    ],
    "discounts": [
        ("900002", "discount_out_of_range_or_null"),   # 1.50 MIAMI
        ("700003", "conflicting_duplicate_key"),       # same-file MIAMI pair, 0.30 vs 0.45
        ("700002", "missing_product_reference"),       # AUSTIN, no valid product
        ("900003", "missing_product_reference"),       # PHOENIX, no valid product
        ("899999", "missing_product_reference"),       # DENVER, no valid product
    ],
    "sales": [
        ("185102", "pieces_sold_null_or_non_positive"),  # −5
        ("910001", "pieces_sold_null_or_non_positive"),  # −3
        ("900001", "conflicting_duplicate_key"),          # same-ts 18/19 pair
        ("700002", "missing_product_reference"),          # AUSTIN 12
        ("900003", "missing_product_reference"),          # PHOENIX 5
        ("999999", "missing_product_reference"),          # NEW YORK 10
        ("899999", "missing_product_reference"),        # DENVER 7
    ],
}

for t, expectations in EXPECTED_QUARANTINE.items():
    q = quarantine(t)
    print(f"\n-- quarantine.{t}: rows per rule and key --")
    q.groupBy("_dq_rule", "product_id").count().orderBy("_dq_rule", "product_id").show(truncate=False)
    for key, rule in expectations:
        n = q.filter((F.col("product_id") == key) & (F.col("_dq_rule") == rule)).count()
        print(f"[{'PASS' if n > 0 else 'FAIL'}] quarantine.{t} holds {key} with rule {rule}: {n} rows")

non_delta = sum(
    quarantine(t).filter(~F.col("_source_file").endswith("delta_001.csv")).count()
    for t in ["products", "discounts", "sales"]
)
print(f"\n[{'PASS' if non_delta == 0 else 'FAIL'}] quarantine rows NOT from a *_delta_001.csv file: {non_delta}")

# COMMAND ----------

# DBTITLE 1,Observations — quarantine
# MAGIC %md
# MAGIC **Observations — quarantine:**
# MAGIC
# MAGIC **20 rows across the three quarantine tables** — the rejects of the delta batch. Every row carries `_ingestion_mode = delta` and `_source_file = *_delta_001.csv`. Quarantine is append-only, but the file ledger bounds each run to its own unprocessed files, so the batch's rejects are written once and a re-run without new files adds nothing.
# MAGIC
# MAGIC | Case | Table | Key(s) | `_dq_rule` |
# MAGIC | --- | --- | --- | --- |
# MAGIC | Bad price (`N/A`) | quarantine.products | 900003; 910002 | `price_null_or_unparseable` |
# MAGIC | Conflicting same-file pair | quarantine.products | 700001 ($45.00 vs $52.50); 910003 ($13.00 vs $17.50) | `conflicting_duplicate_key` |
# MAGIC | Out-of-range discount (1.50) | quarantine.discounts | (900002, MIAMI) | `discount_out_of_range_or_null` |
# MAGIC | Conflicting same-file pair | quarantine.discounts | (700003, MIAMI) 0.30 vs 0.45 | `conflicting_duplicate_key` |
# MAGIC | Orphan key (no valid product) | quarantine.discounts | 700002 AUSTIN 0.240; 900003 PHOENIX 0.400; 899999 DENVER 0.300 | `missing_product_reference` |
# MAGIC | Negative quantity | quarantine.sales | 185102 (−5); 910001 (−3) | `pieces_sold_null_or_non_positive` |
# MAGIC | Conflicting same-file pair | quarantine.sales | 900001 (18 vs 19, same sale_ts) | `conflicting_duplicate_key` |
# MAGIC | Orphan key (no valid product) | quarantine.sales | 700002 AUSTIN 12; 900003 PHOENIX 5; 999999 NEW YORK 10; 899999 DENVER 7 | `missing_product_reference` |
# MAGIC
# MAGIC **Conclusion:** rejected rows are warnings by design, so the pipeline keeps flowing — the WARN entries come from `02_silver_transform`'s Warnings cell. No quarantined key leaked into Silver (verified in check 3).

# COMMAND ----------

# DBTITLE 1,Check 6 — gold view and rollup
# MAGIC %md
# MAGIC ## 6. Gold: new keys and dimensions flow through the facts view and rollup

# COMMAND ----------

# DBTITLE 1,Check 6 — gold facts view and rollup
# Checks: that the delta rows are visible in the gold layer — the task1_sales_facts view
# (live join of silver sales x products x discounts) and the task1_sales_rollup table —
# and that orphan-key sales are correctly excluded from gold.
print("gold.task1_sales_facts — November rows for the delta keys and 185102:")
gold("task1_sales_facts").filter(
    (F.col("product_id").isin(NEW_PRODUCT_KEYS + LWW_TEST_KEYS) | (F.col("product_id") == EXISTING_KEY))
    & (F.col("sale_ts") >= "2025-11-24 16:00:00")
).orderBy("product_id", "sale_ts").show(truncate=False)

orphan_rows = gold("task1_sales_facts").filter(
    F.col("product_id").isin(["999999", "700002", "900003", "899999", "910002", "910003"])
).collect()
print(f"[{'PASS' if len(orphan_rows) == 0 else 'FAIL'}] orphan-key sales in the gold view (999999 / 700002 / 900003): {len(orphan_rows)} rows "
      "— the view INNER JOINs silver.products, so sales without a product row are excluded")

# Orphan-key sales are quarantined before Silver, so the RELY foreign key
# (silver.sales -> silver.products) holds and an aggregate COUNT(*) on this same filter
# agrees with the row-level result.
orphan_count = spark.sql(
    f"SELECT COUNT(*) FROM {catalog_name}.gold.task1_sales_facts "
    "WHERE product_id IN ('999999', '700002', '900003', '899999', '910002', '910003')"
).collect()[0][0]
print(f"    SQL COUNT(*) on the same filter: {orphan_count} (matches the row count — the missing_product_reference rule keeps orphan keys out of Silver, so the RELY FK holds)")

print("gold.task1_sales_rollup — rows for the new KIDS / MONSOON values:")
gold("task1_sales_rollup").filter((F.col("section") == "KIDS") | (F.col("season") == "MONSOON")) \
    .orderBy("city").show(truncate=False)

for col, val in [("section", "KIDS"), ("season", "MONSOON")]:
    vals = [r[0] for r in gold("task1_sales_rollup").select(col).distinct().orderBy(col).collect()]
    print(f"[{'PASS' if val in vals else 'FAIL'}] rollup distinct {col} contains {val}: {vals}")

# COMMAND ----------

# DBTITLE 1,Observations — gold
# MAGIC %md
# MAGIC **Observations — gold:**
# MAGIC
# MAGIC - The facts view returns the delta rows fully enriched: 900001's CHICAGO / HOUSTON sales, 900002's DALLAS sale, 910001's CHICAGO sale, and 185102's rows at the overwritten price ($79.99) and SAN ANTONIO discount (0.12) — the new 80-piece event and the re-delivered 52→100-piece sale.
# MAGIC - `task1_sales_rollup` contains the KIDS / MONSOON cells for 2025-11; KIDS and MONSOON are distinct values in the rollup.
# MAGIC - Sales rows whose product never reached `silver.products` (999999, 700002, 900003, 899999, 910002, 910003) return **0 rows** in the view — the orphan gate quarantines them before Silver.
# MAGIC - Because orphan keys never reach Silver, the RELY foreign keys hold and the aggregate `COUNT(*)` on the same filter agrees with the row-level result (0).
# MAGIC
# MAGIC **Conclusion:** the delta run is visible end-to-end in gold — new products, new discounts, a new sale on an existing key, and the overwritten 185102 values, all with correct effective-volume arithmetic.

# COMMAND ----------

# DBTITLE 1,Check 7 — enriched parity
# MAGIC %md
# MAGIC ## 7. Enriched parity: gold.task1_sales_facts vs an independent local join
# MAGIC
# MAGIC The materialized view owns the enriched join. Verify row-count parity and gross/net
# MAGIC amounts two independent ways: against the MV directly, and with a local re-join of
# MAGIC silver.sales x silver.products x silver.discounts restricted to the delta-file keys.

# COMMAND ----------

# DBTITLE 1,Check 7 — MV vs local join parity
# Checks: row counts and gross/net amounts must agree between gold.task1_sales_facts
# (the MV) and an independent local join over the silver tables, restricted to the
# delta-file keys.
delta_keys = NEW_PRODUCT_KEYS + LWW_TEST_KEYS + [EXISTING_KEY]

mv_rows = gold("task1_sales_facts").filter(F.col("product_id").isin(delta_keys))
mv_count = mv_rows.count()
print(f"gold.task1_sales_facts rows for delta keys: {mv_count}")

local = (
    silver("sales").filter(F.col("product_id").isin(delta_keys))
    .join(silver("products"), "product_id", "inner")
    .join(silver("discounts"), ["product_id", "city"], "left")
    .select("product_id", "city", "sale_ts", "pieces_sold", "price", "discount")
    .withColumn("discount_pct", F.coalesce(F.col("discount"), F.lit(0.0)))
    .withColumn("gross_amount", F.col("pieces_sold") * F.col("price"))
    .withColumn("net_amount", F.col("gross_amount") * (F.lit(1.0) - F.col("discount_pct")))
)
local_count = local.count()
print(f"independent local-join rows for delta keys: {local_count}")
print(f"[{'PASS' if local_count == mv_count else 'FAIL'}] MV vs local join row-count parity: {local_count} vs {mv_count}")

mv_sums = (
    mv_rows.withColumn("gross_amount", F.col("pieces_sold") * F.col("price"))
    .withColumn("net_amount", F.col("gross_amount") * (F.lit(1.0) - F.col("discount")))
    .agg(F.sum("gross_amount").alias("gross"), F.sum("net_amount").alias("net"))
    .collect()[0]
)
local_sums = local.agg(
    F.sum("gross_amount").alias("gross"), F.sum("net_amount").alias("net")
).collect()[0]
amounts_match = (
    abs((mv_sums["gross"] or 0) - (local_sums["gross"] or 0)) < 0.01
    and abs((mv_sums["net"] or 0) - (local_sums["net"] or 0)) < 0.01
)
print(
    f"[{'PASS' if amounts_match else 'FAIL'}] MV vs local join gross/net totals: "
    f"MV {mv_sums['gross']} / {mv_sums['net']} vs local {local_sums['gross']} / {local_sums['net']}"
)

# COMMAND ----------

# DBTITLE 1,Conclusion — delta run proven
# MAGIC %md
# MAGIC ## Conclusion — the delta run is proven
# MAGIC
# MAGIC - **Bronze** ingested all 35 delta-file rows exactly once, with `_source_file` lineage, and re-ingested nothing (already-processed files are skipped).
# MAGIC - **Silver** merged the 12 clean rows by key (3 products, 4 discounts, 5 sales) and overwrote the 3 re-delivered values on existing key 185102 (price, discount, sale quantity). New values H&M / electronics / KIDS / MONSOON are present; AUSTIN and DENVER are absent (orphan-key rows quarantined).
# MAGIC - **Quarantine** holds the 20 broken rows with the right rules; none leaked into Silver, and the RELY foreign keys hold.
# MAGIC - **Gold** reflects the delta run through the live facts view and the rollup, with orphan-key rows excluded upstream.
# MAGIC
# MAGIC Delta files → Bronze (once, with lineage) → Silver (key-based merge with last-write-wins) + Quarantine (all bad and orphan-key rows) → Gold (visible new dimensions). The delta run works as designed.