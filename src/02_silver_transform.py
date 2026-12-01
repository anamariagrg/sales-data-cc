# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Title
# MAGIC %md
# MAGIC # 02 — Silver Transform
# MAGIC Select unprocessed Bronze files using the Silver ledger, then validate, cast, and
# MAGIC normalize rows. Quarantine invalid rows, resolve duplicate keys, and check product
# MAGIC references for sales and discounts before writing the Silver Delta tables.
# MAGIC Report quality warnings, declare constraints, and register files after successful writes.
# MAGIC Initial mode resets the ledger and rebuilds Silver from the full Bronze history.

# COMMAND ----------

# MAGIC %run ./common/config

# COMMAND ----------

# MAGIC %run ./common/quality_checks

# COMMAND ----------

# MAGIC %run ./common/silver

# COMMAND ----------

# DBTITLE 1,Slice setup
# initial mode rebuilds silver from scratch: forget which files were already
# processed so this run slices the FULL bronze history.
if load_mode == "initial":
    reset_silver_ledger()
    print("initial mode: silver file ledger reset — reprocessing every bronze file")

# COMMAND ----------

# DBTITLE 1,products md
# MAGIC %md
# MAGIC ## silver.products
# MAGIC Slice to unprocessed bronze files only (left-anti join against
# MAGIC `control.silver_processed_files`), then cast and split by `product_id`.

# COMMAND ----------

# DBTITLE 1,products
bronze_products = unprocessed_bronze(
    snake_case_columns(spark.table(table_name("bronze", "products_raw"))),
    "products_raw",
)
tagged_products = cast_products(bronze_products)
(
    valid_products,
    quarantine_products,
    deduped_products_count,
    superseded_products_count,
) = split_products(tagged_products)

write_silver_table(
    valid_products, table_name("silver", "products"), ["product_id"], load_mode
)
write_quarantine_table(
    quarantine_products, table_name("quarantine", "products"), load_mode
)

print(
    f"products: valid={valid_products.count()}, "
    f"quarantined={quarantine_products.count()}, deduped={deduped_products_count}, "
    f"superseded_keys={superseded_products_count} (slice={bronze_products.count()})"
)

# COMMAND ----------

# DBTITLE 1,discounts md
# MAGIC %md
# MAGIC ## silver.discounts
# MAGIC The orphan gate compares against the merged `silver.products` state — not just
# MAGIC this run's slice — so a product from an earlier run keeps its discounts valid.

# COMMAND ----------

# DBTITLE 1,discounts
bronze_discounts = unprocessed_bronze(
    snake_case_columns(spark.table(table_name("bronze", "discounts_raw"))), "discounts_raw"
)
tagged_discounts = cast_discounts(bronze_discounts)
(
    valid_discounts,
    quarantine_discounts,
    deduped_discounts_count,
    superseded_discounts_count,
) = split_discounts(
    tagged_discounts,
    # Merged silver state: products written by ANY previous run count as valid
    # references, not just this run's slice.
    reference_product_ids=spark.table(table_name("silver", "products")).select("product_id"),
)

write_silver_table(
    valid_discounts, table_name("silver", "discounts"), ["product_id", "city"], load_mode
)
write_quarantine_table(quarantine_discounts, table_name("quarantine", "discounts"), load_mode)

print(
    f"discounts: valid={valid_discounts.count()}, "
    f"quarantined={quarantine_discounts.count()}, deduped={deduped_discounts_count}, "
    f"superseded_keys={superseded_discounts_count} (slice={bronze_discounts.count()})"
)

# COMMAND ----------

# DBTITLE 1,sales md
# MAGIC %md
# MAGIC ## silver.sales
# MAGIC Event key `(product_id, city, sale_ts)`; the orphan gate compares against the
# MAGIC merged `silver.products` state.

# COMMAND ----------

# DBTITLE 1,sales
bronze_sales = unprocessed_bronze(
    snake_case_columns(spark.table(table_name("bronze", "sales_raw"))), "sales_raw"
)
tagged_sales = cast_sales(bronze_sales)
(
    valid_sales,
    quarantine_sales,
    deduped_sales_count,
    superseded_sales_count,
) = split_sales(
    tagged_sales,
    reference_product_ids=spark.table(table_name("silver", "products")).select("product_id"),
)

write_silver_table(
    valid_sales, table_name("silver", "sales"), ["product_id", "city", "sale_ts"], load_mode
)
write_quarantine_table(quarantine_sales, table_name("quarantine", "sales"), load_mode)

print(
    f"sales: valid={valid_sales.count()}, quarantined={quarantine_sales.count()}, "
    f"deduped={deduped_sales_count}, superseded_keys={superseded_sales_count} "
    f"(slice={bronze_sales.count()})"
)

# COMMAND ----------

# DBTITLE 1,Warnings md
# MAGIC %md
# MAGIC ## Warnings — informational, never fail the run
# MAGIC Quarantine rule breakdown per entity, last-write-wins superseded keys, sales
# MAGIC without a discount row (Gold coalesces the missing discount to 0 by design), and
# MAGIC catalog products never sold.
# MAGIC
# MAGIC ### Known limitations (accepted gaps)
# MAGIC - Late-arriving products do NOT replay sales/discounts quarantined earlier as
# MAGIC   `missing_product_reference` — those rows stay in quarantine until manually
# MAGIC   handled.
# MAGIC - Silver never re-derives rows when a discount arrives late — gold's
# MAGIC   `task1_sales_facts` live join absorbs new discounts for free; silver holds only
# MAGIC   the raw relational rows.
# MAGIC - Two rows for one key inside the SAME file with differing values are quarantined
# MAGIC   as `conflicting_duplicate_key` (bronze has no row order, so no safe winner).
# MAGIC - Each run processes only bronze files not yet in `control.silver_processed_files`;
# MAGIC   `initial` mode truncates the ledger and rebuilds everything.

# COMMAND ----------

# DBTITLE 1,Warnings
for entity, quarantine_df in (
    ("products", quarantine_products),
    ("discounts", quarantine_discounts),
    ("sales", quarantine_sales),
):
    total = quarantine_df.count()
    if total:
        print(f"[WARN] quarantine.{entity}: {total} row(s), {quarantine_rule_counts(quarantine_df)}")

for entity, superseded_count in (
    ("products", superseded_products_count),
    ("discounts", superseded_discounts_count),
    ("sales", superseded_sales_count),
):
    if superseded_count:
        print(
            f"[WARN] silver.{entity}: {superseded_count} key(s) had older rows "
            "superseded by newer values (last-write-wins)"
        )

silver_sales = spark.table(table_name("silver", "sales"))
silver_discounts = spark.table(table_name("silver", "discounts"))
silver_products = spark.table(table_name("silver", "products"))

sales_without_discount = anti_join_count(silver_sales, silver_discounts, ["product_id", "city"])
if sales_without_discount:
    print(
        f"[WARN] {sales_without_discount} distinct (product_id, city) pair(s) in sales "
        "have no discount row"
    )

zero_sales_products = anti_join_count(silver_products, silver_sales, ["product_id"])
if zero_sales_products:
    print(f"[WARN] {zero_sales_products} product_id(s) never sold")

# COMMAND ----------

# DBTITLE 1,Re-declare silver constraints
# overwriteSchema (initial mode) drops Delta constraints; re-declared here every
# run (idempotent — a no-op metadata check once already applied).
declare_silver_constraints(catalog)

# COMMAND ----------

# DBTITLE 1,Ledger registration
# Register the run's files ONLY after every silver write and the constraint
# re-declaration succeeded. A failure before this cell leaves the files
# unprocessed, so the next run safely retries the same slice (silver's MERGE is
# idempotent). A delta run with no new files registers nothing — a no-op.
for entity, slice_df in (
    ("products_raw", bronze_products),
    ("discounts_raw", bronze_discounts),
    ("sales_raw", bronze_sales),
):
    n_files = register_processed_files(entity, slice_df.select("_source_file"))
    print(f"ledger: {entity} — {n_files} file(s) registered as processed")