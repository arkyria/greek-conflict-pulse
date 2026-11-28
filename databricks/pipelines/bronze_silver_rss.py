# Lakeflow Declarative Pipeline (formerly Delta Live Tables).
#
# Bronze: Auto Loader picks up every new JSONL file the poller writes.
# Silver: one row per article (latest version wins), with basic quality rules.
# Ref:    the source registry, refreshed from the CSV in the config volume.
#
# Uses the `dlt` module, which Databricks still supports. The newer equivalent
# is `from pyspark import pipelines as dp` - switching later is a rename.

import dlt
from pyspark.sql import functions as F

CATALOG = spark.conf.get("gcp.catalog", "gcp")  # noqa: F821  (spark is provided by the runtime)
LANDING = f"/Volumes/{CATALOG}/bronze/landing"
CONFIG = f"/Volumes/{CATALOG}/ref/config"

RSS_SCHEMA_HINTS = (
    "item_id STRING, source_id STRING, feed_url STRING, guid STRING, url STRING, "
    "title STRING, summary STRING, authors ARRAY<STRING>, categories ARRAY<STRING>, "
    "published_at TIMESTAMP, updated_at TIMESTAMP, language STRING, "
    "fetched_at TIMESTAMP, ingest_run_id STRING, raw_entry STRING"
)


def _autoload(dataset: str, hints: str | None = None):
    reader = (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
    )
    if hints:
        reader = reader.option("cloudFiles.schemaHints", hints)
    return (
        reader.load(f"{LANDING}/{dataset}/")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


# ---------------------------------------------------------------- Bronze ----
@dlt.table(
    name=f"{CATALOG}.bronze.rss_items",
    comment="Every RSS item exactly as the poller saw it. Append-only.",
    table_properties={"quality": "bronze"},
)
@dlt.expect("has_item_id", "item_id IS NOT NULL")
def bronze_rss_items():
    return _autoload("rss_items", RSS_SCHEMA_HINTS)


@dlt.table(
    name=f"{CATALOG}.bronze.feed_runs",
    comment="One row per feed per polling run - use it to monitor feed health.",
    table_properties={"quality": "bronze"},
)
def bronze_feed_runs():
    return _autoload(
        "feed_runs",
        "started_at TIMESTAMP, http_status INT, items_total INT, items_new INT, "
        "duration_ms INT, consecutive_failures INT",
    )


# ---------------------------------------------------------------- Ref -------
@dlt.table(
    name=f"{CATALOG}.ref.sources",
    comment="Source registry (outlet, leaning, owner). Upload a new CSV to refresh.",
)
def ref_sources():
    return (
        spark.read.option("header", "true").option("multiLine", "true")  # noqa: F821
        .csv(f"{CONFIG}/sources.csv")
        .withColumn("priority", F.col("priority").cast("int"))
        .withColumn("feed_verified", F.col("feed_verified").cast("boolean"))
    )


# ---------------------------------------------------------------- Silver ----
@dlt.view(comment="Bronze rows that pass quality rules, ready for de-duplication.")
@dlt.expect_or_drop("valid_url", "url RLIKE '^https?://'")
@dlt.expect_or_drop("has_title", "length(trim(title)) > 0")
@dlt.expect("published_not_in_future", "published_at IS NULL OR published_at <= fetched_at + INTERVAL 1 DAY")
def rss_items_clean():
    return (
        dlt.read_stream(f"{CATALOG}.bronze.rss_items")
        .withColumn("published_at", F.coalesce("published_at", "fetched_at"))
        .withColumn("published_date", F.to_date("published_at"))
        .drop("raw_entry", "_rescued_data")
    )


dlt.create_streaming_table(
    name=f"{CATALOG}.silver.articles",
    comment="One row per article. Same article seen again (e.g. edited title) -> row is updated.",
    table_properties={"quality": "silver"},
)

dlt.apply_changes(
    target=f"{CATALOG}.silver.articles",
    source="rss_items_clean",
    keys=["item_id"],
    sequence_by=F.col("fetched_at"),
    stored_as_scd_type=1,
)
