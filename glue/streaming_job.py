"""AWS Glue streaming job: Kinesis -> validate -> enrich -> geofence -> S3 + DynamoDB.

Per micro-batch (foreachBatch):
  1. validate events; malformed ones go to s3://<bucket>/quarantine/ with a reason
  2. broadcast-join customer profiles, towers and the precomputed tower->store-zone map
  3. append ALL valid enriched events to s3://<bucket>/enriched/ (Parquet, dt/hr partitions)
  4. flag opted-in customers inside a store zone and write them to DynamoDB with a
     conditional write (one offer per customer per store per TTL window, see ADR 0001)

The pure functions below (transform, extract_flags, write_flags) are unit-tested locally;
only main() needs the Glue runtime. pyspark/awsglue are imported lazily for that reason.
Avoid Python 3.11-only syntax: this file must also import on local Python 3.10.
"""

from __future__ import annotations

import json
import sys
import time
from datetime import datetime
from functools import reduce

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

# All fields are read as STRING so that bad values reach our own validation
# instead of being silently nulled by the connector's schema enforcement.
EVENT_SCHEMA_DDL = (
    "`event_id` STRING, `customer_id` STRING, `tower_id` STRING, `event_type` STRING, `ts` STRING"
)
REQUIRED_FIELDS = ("event_id", "customer_id", "tower_id", "event_type", "ts")
TS_PATTERN = "yyyy-MM-dd'T'HH:mm:ss.SSSX"


# --------------------------------------------------------------------------- Spark logic
def transform(events, customers, towers, zones):
    """Split a batch into (good, quarantine) DataFrames.

    events needs: event_id, customer_id, tower_id, event_type, ts (string), ingest_ts.
    """
    from pyspark.sql import functions as F

    towers_ref = towers.select("tower_id", F.lit(True).alias("_known_tower"))
    customers_ref = customers.select(
        "customer_id",
        "segment",
        "age_band",
        # try_cast: a bad value becomes NULL instead of failing the batch (strict ANSI mode raises)
        F.expr("try_cast(marketing_opt_in AS boolean)").alias("marketing_opt_in"),
        F.lit(True).alias("_known_customer"),
    )
    zones_ref = zones.groupBy("tower_id").agg(F.collect_set("store_id").alias("zone_store_ids"))

    missing = reduce(
        lambda a, b: a | b,
        [F.col(c).isNull() | (F.trim(F.col(c)) == "") for c in REQUIRED_FIELDS],
    )
    reason = (
        F.when(missing, "missing_fields")
        .when(F.col("event_ts").isNull(), "bad_timestamp")
        .when(F.col("_known_tower").isNull(), "unknown_tower")
        .when(F.col("_known_customer").isNull(), "unknown_customer")
    )

    annotated = (
        # try_to_timestamp: a malformed ts becomes NULL (-> quarantine) in every Spark mode;
        # to_timestamp would raise under ANSI mode, which Spark 4 enables by default.
        events.withColumn("event_ts", F.try_to_timestamp(F.col("ts"), F.lit(TS_PATTERN)))
        .join(F.broadcast(towers_ref), "tower_id", "left")
        .join(F.broadcast(zones_ref), "tower_id", "left")
        .join(F.broadcast(customers_ref), "customer_id", "left")
        .withColumn("reject_reason", reason)
    )

    good = (
        annotated.filter(F.col("reject_reason").isNull())
        .dropDuplicates(["event_id"])  # in-batch dedupe; Spark sinks are at-least-once
        .withColumn(
            "zone_store_ids",
            F.coalesce(F.col("zone_store_ids"), F.array().cast("array<string>")),
        )
        .withColumn("in_zone", F.size("zone_store_ids") > 0)
        .withColumn("dt", F.date_format("event_ts", "yyyy-MM-dd"))
        .withColumn("hr", F.hour("event_ts"))
        .select(
            "event_id",
            "customer_id",
            "tower_id",
            "event_type",
            "event_ts",
            "ingest_ts",
            "segment",
            "age_band",
            "marketing_opt_in",
            "in_zone",
            "zone_store_ids",
            "dt",
            "hr",
        )
    )

    bad = annotated.filter(F.col("reject_reason").isNotNull()).select(
        "event_id",
        "customer_id",
        "tower_id",
        "event_type",
        "ts",
        "ingest_ts",
        "reject_reason",
        F.date_format(F.coalesce(F.col("event_ts"), F.col("ingest_ts")), "yyyy-MM-dd").alias("dt"),
    )
    return good, bad


def extract_flags(good):
    """One row per (customer, store) for opted-in customers currently inside a zone."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    first_hit = Window.partitionBy("customer_id", "store_id").orderBy("event_ts")
    return (
        good.filter(F.col("in_zone") & F.col("marketing_opt_in"))
        .select(
            "customer_id",
            "tower_id",
            "event_id",
            "event_ts",
            F.explode("zone_store_ids").alias("store_id"),
        )
        .withColumn("_rn", F.row_number().over(first_hit))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


# ------------------------------------------------------------------------ DynamoDB sink
def write_flags(flags, table_name, ttl_hours=24, client=None, now=None):
    """Conditional-write each flag. A rejected write means 'already offered' (ADR 0001).

    Condition: item absent OR its TTL already passed (DynamoDB deletes expired items lazily,
    so an expired item may still exist and must not block a new offer).
    """
    client = client or boto3.client(
        "dynamodb", config=Config(retries={"max_attempts": 10, "mode": "standard"})
    )
    now_s = int(time.time() if now is None else now)
    stats = {"new": 0, "duplicate": 0}
    for f in flags:
        flagged_at = f["event_ts"]
        if isinstance(flagged_at, datetime):
            flagged_at = flagged_at.isoformat(timespec="milliseconds")
        item = {
            "pk": {"S": f"{f['customer_id']}#{f['store_id']}"},
            "customer_id": {"S": f["customer_id"]},
            "store_id": {"S": f["store_id"]},
            "tower_id": {"S": f["tower_id"]},
            "event_id": {"S": f["event_id"]},
            "flagged_at": {"S": str(flagged_at)},
            "expires_at": {"N": str(now_s + int(ttl_hours * 3600))},
        }
        try:
            client.put_item(
                TableName=table_name,
                Item=item,
                ConditionExpression="attribute_not_exists(#pk) OR #exp < :now",
                ExpressionAttributeNames={"#pk": "pk", "#exp": "expires_at"},
                ExpressionAttributeValues={":now": {"N": str(now_s)}},
            )
            stats["new"] += 1
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise
            stats["duplicate"] += 1
    return stats


# -------------------------------------------------------------------------- Health metrics
METRIC_NAMESPACE = "GeoCampaign/Streaming"
METRIC_FIELDS = {
    "events_in": "EventsIn",
    "good": "Good",
    "quarantined": "Quarantined",
    "flags_new": "FlagsNew",
    "flags_duplicate": "FlagsDuplicate",
}


def publish_metrics(batch_stats, environment, client=None):
    """Per-batch health metrics for the dashboard and alarms. Never fails the batch."""
    try:
        client = client or boto3.client("cloudwatch")
        dimensions = [{"Name": "Environment", "Value": environment}]
        client.put_metric_data(
            Namespace=METRIC_NAMESPACE,
            MetricData=[
                {
                    "MetricName": metric,
                    "Dimensions": dimensions,
                    "Value": float(batch_stats[field]),
                    "Unit": "Count",
                }
                for field, metric in METRIC_FIELDS.items()
            ],
        )
    except Exception as exc:  # observability must never break the stream
        print(json.dumps({"warning": "metrics_publish_failed", "error": str(exc)}), flush=True)


# --------------------------------------------------------------------------- Glue wiring
def load_reference(spark, bucket):
    """Reloaded every micro-batch (tiny CSVs) so reference updates need no job restart."""

    def read(name):
        return spark.read.option("header", "true").csv(f"s3://{bucket}/reference/{name}/{name}.csv")

    return read("customers"), read("towers"), read("tower_zones")


def make_batch_processor(bucket, table_name, ttl_hours, environment):
    def process_batch(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        spark = batch_df.sparkSession
        customers, towers, zones = load_reference(spark, bucket)

        events = batch_df.withColumnRenamed("__src_timestamp", "ingest_ts").persist()
        good, bad = transform(events, customers, towers, zones)
        good = good.persist()

        good.write.mode("append").partitionBy("dt", "hr").parquet(f"s3://{bucket}/enriched/")
        bad.write.mode("append").partitionBy("dt").parquet(f"s3://{bucket}/quarantine/")

        flags = [r.asDict() for r in extract_flags(good).collect()]
        stats = write_flags(flags, table_name, ttl_hours)

        batch_stats = {
            "batch_id": batch_id,
            "events_in": events.count(),
            "good": good.count(),
            "quarantined": bad.count(),
            "flags_new": stats["new"],
            "flags_duplicate": stats["duplicate"],
        }
        # stdout is block-buffered off a TTY; flush so CloudWatch sees the line now
        print(json.dumps(batch_stats), flush=True)
        publish_metrics(batch_stats, environment)
        good.unpersist()
        events.unpersist()

    return process_batch


def main():
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(
        sys.argv,
        [
            "JOB_NAME",
            "STREAM_ARN",
            "DATA_BUCKET",
            "TABLE_NAME",
            "STARTING_POSITION",
            "DEDUP_TTL_HOURS",
            "WINDOW_SIZE",
            "ENVIRONMENT",
        ],
    )
    glue = GlueContext(SparkContext())
    glue.spark_session.conf.set("spark.sql.session.timeZone", "UTC")
    job = Job(glue)
    job.init(args["JOB_NAME"], args)
    print(json.dumps({"event": "job_started", "stream": args["STREAM_ARN"]}), flush=True)

    frame = glue.create_data_frame.from_options(
        connection_type="kinesis",
        connection_options={
            "streamARN": args["STREAM_ARN"],
            "classification": "json",
            "inferSchema": "false",
            "schema": EVENT_SCHEMA_DDL,
            "startingPosition": args["STARTING_POSITION"],
            "addRecordTimestamp": "true",  # adds __src_timestamp (stream arrival time)
            "emitConsumerLagMetrics": "true",
            "avoidEmptyBatches": "true",
        },
        transformation_ctx="kinesis_source",
    )
    glue.forEachBatch(
        frame=frame,
        batch_function=make_batch_processor(
            args["DATA_BUCKET"],
            args["TABLE_NAME"],
            int(args["DEDUP_TTL_HOURS"]),
            args["ENVIRONMENT"],
        ),
        options={
            "windowSize": args["WINDOW_SIZE"],
            "checkpointLocation": f"s3://{args['DATA_BUCKET']}/checkpoints/{args['JOB_NAME']}/",
        },
    )
    job.commit()


if __name__ == "__main__":
    main()
