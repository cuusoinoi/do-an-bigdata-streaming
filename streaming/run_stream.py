"""
Spark Structured Streaming: Kafka -> LightGBM predict -> alerts.

Mỗi Kafka message = 1 user test (msno + 25 cột profile).
Spark predict trực tiếp từ message — không window, không join parquet.

Usage (from DoAn/):
  python streaming/run_stream.py --timeout 0

Start Docker Kafka first, then run this, then producer in another terminal.
"""
import argparse
import sys
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))


def _configure_java_env():
    """Spark 3.5 + Hadoop on Windows needs JVM flags (esp. Java 17+)."""
    import os

    hadoop_home = ROOT / "hadoop_home"
    hadoop_bin = hadoop_home / "bin"
    hadoop_home.mkdir(exist_ok=True)
    hadoop_bin.mkdir(exist_ok=True)
    os.environ.setdefault("HADOOP_HOME", str(hadoop_home))
    os.environ.setdefault("hadoop.home.dir", str(hadoop_home))
    bin_path = str(hadoop_bin)
    if bin_path not in os.environ.get("PATH", ""):
        os.environ["PATH"] = f"{bin_path};{os.environ.get('PATH', '')}"

    jvm_opts = " ".join([
        "--add-opens=java.base/java.lang=ALL-UNNAMED",
        "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
        "--add-opens=java.base/java.io=ALL-UNNAMED",
        "--add-opens=java.base/java.util=ALL-UNNAMED",
        "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED",
        "-Djdk.security.auth.subject.domainCombiner=false",
    ])
    existing = os.environ.get("JAVA_TOOL_OPTIONS", "")
    if jvm_opts not in existing:
        os.environ["JAVA_TOOL_OPTIONS"] = f"{existing} {jvm_opts}".strip()


_configure_java_env()

from scoring import (  # noqa: E402
    PROFILE_COLS,
    build_feature_matrix,
    load_artifacts,
    patch_pipeline_info_from_profile,
)

ARTIFACTS = ROOT / "artifacts"
CHECKPOINT = ROOT / "output" / "checkpoint"
ALERTS_PATH = str(ROOT / "output" / "alerts")
KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "kkbox-user-logs"


def build_event_schema() -> StructType:
    fields = [StructField("msno", StringType())]
    for col in PROFILE_COLS:
        fields.append(
            StructField(col, StringType() if col == "gender" else DoubleType())
        )
    fields.append(StructField("event_time", StringType()))
    return StructType(fields)


EVENT_SCHEMA = build_event_schema()


def create_spark(app_name="KKBox_Kafka_Stream"):
    jvm = (
        "--add-opens=java.base/java.lang=ALL-UNNAMED "
        "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED "
        "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED "
        "-Djdk.security.auth.subject.domainCombiner=false"
    )
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "4g")
        .config("spark.driver.extraJavaOptions", jvm)
        .config("spark.executor.extraJavaOptions", jvm)
        .getOrCreate()
    )


def make_score_batch(info, model):
    threshold = info.get("alert_threshold", 0.7)
    alerts_dir = ALERTS_PATH

    def score_batch(batch_df, batch_id):
        if batch_df.isEmpty():
            return

        select_cols = ["msno", "event_time", *PROFILE_COLS]
        pdf = batch_df.select(*select_cols).toPandas()
        if pdf.empty:
            return

        pdf = pdf[pdf["gender"].notna()].copy()
        if pdf.empty:
            print(f"[batch {batch_id}] skip — no profile in messages")
            return

        probs = model.predict_proba(build_feature_matrix(pdf, info))[:, 1]
        pdf["churn_prob"] = probs
        pdf["alert_flag"] = pdf["churn_prob"] >= threshold
        pdf["scored_at"] = datetime.now().isoformat()

        out_cols = ["msno", "event_time", "churn_prob", "alert_flag", "scored_at"]
        alerts = pdf[out_cols].copy()
        alerts["event_time"] = alerts["event_time"].astype(str)

        n_alert = int(alerts["alert_flag"].sum())
        print(f"[batch {batch_id}] users={len(alerts)} alerts={n_alert}")
        if n_alert:
            print(alerts[alerts["alert_flag"]].head(5).to_string(index=False))

        out_dir = Path(alerts_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        alerts.to_parquet(out_dir / f"batch_{batch_id:05d}.parquet", index=False)

    return score_batch


def build_query(spark, info, model):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw.selectExpr("CAST(value AS STRING) AS json_str")
        .select(F.from_json("json_str", EVENT_SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("event_time", F.col("event_time").cast("string"))
        .filter(F.col("msno").isNotNull())
        .filter(F.col("gender").isNotNull())
    )

    score_fn = make_score_batch(info, model)

    return (
        parsed.writeStream.foreachBatch(score_fn)
        .outputMode("append")
        .option("checkpointLocation", str(CHECKPOINT))
        .trigger(processingTime="10 seconds")
        .start()
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--timeout", type=int, default=120, help="seconds to run query (0=until interrupt)")
    args = parser.parse_args()

    patch_pipeline_info_from_profile()
    info, model = load_artifacts()

    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    print(f"Kafka: {KAFKA_BOOTSTRAP} topic={TOPIC}")
    print(f"Alerts -> {ALERTS_PATH}")
    print(f"Threshold: {info.get('alert_threshold', 0.7)}")
    print("Mode: 1 message / user test (profile only, no window)")
    print("Waiting for events — run: python streaming/producer.py")

    query = build_query(spark, info, model)

    if args.timeout > 0:
        query.awaitTermination(timeout=args.timeout)
        query.stop()
    else:
        query.awaitTermination()

    import pandas as pd

    alert_files = sorted(Path(ALERTS_PATH).glob("*.parquet"))
    if not alert_files:
        print("\nNo alert files written.")
    else:
        pdf = pd.concat([pd.read_parquet(f) for f in alert_files], ignore_index=True)
        total = len(pdf)
        n_alert = int(pdf["alert_flag"].sum())
        print(f"\nTotal scored: {total:,} | Alerts: {n_alert:,}")
        top = pdf[pdf["alert_flag"]].sort_values("churn_prob", ascending=False).head(10)
        print(top.to_string(index=False))

    spark.stop()


if __name__ == "__main__":
    main()
