import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BUCKET = 'de-course'
INT_PATH = f"s3a://{BUCKET}/intermediate/int_orders_with_payments"


spark = (
    SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", os.environ.get('MINIO_ENDPOINT'))
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get('MINIO_ROOT_USER'))
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get('MINIO_ROOT_PASSWORD'))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")  # перезапись только затронутых партиций

    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True, help="Дата запуска загрузки, ГГГГ-ММ-ДД")
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=3)

df_orders = (
    spark.read.parquet(f"s3a://{BUCKET}/staging/stg_orders")
    .filter(
        (F.col("order_date") >= start_date)
        & (F.col("order_date") < load_date)
    )
)

df_payments = (
    spark.read.parquet(f"s3a://{BUCKET}/staging/stg_payments")
    .filter(
        ((F.col("paid_dt") >= start_date)
         & (F.col("paid_dt") < load_date))
        | F.col("paid_dt").isNull()
    )
)

is_success = F.col("payment_status") == "success"
is_refund = F.col("is_refund")

is_successful_payment = is_success & (~is_refund)

df_order_payments = (
    df_payments
    .groupBy("order_id")
    .agg(
        F.count(
            F.when(is_successful_payment, 1)
        ).alias("successful_payments_count"), # счетчик успешных оплат

        F.coalesce(
            F.sum(F.when(is_successful_payment, F.col("amount"))),
            F.lit(0)
        ).alias("paid_amount"), # сумма успешных оплат

        F.coalesce(
            -F.sum(F.when(is_refund, F.col("amount"))),
            F.lit(0)
        ).alias("refunded_amount"),# семма возвратов с минусом

        F.min(
            F.when(is_successful_payment, F.col("paid_at"))
        ).alias("first_paid_at"), # минимальная дата успешной операции

        F.count(
            F.when(is_success, 1)
        ).alias("success_operations_count"), # полностью все успешные операции

        F.count(
            F.when(F.col("payment_status") == "failed", 1)
        ).alias("failed_operations_count"), # зафейленные операции

        F.count(
            F.when(F.col("payment_status") == "pending", 1)
        ).alias("pending_operations_count"), # ожидающие
    )
)

df_joined = df_orders.join(
    df_order_payments,
    on="order_id",
    how="left"
)

zero_columns = [
    "successful_payments_count",
    "paid_amount",
    "refunded_amount",
    "success_operations_count",
    "failed_operations_count",
    "pending_operations_count",
]

for column in zero_columns:
    df_joined = df_joined.withColumn(
        column,
        F.coalesce(F.col(column), F.lit(0))
    )

df_result = (
    df_joined
    .withColumn(
        "net_paid_amount",
        F.col("paid_amount") - F.col("refunded_amount")
    )
    .withColumn(
        "is_confirmed",
        (F.col("order_status") == "paid")
        & (F.col("successful_payments_count") > 0)
    )
)

df_result = df_result.select(
    "order_id",
    "customer_id",
    "ordered_at",
    "order_date",
    "order_status",
    "order_amount",
    "is_test_order",
    "successful_payments_count",
    "paid_amount",
    "refunded_amount",
    "net_paid_amount",
    "first_paid_at",
    "is_confirmed",
    "success_operations_count",
    "failed_operations_count",
    "pending_operations_count",
)

(
    df_result.write
    .format("parquet")
    .mode("overwrite")
    .partitionBy("order_date")
    .save(INT_PATH)
)

print(f"Сохранено: {INT_PATH}")
