from pyspark.sql import SparkSession
from pyspark.sql.functions import col, hour, when, avg, count
from pyspark.sql.window import Window

PROJECT_ID = "luminabank-bigdata-493603"
DATASET_CURATED = "lumina_curated"

spark = SparkSession.builder.appName("lumina-fraud-features").getOrCreate()

#df = spark.read.format("bigquery") \
#  .option("table", f"{PROJECT_ID}.{DATASET_CURATED}.fact_transactions") \
#  .option("temporaryGcsBucket", "dataproc-temp-us-central1-14429787577") \
#  .load()

#df = spark.read.format("bigquery") \
#  .load(f"{PROJECT_ID}.{DATASET_CURATED}.fact_transactions")

df = spark.read.format("bigquery") \
  .option("table", "luminabank-bigdata-493603:lumina_curated.fact_transactions") \
  .option("parentProject", "luminabank-bigdata-493603") \
  .option("temporaryGcsBucket", "lumina-df-temp-bigdataproject") \
  .load()

df = df.withColumn("event_date", col("event_ts").cast("date")) \
        .withColumn("event_hour", hour(col("event_ts"))) \
        .withColumn("is_night", when((col("event_hour") < 6) | (col("event_hour") >= 22), 1).otherwise(0)) \
        .withColumn("high_amount_flag", when(col("amount") > 50000, 1).otherwise(0)) \
        .withColumn("fraud_rule_flag_int", when(col("fraud_rule_flag") == True, 1).otherwise(0))

w = Window.partitionBy("customer_id")
w_recent = Window.partitionBy("customer_id", "event_date")

df_feat = df.withColumn("avg_amount_customer", avg("amount").over(w)) \
           .withColumn("recent_tx_count", count("transaction_id").over(w_recent)) \
           .select(
               "transaction_id",
               "customer_id",
               "event_date",
               "amount",
               "transaction_type",
               "channel",
               "district",
               "is_night",
               "high_amount_flag",
               "recent_tx_count",
               "avg_amount_customer",
               col("fraud_rule_flag_int").alias("fraud_rule_flag"),
               col("is_fraud_label").alias("label")
           )

df_feat.write.format("bigquery") \
   .option("table", f"{PROJECT_ID}.{DATASET_CURATED}.fraud_features") \
   .option("parentProject", "luminabank-bigdata-493603") \
   .option("temporaryGcsBucket", "lumina-df-temp-bigdataproject") \
   .mode("append") \
   .save()

spark.stop()
