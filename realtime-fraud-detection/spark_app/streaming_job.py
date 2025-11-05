import os, json
import joblib
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType, IntegerType, TimestampType
from datetime import datetime

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "transactions")
PG_URL = os.getenv("PG_URL", "jdbc:postgresql://localhost:5432/frauddb")
PG_USER = os.getenv("PG_USER", "graf")
PG_PASS = os.getenv("PG_PASS", "graf")
MODEL_PATH = os.getenv("MODEL_PATH", "model/model_iforest.pkl")

spark = (SparkSession.builder
         .appName("fraud-stream")
         .getOrCreate())

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("event_id", LongType()),
    StructField("ts", StringType()),
    StructField("user_id", LongType()),
    StructField("merchant_id", LongType()),
    StructField("amount", DoubleType()),
    StructField("distance_from_home", DoubleType()),
    StructField("is_international", IntegerType()),
    StructField("device_trust", DoubleType()),
    StructField("velocity_1h", DoubleType()),
    StructField("merchant_risk", DoubleType()),
])

# Load model and broadcast
import pickle
with open(MODEL_PATH, "rb") as f:
    obj = pickle.load(f)
model = obj["model"]
features = obj["features"]
bc_model = spark.sparkContext.broadcast((model, features))

@F.pandas_udf("double")
def predict_iforest(*cols):
    import pandas as pd
    import numpy as np
    model, feats = bc_model.value
    X = pd.concat(cols, axis=1)
    # IsolationForest: decision_function (higher = normal), we convert to anomaly score
    scores = -model.score_samples(X.values)  # larger => more anomalous
    return pd.Series(scores)

raw = (spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BROKER)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "latest")
    .load())

parsed = (raw.selectExpr("CAST(value AS STRING) as json")
          .select(F.from_json("json", schema).alias("d"))
          .select("d.*")
          .withColumn("ts_parsed", F.to_timestamp("ts"))
          .withWatermark("ts_parsed", "30 seconds"))

scored = (parsed
          .withColumn("score", predict_iforest(*[F.col(c).cast("double") for c in features]))
          .withColumn("is_anomaly", F.col("score") > F.lit(0.75)))

alerts = (scored
          .filter("is_anomaly = true")
          .select(
              F.current_timestamp().alias("ts"),
              "user_id","merchant_id","amount","score",
              F.lit("IsolationForest score>0.75").alias("reason"),
              F.to_json(F.struct([c for c in scored.columns])).alias("payload_json")
          ))

def foreach_batch_write(df, epoch):
    (df.write
       .format("jdbc")
       .option("url", PG_URL)
       .option("user", PG_USER)
       .option("password", PG_PASS)
       .option("dbtable", "fraud_alerts")
       .mode("append")
       .save())
    print(f"Wrote {df.count()} alerts at epoch {epoch}")

query = (alerts.writeStream
         .foreachBatch(foreach_batch_write)
         .outputMode("update")
         .trigger(processingTime="5 seconds")
         .start())

query.awaitTermination()
