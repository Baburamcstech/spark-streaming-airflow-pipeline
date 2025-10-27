from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.functions import expr
from source.users_ss import users_schema
from source.checkouts_ss import checkout_schema
from source.clicks import clicks_schema
from dotenv import load_dotenv
import os
import logging
import sys


# Add the path of folder_process to sys.path
sys.path.append(os.path.join(os.path.dirname(__file__), 'process'))

from attribute_checkouts import write_to_mysql


# Load variables from .env file into environment
load_dotenv()


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

database=os.getenv("Database"),
user=os.getenv("user"),
password=os.getenv("password"),
host=os.getenv("host"),
checkpoint_dir=os.getenv("CHECKPOINT_DIR")

# 1. Spark session
spark = (
    SparkSession.builder
    .appName("checkout-attribution-job")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# 2. Read checkout stream from Kafka
checkouts_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "checkouts")
    .option("startingOffsets", "earliest") 
    .load()
    .select(from_json(col("value").cast("string"), checkout_schema).alias("data"))
    .select("data.*")
    .withWatermark("datetime_occured", "10 minutes")
)


# 3. Read clicks stream from Kafka
clicks_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "clicks")
    .option("startingOffsets", "earliest")
    .load()
    .select(from_json(col("value").cast("string"), clicks_schema).alias("data"))
    .select("data.*")
    .withWatermark("datetime_occured", "10 minutes")
)

# 4. Read users table from MySQL
users_df = spark.read.format("jdbc").options(
    url="jdbc:mysql://localhost:3306/commerce?useSSL=false&serverTimezone=UTC",
    dbtable="users",
    user=user,
    password=password,
    driver="com.mysql.cj.jdbc.Driver"
).load()


# Alias both streaming DataFrames
c = checkouts_df.alias("c")
k = clicks_df.alias("k")

# Stream-stream join with time range + batch join with users
# Join checkout with click data (same user & product, click within previous 1 hour)
joined_df = (
    c.join(
        k,
        expr("""
            c.user_id = k.user_id AND
            c.product_id = k.product_id AND
            k.datetime_occured BETWEEN c.datetime_occured - INTERVAL 60 MINUTE AND c.datetime_occured
        """),
        "left"
    )
)

def process_batch(batch_df, batch_id):
    logger.info(f"Processing batch {batch_id}")
    # if batch_df.isEmpty():
    #     logger.info(f"No data in batch {batch_id}, skipping processing.")
    #     return
    batch_df.show(truncate=False)
    window_spec = Window.partitionBy("c.checkout_id").orderBy(F.col("k.datetime_occured"))

    earliest_clicks_df = batch_df.withColumn(
        "rank", F.row_number().over(window_spec)
    ).filter(F.col("rank") == 1).drop("rank").select("c.*", col("k.datetime_occured").alias("click_time"), col("k.click_id").alias("click_id"))
    earliest_clicks_df.show(truncate=False)

    # Enrich with user name (from user DataFrame)
    attributed_df = (
        earliest_clicks_df.join(users_df.alias("u"), F.col("user_id") == F.col("u.id"), "left")
            .select(
                F.col("checkout_id"),
                F.col("username").alias("user_name"),
                F.col("click_id"),
                F.col("product_id"),
                F.col("payment_method"),
                F.col("total_amount"),
                F.col("shipping_address"),
                F.col("billing_address"),
                F.col("user_agent"),
                F.col("ip_address"),
                F.col("datetime_occured").alias("checkout_time"),
                F.col("click_time")
            )
    )
    # Write to MySQL
    write_to_mysql(attributed_df, batch_id)



# 7. Write streaming output
query = (
    joined_df.writeStream
    .foreachBatch(process_batch)
    .outputMode("append")
    .trigger(processingTime="90 seconds")
    .option("checkpointLocation", checkpoint_dir)
    .start()
)

query.awaitTermination()

