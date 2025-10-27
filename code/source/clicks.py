from pyspark.sql.functions import from_json, col
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, DecimalType, TimestampType
)


clicks_schema = StructType([
    StructField("click_id", StringType()),
    StructField("user_id", IntegerType()),
    StructField("product_id", StringType()),
    StructField("product", StringType()),
    StructField("price", DoubleType()),
    StructField("url", StringType()),
    StructField("user_agent", StringType()),
    StructField("ip_address", StringType()),
    StructField("datetime_occured", TimestampType())
])
