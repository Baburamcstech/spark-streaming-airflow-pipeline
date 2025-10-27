from pyspark.sql.functions import from_json, col
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DecimalType, TimestampType
)

checkout_schema = StructType([
    StructField("checkout_id", StringType()),
    StructField("user_id", IntegerType()),
    StructField("product_id", StringType()),
    StructField("payment_method", StringType()),
    StructField("total_amount", DecimalType(5, 2)),
    StructField("shipping_address", StringType()),
    StructField("billing_address", StringType()),
    StructField("user_agent", StringType()),
    StructField("ip_address", StringType()),
    StructField("datetime_occured", TimestampType())
])


