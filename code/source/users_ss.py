from pyspark.sql.types import StructType, StructField, IntegerType, StringType

users_schema = StructType([
    StructField("id", IntegerType()),
    StructField("username", StringType()),
    StructField("password", StringType())
])
