from dotenv import load_dotenv
import os
import logging

# Load variables from .env file into environment
load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

database=os.getenv("Database"),
user=os.getenv("user"),
password=os.getenv("password"),
host=os.getenv("host"),
dbtable=os.getenv("DBTABLE")
driver = os.getenv("JDBC_DRIVER", "com.mysql.cj.jdbc.Driver")

# 6. Write function to MySQL
def write_to_mysql(batch_df, batch_id):
    (
        batch_df.write
        .format("jdbc")
        .option("url", "jdbc:mysql://localhost:3306/commerce?useSSL=false&serverTimezone=UTC")
        .option("dbtable", dbtable)
        .option("user", user)
        .option("password", password)
        .option("driver", driver)
        .mode("append")
        .save()
    )
