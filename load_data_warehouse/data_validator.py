import mysql.connector
import logging
from mysql.connector import Error

def validate_temp_table(mysql_config: dict = None) -> None:
    """
    Validates that required columns in 'temp' table are not NULL.
    Raises ValueError if any validation fails.
    """

    if mysql_config is None:
        mysql_config = {
            "host": "localhost",
            "user": "root",
            "password": "your_password",
            "database": "data_warehouse",
        }

    logging.info("Starting data validation for table: temp")

    required_columns = ["click_id", "checkout_id", "product_id", "user_id"]
    failed_columns = []

    try:
        conn = mysql.connector.connect(**mysql_config)
        cursor = conn.cursor()

        for col in required_columns:
            query = f"SELECT COUNT(*) FROM temp WHERE {col} IS NULL"
            cursor.execute(query)
            count = cursor.fetchone()[0]

            if count > 0:
                failed_columns.append((col, count))
                logging.warning(f"Column '{col}' has {count} NULL values.")
            else:
                logging.info(f"Column '{col}' passed validation (no NULLs).")

        if failed_columns:
            error_msg = "Data validation failed. NULL values found:\n" + "\n".join(
                [f"- {col}: {count} rows" for col, count in failed_columns]
            )
            raise ValueError(error_msg)

        logging.info("Data validation successful. No NULL values detected.")

    except Error as e:
        logging.error(f"MySQL validation failed: {e}")
        raise
    finally:
        if conn.is_connected():
            cursor.close()
            conn.close()
            logging.info("MySQL connection closed.")

if __name__ == "__main__":
    validate_temp_table()
