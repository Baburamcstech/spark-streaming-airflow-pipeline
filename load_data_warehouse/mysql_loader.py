import mysql.connector
import logging
from mysql.connector import Error

def transfer_temp_to_attributed_checkouts(
    mysql_config: dict = None,
    batch_size: int = 1000
):
    """
    Reads data from 'temp' table and writes into 'attributed_checkouts' table.

    Args:
        mysql_config (dict): Connection details for MySQL.
        batch_size (int): Number of rows to transfer per batch.
    """

    # Default config (can be overridden by Airflow Variables or env vars)
    if mysql_config is None:
        mysql_config = {
            "host": "localhost",
            "user": "root",
            "password": "your_password",
            "database": "data_warehouse",
        }

    logging.info("Starting MySQL data transfer: temp → attributed_checkouts")

    try:
        conn = mysql.connector.connect(**mysql_config)
        cursor_src = conn.cursor(dictionary=True)
        cursor_dest = conn.cursor()

        # Read data from temp in batches
        offset = 0
        while True:
            fetch_query = f"SELECT * FROM temp LIMIT {batch_size} OFFSET {offset}"
            cursor_src.execute(fetch_query)
            rows = cursor_src.fetchall()

            if not rows:
                logging.info("No more records to process.")
                break

            # Assuming both tables have the same columns
            columns = rows[0].keys()
            insert_query = f"""
                INSERT INTO attributed_checkouts ({', '.join(columns)})
                VALUES ({', '.join(['%s'] * len(columns))})
            """

            # Prepare batch data
            data = [tuple(row[col] for col in columns) for row in rows]

            cursor_dest.executemany(insert_query, data)
            conn.commit()

            logging.info(f"Transferred {len(rows)} rows from offset {offset}.")
            offset += batch_size

        logging.info("Data transfer completed successfully.")

    except Error as e:
        logging.error(f"MySQL operation failed: {e}")
        raise
    finally:
        if conn.is_connected():
            cursor_src.close()
            cursor_dest.close()
            conn.close()
            logging.info("MySQL connection closed.")
if __name__ == "__main__":
    transfer_temp_to_attributed_checkouts()
