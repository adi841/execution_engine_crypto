import psycopg2
from psycopg2.extras import Json
from datetime import datetime

import sys; sys.path.append('..')
from shared_codes.utils.config_utils import connect_postgre

# Dump dummy data into PostgreSQL `execution_logs` table

# Function to insert execution log into PostgreSQL
def insert_execution_log(conn, log_data):
    try:
        # Open a cursor to perform database operations
        with conn.cursor() as cur:
            # Define the insert query
            insert_query = """
            INSERT INTO execution_logs (
                timestamp, 
                child_trading_model, 
                symbol, 
                total_quantity, 
                executed_quantity, 
                avg_price, 
                remaining_quantity, 
                side, 
                signal_id, 
                order_state, 
                order_id, 
                message_type, 
                error_message, 
                raw_dict
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """

            # Execute the query
            cur.execute(insert_query, (
                log_data['timestamp'], 
                log_data['child_trading_model'], 
                log_data['symbol'], 
                log_data['total_quantity'], 
                log_data['executed_quantity'], 
                log_data['avg_price'], 
                log_data['remaining_quantity'], 
                log_data['side'], 
                log_data['signal_id'], 
                log_data['order_state'], 
                log_data['order_id'], 
                log_data.get('message_type', ''),  # default to empty string if not provided
                log_data.get('error_message', ''), # default to empty string if not provided
                Json(log_data['raw_dict'])          # store the raw_dict as JSONB
            ))

            # Commit the transaction
            conn.commit()
            print("Data inserted successfully")

    except Exception as e:
        print(f"Error inserting data: {e}")
        conn.rollback()

# Sample log data
log_data = {
    'timestamp': datetime.utcnow(),
    'child_trading_model': 123456,
    'symbol': 'AAPL',
    'total_quantity': 1000,
    'executed_quantity': 500,
    'avg_price': 150.25,
    'remaining_quantity': 500,
    'side': 'BUY',
    'signal_id': 98765,
    'order_state': 'open',
    'order_id': 'ORD123456789',
    'message_type': 'execution',
    'error_message': '',
    'raw_dict': {
        'field1': 'value1',
        'field2': 'value2'
    }
}

# Establish a connection to the database
conn, cursor = connect_postgre(db_user='execution_engine', direct_conn=True)
import ipdb; ipdb.set_trace()
# Insert the log data
insert_execution_log(conn, log_data)

# Close the connection
conn.close()

