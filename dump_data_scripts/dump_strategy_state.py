
import datetime as dt
import pytz
import time
import psycopg2
from psycopg2 import sql
from os.path import dirname, abspath
import sys

file_path = dirname(abspath(__file__))
while True:
    if file_path.endswith("project_alpha"):
        break
    
    file_path = dirname(file_path)

sys.path.append(file_path)

from config import configObject

##
TZ_MAPPING = {"IST": "Asia/Kolkata", "UTC": "UTC"}

conn = psycopg2.connect(user=configObject.tsdb_user, password=configObject.tsdb_password, host=configObject.tsdb_host, port=configObject.tsdb_port, database=configObject.tsdb_database)
cursor = conn.cursor()

local_tz = time.tzname[0]

signal_time = dt.datetime.utcnow()
signal_time = signal_time.astimezone(pytz.timezone(TZ_MAPPING[local_tz]))

for i in range(100001, 100002):
    print(i)
    data = {'timestamp': signal_time,
            'trading_model': i,
            'current_state': "start",
            'reason': None,
            "load_obj_db": False
            }


    ##
    fields = sql.SQL(',').join(map(sql.Identifier, data.keys()))
    values = sql.SQL(',').join(map(sql.Placeholder, data.keys()))

    # Create the SQL command
    insert_sql = sql.SQL("""
        INSERT INTO strategy_state ({}) 
        VALUES ({}) 
        ON CONFLICT (trading_model, timestamp) 
        DO UPDATE SET 
        current_state = EXCLUDED.current_state, 
        reason = EXCLUDED.reason, 
        load_obj_db = EXCLUDED.load_obj_db;
    """).format(fields, values)


    # Execute the SQL query
    cursor.execute(insert_sql, data)

    ## DUMP WEIGHT
    data = {'timestamp': signal_time,
            'trading_model': i,
            'weight_mantissa': 0.5,
            'weight_exponent': -3,
            }

    fields = sql.SQL(',').join(map(sql.Identifier, data.keys()))
    values = sql.SQL(',').join(map(sql.Placeholder, data.keys()))
    
    insert_sql = sql.SQL("""
        INSERT INTO model_weight ({})
        VALUES ({});
        """
        ).format(fields, values)
        
    # Execute the SQL query
    cursor.execute(insert_sql, data)

conn.commit()

####
print("Inserted")
time.sleep(2)

