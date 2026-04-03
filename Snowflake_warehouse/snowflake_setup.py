# run_snowflake_setup.py
import snowflake.connector
import os

# Your Snowflake credentials
conn = snowflake.connector.connect(
    account='COTQHRB-RB17604',  # e.g., 'xy12345.east-us-2.azure'
    user='NSAMMYY',
    password='Rewardsdenzel21',
    warehouse='COMPUTE_WH',
    database='BANK_DATA',
    schema='PUBLIC'
)

cursor = conn.cursor()

# Read and execute SQL file
with open('snowflake_setup.sql', 'r') as f:
    sql_script = f.read()

# Split and execute each statement
for statement in sql_script.split(';'):
    if statement.strip():
        try:
            cursor.execute(statement)
            print(f"✓ Executed: {statement[:50]}...")
        except Exception as e:
            print(f"✗ Error: {e}")

cursor.close()
conn.close()
print("Setup complete!")