import getpass
import snowflake.connector

password = getpass.getpass("Snowflake password: ")
conn = snowflake.connector.connect(
    account="SZVCGUS-HP77243",
    user="TOSHHKS",
    password=password,
    role="ACCOUNTADMIN",
    warehouse="COMPUTE_WH",
    database="AIRLINE_DWH",
    schema="STAGE_1",
)
cur = conn.cursor()
base = "/home/taya/INNOWISE/snowflake_task_1/data"
files = (
    ("passengers", "airline_passengers.csv"),
    ("passengers_delta", "airline_passengers_delta.csv"),
)
for prefix, name in files:
    sql = (
        f"PUT file://{base}/{name} "
        f"@AIRLINE_DWH.STAGE_1.AIRLINE_STAGE/{prefix}/ "
        "AUTO_COMPRESS=TRUE OVERWRITE=TRUE"
    )
    cur.execute(sql)
    print(prefix, cur.fetchall())
cur.close()
conn.close()