import json
import os
import time
from datetime import datetime

import snowflake.connector
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context


def connect():
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.environ["SNOWFLAKE_ROLE"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema="STAGE_1",
    )


def current_run_id() -> str:
    return get_current_context()["run_id"]


def set_run_id(cur, run_id: str) -> None:
    cur.execute("SET etl_run_id = %s", (run_id,))


@dag(
    dag_id="airline_dwh_pipeline",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
)
def airline_dwh_pipeline():
    @task
    def put_files():
        conn = connect()
        cur = conn.cursor()
        base = "/opt/airflow/data"
        files = (
            ("passengers", "airline_passengers.csv"),
            ("passengers_delta", "airline_passengers_delta.csv"),
            ("snowpipe", "airline_passengers_snowpipe.csv"),
        )
        try:
            for prefix, name in files:
                cur.execute(
                    f"PUT file://{base}/{name} "
                    f"@AIRLINE_DWH.STAGE_1.AIRLINE_STAGE/{prefix}/ "
                    "AUTO_COMPRESS=TRUE OVERWRITE=TRUE"
                )
                print(prefix, cur.fetchall())
        finally:
            cur.close()
            conn.close()

    @task
    def load_full_via_procedure():
        run_id = current_run_id()
        conn = connect()
        cur = conn.cursor()
        try:
            set_run_id(cur, run_id)
            cur.execute("CALL AIRLINE_DWH.STAGE_1.SP_LOAD_S1_PASSENGERS($etl_run_id)")
            print(cur.fetchall())
        finally:
            cur.close()
            conn.close()

    @task
    def load_delta_via_copy():
        run_id = current_run_id()
        conn = connect()
        cur = conn.cursor()
        try:
            set_run_id(cur, run_id)
            cur.execute(
                """
                COPY INTO AIRLINE_DWH.STAGE_1.S1_PASSENGER (
                    src_row_num, passenger_id, first_name, last_name, gender, age,
                    nationality, airport_name, airport_country_code, country_name,
                    airport_continent, continents, departure_date, arrival_airport,
                    pilot_name, flight_status, ticket_type, passenger_status,
                    _file_name, _load_ts, _etl_run_id
                )
                FROM (
                    SELECT
                        $1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
                        $11, $12, $13, $14, $15, $16, $17, $18,
                        METADATA$FILENAME,
                        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
                        $etl_run_id
                    FROM @AIRLINE_DWH.STAGE_1.AIRLINE_STAGE/passengers_delta/
                )
                FILE_FORMAT = (FORMAT_NAME = 'AIRLINE_DWH.STAGE_1.CSV_FORMAT')
                FORCE = FALSE
                """
            )
            cur.execute(
                """
                INSERT INTO AIRLINE_DWH.AUDIT.AUDIT_ROW_LOG (
                    run_id, proc_name, source_object, target_table,
                    rows_inserted, rows_updated, status
                )
                SELECT
                    $etl_run_id,
                    'COPY_S1_DELTA',
                    '@AIRLINE_STAGE/passengers_delta/',
                    'S1_PASSENGER',
                    COALESCE(SUM("rows_loaded"), 0),
                    0,
                    'SUCCESS'
                FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
                """
            )
        finally:
            cur.close()
            conn.close()

    @task
    def load_via_snowpipe():
        run_id = current_run_id()
        conn = connect()
        cur = conn.cursor()
        history = """
            SELECT STATUS, COALESCE(ROW_COUNT, 0), FIRST_ERROR_MESSAGE, LAST_LOAD_TIME
            FROM TABLE(AIRLINE_DWH.INFORMATION_SCHEMA.COPY_HISTORY(
                TABLE_NAME => 'AIRLINE_DWH.STAGE_1.S1_PASSENGER',
                START_TIME => DATEADD(days, -7, CURRENT_TIMESTAMP())
            ))
            WHERE FILE_NAME ILIKE '%airline_passengers_snowpipe%'
            ORDER BY LAST_LOAD_TIME DESC
            LIMIT 1
        """
        try:
            set_run_id(cur, run_id)
            cur.execute(history)
            before = cur.fetchone()
            before_time = before[3] if before else None
            cur.execute("ALTER PIPE AIRLINE_DWH.STAGE_1.PIPE_S1_PASSENGER REFRESH")
            print(cur.fetchall())
            inserted = None
            for _ in range(45):
                cur.execute(history)
                row = cur.fetchone()
                status = (row[0] or "").upper() if row else ""
                if "FAIL" in status:
                    raise RuntimeError(row[2] or "Snowpipe load failed")
                if status == "LOADED" and row[3] != before_time:
                    inserted = int(row[1])
                    break
                if status == "LOADED" and row[3] == before_time:
                    cur.execute(
                        "SELECT SYSTEM$PIPE_STATUS('AIRLINE_DWH.STAGE_1.PIPE_S1_PASSENGER')"
                    )
                    pending = json.loads(cur.fetchone()[0]).get("pendingFileCount", 0)
                    if pending == 0:
                        inserted = 0
                        break
                time.sleep(2)
            if inserted is None:
                raise RuntimeError("Snowpipe did not finish loading the file")
            cur.execute(
                """
                INSERT INTO AIRLINE_DWH.AUDIT.AUDIT_ROW_LOG (
                    run_id, proc_name, source_object, target_table,
                    rows_inserted, rows_updated, status
                )
                SELECT
                    $etl_run_id,
                    'SNOWPIPE_S1',
                    '@AIRLINE_STAGE/snowpipe/',
                    'S1_PASSENGER',
                    %s,
                    0,
                    'SUCCESS'
                """,
                (inserted,),
            )
            print("snowpipe rows", inserted)
        finally:
            cur.close()
            conn.close()

    @task
    def stage1_to_stage2():
        run_id = current_run_id()
        conn = connect()
        cur = conn.cursor()
        try:
            set_run_id(cur, run_id)
            cur.execute("CALL AIRLINE_DWH.STAGE_2.SP_STAGE1_TO_STAGE2($etl_run_id)")
            print(cur.fetchall())
        finally:
            cur.close()
            conn.close()

    @task
    def stage2_to_stage3():
        run_id = current_run_id()
        conn = connect()
        cur = conn.cursor()
        try:
            set_run_id(cur, run_id)
            cur.execute("CALL AIRLINE_DWH.STAGE_3.SP_STAGE2_TO_STAGE3($etl_run_id)")
            print(cur.fetchall())
        finally:
            cur.close()
            conn.close()

    (
        put_files()
        >> load_full_via_procedure()
        >> load_delta_via_copy()
        >> load_via_snowpipe()
        >> stage1_to_stage2()
        >> stage2_to_stage3()
    )


airline_dwh_pipeline()