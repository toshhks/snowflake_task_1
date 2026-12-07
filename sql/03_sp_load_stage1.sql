USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE AIRLINE_DWH;

CREATE OR REPLACE PROCEDURE STAGE_1.SP_LOAD_S1_PASSENGERS(p_run_id STRING)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS
$$
BEGIN
    COPY INTO STAGE_1.S1_PASSENGER (
        src_row_num,
        passenger_id,
        first_name,
        last_name,
        gender,
        age,
        nationality,
        airport_name,
        airport_country_code,
        country_name,
        airport_continent,
        continents,
        departure_date,
        arrival_airport,
        pilot_name,
        flight_status,
        ticket_type,
        passenger_status,
        _file_name,
        _load_ts,
        _etl_run_id
    )
    FROM (
        SELECT
            $1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
            $11, $12, $13, $14, $15, $16, $17, $18,
            METADATA$FILENAME,
            CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
            :p_run_id
        FROM @AIRLINE_DWH.STAGE_1.AIRLINE_STAGE/passengers/
    )
    FILE_FORMAT = (FORMAT_NAME = 'AIRLINE_DWH.STAGE_1.CSV_FORMAT')
    FORCE = FALSE;

    INSERT INTO AUDIT.AUDIT_ROW_LOG (
        run_id, proc_name, source_object, target_table,
        rows_inserted, rows_updated, status
    )
    SELECT
        :p_run_id,
        'SP_LOAD_S1_PASSENGERS',
        '@AIRLINE_STAGE/passengers/',
        'S1_PASSENGER',
        COALESCE(SUM("rows_loaded"), 0),
        0,
        'SUCCESS'
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

    RETURN 'OK';
END;
$$;