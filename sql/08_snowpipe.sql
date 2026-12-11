USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE AIRLINE_DWH;

CREATE OR REPLACE PIPE STAGE_1.PIPE_S1_PASSENGER
    AUTO_INGEST = FALSE
AS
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
        METADATA$START_SCAN_TIME::TIMESTAMP_NTZ,
        'snowpipe'
    FROM @STAGE_1.AIRLINE_STAGE/snowpipe/
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_1.CSV_FORMAT');

GRANT OPERATE, MONITOR ON PIPE STAGE_1.PIPE_S1_PASSENGER TO ROLE AIRFLOW_ETL_ROLE;
