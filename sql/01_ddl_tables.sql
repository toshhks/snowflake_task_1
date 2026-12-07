USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE AIRLINE_DWH;

CREATE OR REPLACE TABLE STAGE_1.S1_PASSENGER (
    src_row_num            VARCHAR,
    passenger_id           VARCHAR,
    first_name             VARCHAR,
    last_name              VARCHAR,
    gender                 VARCHAR,
    age                    VARCHAR,
    nationality            VARCHAR,
    airport_name           VARCHAR,
    airport_country_code   VARCHAR,
    country_name           VARCHAR,
    airport_continent      VARCHAR,
    continents             VARCHAR,
    departure_date         VARCHAR,
    arrival_airport        VARCHAR,
    pilot_name             VARCHAR,
    flight_status          VARCHAR,
    ticket_type            VARCHAR,
    passenger_status       VARCHAR,
    _file_name             VARCHAR,
    _load_ts               TIMESTAMP_NTZ,
    _etl_run_id            VARCHAR
);

CREATE OR REPLACE TABLE STAGE_2.S2_PASSENGER (
    src_row_num            VARCHAR,
    passenger_id           VARCHAR NOT NULL,
    first_name             VARCHAR,
    last_name              VARCHAR,
    gender                 VARCHAR,
    age                    NUMBER,
    nationality            VARCHAR,
    airport_name           VARCHAR,
    airport_country_code   VARCHAR,
    country_name           VARCHAR,
    airport_continent      VARCHAR,
    continents             VARCHAR,
    departure_date         DATE,
    arrival_airport        VARCHAR,
    pilot_name             VARCHAR,
    flight_status          VARCHAR,
    ticket_type            VARCHAR,
    passenger_status       VARCHAR,
    _load_ts               TIMESTAMP_NTZ,
    _etl_run_id            VARCHAR
);

CREATE OR REPLACE TABLE STAGE_2.S2_AIRPORT (
    airport_name           VARCHAR NOT NULL,
    airport_country_code   VARCHAR NOT NULL,
    country_name           VARCHAR,
    airport_continent      VARCHAR,
    continents             VARCHAR
);

CREATE OR REPLACE TABLE STAGE_2.S2_NATIONALITY (
    nationality            VARCHAR NOT NULL
);

CREATE OR REPLACE TABLE STAGE_3.D_DATE (
    date_sk                NUMBER NOT NULL,
    calendar_date          DATE NOT NULL,
    year_num               NUMBER,
    month_num              NUMBER,
    day_num                NUMBER
);

CREATE OR REPLACE TABLE STAGE_3.D_AIRPORT (
    airport_sk             NUMBER IDENTITY(1, 1) NOT NULL,
    airport_name           VARCHAR NOT NULL,
    airport_country_code   VARCHAR NOT NULL,
    country_name           VARCHAR,
    airport_continent      VARCHAR,
    continents             VARCHAR
);

CREATE OR REPLACE TABLE STAGE_3.D_NATIONALITY (
    nationality_sk         NUMBER IDENTITY(1, 1) NOT NULL,
    nationality            VARCHAR NOT NULL
);

CREATE OR REPLACE TABLE STAGE_3.D_FLIGHT_STATUS (
    flight_status_sk       NUMBER IDENTITY(1, 1) NOT NULL,
    flight_status          VARCHAR NOT NULL
);

CREATE OR REPLACE TABLE STAGE_3.F_PASSENGER_TRIP (
    passenger_id           VARCHAR NOT NULL,
    date_sk                NUMBER,
    airport_sk             NUMBER,
    nationality_sk         NUMBER,
    flight_status_sk       NUMBER,
    arrival_airport        VARCHAR,
    pilot_name             VARCHAR,
    gender                 VARCHAR,
    age                    NUMBER,
    ticket_type            VARCHAR,
    passenger_status       VARCHAR,
    airport_continent      VARCHAR,
    is_on_time             NUMBER,
    is_delayed             NUMBER,
    is_cancelled           NUMBER
);

CREATE OR REPLACE TABLE AUDIT.AUDIT_ROW_LOG (
    audit_id               NUMBER IDENTITY(1, 1) NOT NULL,
    run_id                 VARCHAR,
    proc_name              VARCHAR,
    source_object          VARCHAR,
    target_table           VARCHAR,
    rows_inserted          NUMBER,
    rows_updated           NUMBER,
    status                 VARCHAR,
    logged_at              TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);