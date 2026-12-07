USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE AIRLINE_DWH;

CREATE OR REPLACE PROCEDURE STAGE_2.SP_STAGE1_TO_STAGE2(p_run_id STRING)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS
$$
BEGIN
    BEGIN TRANSACTION;

    MERGE INTO STAGE_2.S2_PASSENGER t
    USING (
        SELECT
            src_row_num,
            passenger_id,
            first_name,
            last_name,
            gender,
            TRY_TO_NUMBER(age) AS age,
            nationality,
            airport_name,
            airport_country_code,
            country_name,
            airport_continent,
            continents,
            TRY_TO_DATE(departure_date, 'MM/DD/YYYY') AS departure_date,
            IFF(arrival_airport IN ('0', '-'), NULL, arrival_airport) AS arrival_airport,
            pilot_name,
            flight_status,
            ticket_type,
            passenger_status,
            _load_ts,
            _etl_run_id
        FROM STAGE_1.STR_S1_PASSENGER
        WHERE passenger_id IS NOT NULL
          AND METADATA$ACTION = 'INSERT'
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY passenger_id
            ORDER BY _load_ts DESC NULLS LAST
        ) = 1
    ) s
    ON t.passenger_id = s.passenger_id
    WHEN MATCHED THEN UPDATE SET
        src_row_num = s.src_row_num,
        first_name = s.first_name,
        last_name = s.last_name,
        gender = s.gender,
        age = s.age,
        nationality = s.nationality,
        airport_name = s.airport_name,
        airport_country_code = s.airport_country_code,
        country_name = s.country_name,
        airport_continent = s.airport_continent,
        continents = s.continents,
        departure_date = s.departure_date,
        arrival_airport = s.arrival_airport,
        pilot_name = s.pilot_name,
        flight_status = s.flight_status,
        ticket_type = s.ticket_type,
        passenger_status = s.passenger_status,
        _load_ts = s._load_ts,
        _etl_run_id = s._etl_run_id
    WHEN NOT MATCHED THEN INSERT (
        src_row_num, passenger_id, first_name, last_name, gender, age,
        nationality, airport_name, airport_country_code, country_name,
        airport_continent, continents, departure_date, arrival_airport,
        pilot_name, flight_status, ticket_type, passenger_status,
        _load_ts, _etl_run_id
    ) VALUES (
        s.src_row_num, s.passenger_id, s.first_name, s.last_name, s.gender, s.age,
        s.nationality, s.airport_name, s.airport_country_code, s.country_name,
        s.airport_continent, s.continents, s.departure_date, s.arrival_airport,
        s.pilot_name, s.flight_status, s.ticket_type, s.passenger_status,
        s._load_ts, s._etl_run_id
    );

    INSERT INTO AUDIT.AUDIT_ROW_LOG (
        run_id, proc_name, source_object, target_table,
        rows_inserted, rows_updated, status
    )
    SELECT
        :p_run_id, 'SP_STAGE1_TO_STAGE2', 'STR_S1_PASSENGER', 'S2_PASSENGER',
        "number of rows inserted", "number of rows updated", 'SUCCESS'
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

    MERGE INTO STAGE_2.S2_AIRPORT t
    USING (
        SELECT
            airport_name,
            airport_country_code,
            country_name,
            airport_continent,
            continents
        FROM STAGE_1.STR_S1_PASSENGER
        WHERE airport_name IS NOT NULL
          AND airport_country_code IS NOT NULL
          AND METADATA$ACTION = 'INSERT'
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY airport_name, airport_country_code
            ORDER BY _load_ts DESC NULLS LAST
        ) = 1
    ) s
    ON t.airport_name = s.airport_name
       AND t.airport_country_code = s.airport_country_code
    WHEN MATCHED THEN UPDATE SET
        country_name = s.country_name,
        airport_continent = s.airport_continent,
        continents = s.continents
    WHEN NOT MATCHED THEN INSERT (
        airport_name, airport_country_code, country_name, airport_continent, continents
    ) VALUES (
        s.airport_name, s.airport_country_code, s.country_name, s.airport_continent, s.continents
    );

    INSERT INTO AUDIT.AUDIT_ROW_LOG (
        run_id, proc_name, source_object, target_table,
        rows_inserted, rows_updated, status
    )
    SELECT
        :p_run_id, 'SP_STAGE1_TO_STAGE2', 'STR_S1_PASSENGER', 'S2_AIRPORT',
        "number of rows inserted", "number of rows updated", 'SUCCESS'
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

    MERGE INTO STAGE_2.S2_NATIONALITY t
    USING (
        SELECT nationality
        FROM STAGE_1.STR_S1_PASSENGER
        WHERE nationality IS NOT NULL
          AND METADATA$ACTION = 'INSERT'
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY nationality
            ORDER BY _load_ts DESC NULLS LAST
        ) = 1
    ) s
    ON t.nationality = s.nationality
    WHEN NOT MATCHED THEN INSERT (nationality) VALUES (s.nationality);

    INSERT INTO AUDIT.AUDIT_ROW_LOG (
        run_id, proc_name, source_object, target_table,
        rows_inserted, rows_updated, status
    )
    SELECT
        :p_run_id, 'SP_STAGE1_TO_STAGE2', 'STR_S1_PASSENGER', 'S2_NATIONALITY',
        "number of rows inserted", "number of rows updated", 'SUCCESS'
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

    COMMIT;
    RETURN 'OK';
EXCEPTION
    WHEN OTHER THEN
        ROLLBACK;
        INSERT INTO AUDIT.AUDIT_ROW_LOG (
            run_id, proc_name, target_table, rows_inserted, rows_updated, status
        )
        VALUES (
            :p_run_id, 'SP_STAGE1_TO_STAGE2', NULL, NULL, NULL, 'FAILED: ' || :SQLERRM
        );
        RAISE;
END;
$$;