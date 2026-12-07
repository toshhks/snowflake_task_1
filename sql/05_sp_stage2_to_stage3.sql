USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE AIRLINE_DWH;

CREATE OR REPLACE PROCEDURE STAGE_3.SP_STAGE2_TO_STAGE3(p_run_id STRING)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS OWNER
AS
$$
BEGIN
    BEGIN TRANSACTION;

    MERGE INTO STAGE_3.D_FLIGHT_STATUS t
    USING (
        SELECT column1 AS flight_status
        FROM VALUES ('On Time'), ('Delayed'), ('Cancelled')
    ) s
    ON t.flight_status = s.flight_status
    WHEN NOT MATCHED THEN INSERT (flight_status) VALUES (s.flight_status);

    INSERT INTO AUDIT.AUDIT_ROW_LOG (
        run_id, proc_name, source_object, target_table,
        rows_inserted, rows_updated, status
    )
    SELECT
        :p_run_id, 'SP_STAGE2_TO_STAGE3', 'VALUES', 'D_FLIGHT_STATUS',
        "number of rows inserted", "number of rows updated", 'SUCCESS'
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

    MERGE INTO STAGE_3.D_DATE t
    USING (
        SELECT
            TO_NUMBER(TO_CHAR(d, 'YYYYMMDD')) AS date_sk,
            d AS calendar_date,
            YEAR(d) AS year_num,
            MONTH(d) AS month_num,
            DAY(d) AS day_num
        FROM (
            SELECT DATEADD(day, SEQ4(), DATE '2022-01-01') AS d
            FROM TABLE(GENERATOR(ROWCOUNT => 365))
        )
    ) s
    ON t.calendar_date = s.calendar_date
    WHEN NOT MATCHED THEN INSERT (
        date_sk, calendar_date, year_num, month_num, day_num
    ) VALUES (
        s.date_sk, s.calendar_date, s.year_num, s.month_num, s.day_num
    );

    INSERT INTO AUDIT.AUDIT_ROW_LOG (
        run_id, proc_name, source_object, target_table,
        rows_inserted, rows_updated, status
    )
    SELECT
        :p_run_id, 'SP_STAGE2_TO_STAGE3', 'GENERATOR', 'D_DATE',
        "number of rows inserted", "number of rows updated", 'SUCCESS'
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

    MERGE INTO STAGE_3.D_AIRPORT t
    USING STAGE_2.S2_AIRPORT s
    ON t.airport_name = s.airport_name
       AND t.airport_country_code = s.airport_country_code
    WHEN MATCHED THEN UPDATE SET
        country_name = s.country_name,
        airport_continent = s.airport_continent,
        continents = s.continents
    WHEN NOT MATCHED THEN INSERT (
        airport_name, airport_country_code, country_name, airport_continent, continents
    ) VALUES (
        s.airport_name, s.airport_country_code, s.country_name,
        s.airport_continent, s.continents
    );

    INSERT INTO AUDIT.AUDIT_ROW_LOG (
        run_id, proc_name, source_object, target_table,
        rows_inserted, rows_updated, status
    )
    SELECT
        :p_run_id, 'SP_STAGE2_TO_STAGE3', 'S2_AIRPORT', 'D_AIRPORT',
        "number of rows inserted", "number of rows updated", 'SUCCESS'
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

    MERGE INTO STAGE_3.D_NATIONALITY t
    USING STAGE_2.S2_NATIONALITY s
    ON t.nationality = s.nationality
    WHEN NOT MATCHED THEN INSERT (nationality) VALUES (s.nationality);

    INSERT INTO AUDIT.AUDIT_ROW_LOG (
        run_id, proc_name, source_object, target_table,
        rows_inserted, rows_updated, status
    )
    SELECT
        :p_run_id, 'SP_STAGE2_TO_STAGE3', 'S2_NATIONALITY', 'D_NATIONALITY',
        "number of rows inserted", "number of rows updated", 'SUCCESS'
    FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

    MERGE INTO STAGE_3.F_PASSENGER_TRIP t
    USING (
        SELECT
            p.passenger_id,
            d.date_sk,
            a.airport_sk,
            n.nationality_sk,
            fs.flight_status_sk,
            p.arrival_airport,
            p.pilot_name,
            p.gender,
            p.age,
            p.ticket_type,
            p.passenger_status,
            p.airport_continent,
            IFF(p.flight_status = 'On Time', 1, 0) AS is_on_time,
            IFF(p.flight_status = 'Delayed', 1, 0) AS is_delayed,
            IFF(p.flight_status = 'Cancelled', 1, 0) AS is_cancelled
        FROM STAGE_2.STR_S2_PASSENGER p
        LEFT JOIN STAGE_3.D_DATE d
            ON d.calendar_date = p.departure_date
        LEFT JOIN STAGE_3.D_AIRPORT a
            ON a.airport_name = p.airport_name
           AND a.airport_country_code = p.airport_country_code
        LEFT JOIN STAGE_3.D_NATIONALITY n
            ON n.nationality = p.nationality
        LEFT JOIN STAGE_3.D_FLIGHT_STATUS fs
            ON fs.flight_status = p.flight_status
        WHERE p.METADATA$ACTION = 'INSERT'
          AND p.passenger_id IS NOT NULL
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY p.passenger_id
            ORDER BY p._load_ts DESC NULLS LAST
        ) = 1
    ) s
    ON t.passenger_id = s.passenger_id
    WHEN MATCHED THEN UPDATE SET
        date_sk = s.date_sk,
        airport_sk = s.airport_sk,
        nationality_sk = s.nationality_sk,
        flight_status_sk = s.flight_status_sk,
        arrival_airport = s.arrival_airport,
        pilot_name = s.pilot_name,
        gender = s.gender,
        age = s.age,
        ticket_type = s.ticket_type,
        passenger_status = s.passenger_status,
        airport_continent = s.airport_continent,
        is_on_time = s.is_on_time,
        is_delayed = s.is_delayed,
        is_cancelled = s.is_cancelled
    WHEN NOT MATCHED THEN INSERT (
        passenger_id, date_sk, airport_sk, nationality_sk, flight_status_sk,
        arrival_airport, pilot_name, gender, age, ticket_type, passenger_status,
        airport_continent, is_on_time, is_delayed, is_cancelled
    ) VALUES (
        s.passenger_id, s.date_sk, s.airport_sk, s.nationality_sk, s.flight_status_sk,
        s.arrival_airport, s.pilot_name, s.gender, s.age, s.ticket_type, s.passenger_status,
        s.airport_continent, s.is_on_time, s.is_delayed, s.is_cancelled
    );

    INSERT INTO AUDIT.AUDIT_ROW_LOG (
        run_id, proc_name, source_object, target_table,
        rows_inserted, rows_updated, status
    )
    SELECT
        :p_run_id, 'SP_STAGE2_TO_STAGE3', 'STR_S2_PASSENGER', 'F_PASSENGER_TRIP',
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
            :p_run_id, 'SP_STAGE2_TO_STAGE3', NULL, NULL, NULL, 'FAILED: ' || :SQLERRM
        );
        RAISE;
END;
$$;