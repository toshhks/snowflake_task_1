# Airline DWH

A small Snowflake warehouse built from an airline passenger dataset. It has three layers, a load from an internal stage, transformations through stored procedures and streams, and Airflow as the orchestrator. An audit table records insert and update counts. Time travel, a secure view with a row access policy, Snowpipe, and a report on the fact view are included as well.

The SQL setup scripts run as `ACCOUNTADMIN`, because that role creates the database, the ETL role, and the row access policy. Airflow and `scripts/put_to_stage.py` load data as `AIRFLOW_ETL_ROLE`. The report connects with the same account and reads the secure view as `BI_ADMIN` or `BI_EU`.

Connection settings live in `.env`, which is not committed:

- `SNOWFLAKE_ACCOUNT`
- `SNOWFLAKE_USER`
- `SNOWFLAKE_PASSWORD`
- `SNOWFLAKE_ROLE` is `AIRFLOW_ETL_ROLE` for the load
- `SNOWFLAKE_WAREHOUSE`
- `SNOWFLAKE_DATABASE`

Docker Compose passes these values into the Airflow container. The report uses the same file, except it does not take `SNOWFLAKE_ROLE`: the page role is `BI_ADMIN` or `BI_EU`.

## Model

The grain is one passenger. `Passenger ID` is unique. The source file has 98619 rows and dates from 2022-01-01 through 2022-12-30. The first CSV column has no name; stage 1 stores it as `src_row_num`. An airport key is the airport name plus the country code, because the same name exists in more than one country. Arrival codes `0` and `-` become `NULL` in stage 2.

| Layer | Objects |
| --- | --- |
| Stage 1 | `S1_PASSENGER`, all business columns as `VARCHAR`, plus the file name, load timestamp, and `run_id` |
| Stage 2 | `S2_PASSENGER` (typed age and departure date), `S2_AIRPORT`, `S2_NATIONALITY` |
| Stage 3 | `D_DATE`, `D_AIRPORT`, `D_NATIONALITY`, `D_FLIGHT_STATUS`, and the fact `F_PASSENGER_TRIP` |
| Audit | `AUDIT.AUDIT_ROW_LOG` |

Streams `STAGE_1.STR_S1_PASSENGER` and `STAGE_2.STR_S2_PASSENGER` are created before the first load. Several `MERGE` statements that read one stream run inside one transaction. Otherwise the first `MERGE` consumes the stream.

## Setup

Run the SQL files in Snowsight in this order. Run each file completely:

1. `sql/00_env.sql` creates the database, schemas `STAGE_1`, `STAGE_2`, `STAGE_3`, and `AUDIT`, the file format, and the internal stage.
2. `sql/01_ddl_tables.sql` creates the 10 tables.
3. `sql/02_streams.sql` creates the streams on the empty tables.
4. `sql/03_sp_load_stage1.sql`, `sql/04_sp_stage1_to_stage2.sql`, and `sql/05_sp_stage2_to_stage3.sql` create the procedures.
5. `sql/06_time_travel.sql` runs after the fact table is loaded.
6. `sql/07_secure_view_rls.sql` creates the secure view and the row access policy.
7. `sql/08_snowpipe.sql` runs once. Running it again recreates the pipe, and the same file can be loaded into stage 1 a second time.

The DAG uploads the CSV files to the stage. `scripts/put_to_stage.py` uploads the full file and the delta from the local machine and reads the connection settings from `.env`. Snowsight cannot run `PUT`.

Airflow:

```bash
docker compose up -d
```

The UI is at http://localhost:8080. The login is `admin`. The password is printed in the container logs on the line `Login with username: admin`. The first start spends a few minutes installing `apache-airflow-providers-snowflake`. The DAG `airline_dwh_pipeline` has no schedule and is triggered manually.

Task order: `put_files` → `load_full_via_procedure` → `load_delta_via_copy` → `load_via_snowpipe` → `stage1_to_stage2` → `stage2_to_stage3`. A rerun with the same files does not duplicate rows: `FORCE = FALSE`, the pipe remembers the loaded file, and `MERGE` matches on the business key.

Report:

```bash
.venv/bin/python bi/report_server.py
```

The page is http://127.0.0.1:8501. The `BI_ADMIN` and `BI_EU` links switch the role.

## How each requirement is covered

- Several layers. Stage 1 flows to stage 2 and then to stage 3, and the rows reach `STAGE_3.F_PASSENGER_TRIP`. After the full load, the delta, and Snowpipe, the fact has 98621 rows. There are 9107 airports, 240 nationalities, 365 dates, and 3 flight statuses.
- One-to-one load from a stage through a procedure. `STAGE_1.SP_LOAD_S1_PASSENGERS` runs `COPY INTO` from `@AIRLINE_STAGE/passengers/`. Airflow calls it in the `load_full_via_procedure` task.
- A second load method. The `load_delta_via_copy` task runs `COPY INTO` itself, from the `passengers_delta/` prefix, without a procedure. `data/airline_passengers_delta.csv` is not part of the original dataset. Its two rows make the audit show both an insert (`NEW0001`) and an update (`ABVWIg`, flight status `Delayed`).
- A pipeline of procedures and streams. `SP_STAGE1_TO_STAGE2` reads `STR_S1_PASSENGER`, and `SP_STAGE2_TO_STAGE3` reads `STR_S2_PASSENGER`. The DAG calls both procedures and passes the `run_id`.
- Audit. After each `COPY` and `MERGE`, the procedure writes `rows_inserted` and `rows_updated` to `AUDIT.AUDIT_ROW_LOG` from `RESULT_SCAN(LAST_QUERY_ID())`. A `MERGE` without a `WHEN MATCHED` branch does not return `number of rows updated`, so those audit rows store `0`.
- Time travel, 2 DDL and 2 DML. `sql/06_time_travel.sql` uses the fact clone `F_PASSENGER_TRIP_TT` and leaves the live fact unchanged. Preparation updates the flags of `ABVWIg` and deletes passenger `jkXXAX`. `LAST_QUERY_ID()` for those statements is stored in `q_update` and `q_delete`.
  - DDL: `CLONE ... BEFORE (STATEMENT => $q_update)` creates `F_PASSENGER_TRIP_TT_CLONE`.
  - DDL: `CREATE TABLE ... AS SELECT ... BEFORE (STATEMENT => $q_delete)` creates `F_PASSENGER_TRIP_TT_CTAS`.
  - DML: `INSERT` puts the `jkXXAX` row back from the state before the delete.
  - DML: `UPDATE` restores the `ABVWIg` flags from the state before the update.
- Secure view and row access policy. `sql/07_secure_view_rls.sql` creates `STAGE_3.VW_F_PASSENGER_TRIP` and the policy `STAGE_3.RAP_CONTINENT` on `airport_continent`. The file has no carrier, so the policy uses the continent. `BI_ADMIN` sees every row, and `BI_EU` sees only `EU`. The policy checks `CURRENT_ROLE()`, so it does not filter `ACCOUNTADMIN`. The check is `USE SECONDARY ROLES NONE`, then `USE ROLE`. `BI_ADMIN` sees six continents and 98621 rows. `BI_EU` sees only EU and 12335 rows.

## Optional steps

Both optional steps are implemented. There is no external bucket, so Snowpipe reads the same internal stage.

- `sql/08_snowpipe.sql` creates `STAGE_1.PIPE_S1_PASSENGER` with `AUTO_INGEST = FALSE` on the `snowpipe/` prefix. That prefix does not overlap the full-file `COPY` or the delta `COPY`. The `load_via_snowpipe` task runs `ALTER PIPE ... REFRESH` and waits for a `COPY_HISTORY` row. `data/airline_passengers_snowpipe.csv` added passenger `PIPE0001` (NAM, on time). The audit row is `SNOWPIPE_S1` with 1 insert.
- `bi/report_server.py` shows passengers by flight status and continent from `VW_F_PASSENGER_TRIP`. Under `BI_EU` the table collapses to EU. Under `BI_ADMIN` every continent is visible.
