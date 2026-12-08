# Airline DWH

Небольшое хранилище по датасету авиапассажиров в Snowflake. Три слоя, загрузка из internal stage, преобразования процедурами и стримами, оркестратор Airflow. Аудит пишет число вставок и обновлений. Отдельно показаны time travel, secure view с row access policy, Snowpipe и отчёт по витрине.

База `AIRLINE_DWH`, warehouse `COMPUTE_WH`, роль загрузки `ACCOUNTADMIN`. Аккаунт коннектора `SZVCGUS-HP77243`, пользователь `TOSHHKS`. Пароль лежит только в `.env` как `SNOWFLAKE_PASSWORD` и в git не входит.

## Модель

Зерно — один пассажир. `Passenger ID` уникален. В файле 98619 строк, даты с 2022-01-01 по 2022-12-30. Первая колонка CSV без имени, в stage 1 она ложится в `src_row_num`. Ключ аэропорта — имя плюс код страны: одно имя встречается в разных странах. Коды прилёта `0` и `-` в stage 2 становятся `NULL`.

| Слой | Объекты |
| --- | --- |
| Stage 1 | `S1_PASSENGER`, все поля `VARCHAR`, плюс имя файла, время загрузки и `run_id` |
| Stage 2 | `S2_PASSENGER` (типизированные возраст и дата), `S2_AIRPORT`, `S2_NATIONALITY` |
| Stage 3 | `D_DATE`, `D_AIRPORT`, `D_NATIONALITY`, `D_FLIGHT_STATUS`, факт `F_PASSENGER_TRIP` |
| Audit | `AUDIT.AUDIT_ROW_LOG` |

Стримы `STAGE_1.STR_S1_PASSENGER` и `STAGE_2.STR_S2_PASSENGER` создаются до первой загрузки. Несколько MERGE из одного стрима идут в одной транзакции, иначе первый MERGE его съедает.

## Как поднять

SQL выполнять в Snowsight по порядку, каждый файл целиком:

1. `sql/00_env.sql` — база, схемы `STAGE_1`, `STAGE_2`, `STAGE_3`, `AUDIT`, file format, internal stage.
2. `sql/01_ddl_tables.sql` — 10 таблиц.
3. `sql/02_streams.sql` — стримы на пустых таблицах.
4. `sql/03_sp_load_stage1.sql`, `sql/04_sp_stage1_to_stage2.sql`, `sql/05_sp_stage2_to_stage3.sql` — процедуры.
5. `sql/06_time_travel.sql` — после того как факт уже заполнен.
6. `sql/07_secure_view_rls.sql` — secure view и политика.
7. `sql/08_snowpipe.sql` — один раз. Повторный запуск пересоздаёт пайп, и тот же файл может загрузиться в stage 1 ещё раз.

CSV в stage кладёт DAG. Отдельный скрипт `scripts/put_to_stage.py` загружает полный файл и дельту с машины, пароль спрашивает в консоли. Snowsight `PUT` не умеет.

Airflow:

```bash
docker compose up -d
```

Интерфейс: http://localhost:8080. Логин `admin`. Пароль печатается в логах строкой `Login with username: admin`. Первый старт несколько минут ставит `apache-airflow-providers-snowflake`. DAG `airline_dwh_pipeline` без расписания, его запускают вручную.

Порядок тасков: `put_files` → `load_full_via_procedure` → `load_delta_via_copy` → `load_via_snowpipe` → `stage1_to_stage2` → `stage2_to_stage3`. Повторный прогон со старыми файлами ничего не дублирует: `FORCE = FALSE`, пайп помнит загруженный файл, MERGE идёт по бизнес-ключу.

Отчёт:

```bash
.venv/bin/python bi/report_server.py
```

Страница: http://127.0.0.1:8501. Роль переключается ссылками `BI_ADMIN` и `BI_EU`.

## Чем закрыт каждый критерий

- Несколько слоёв. Stage 1 → stage 2 → stage 3, строки доходят до `STAGE_3.F_PASSENGER_TRIP`. После полной загрузки, дельты и Snowpipe в факте 98621 строка. Аэропортов 9107, национальностей 240, дат 365, статусов рейса 3.
- Загрузка 1:1 из stage процедурой. `STAGE_1.SP_LOAD_S1_PASSENGERS` делает `COPY INTO` из `@AIRLINE_STAGE/passengers/`. Airflow вызывает её таском `load_full_via_procedure`.
- Второй способ загрузки. Таск `load_delta_via_copy` сам выполняет `COPY INTO` из префикса `passengers_delta/`, без процедуры. Файл `data/airline_passengers_delta.csv` в исходном датасете не было: две строки нужны, чтобы аудит показал и вставку (`NEW0001`), и обновление (`ABVWIg`, статус рейса `Delayed`).
- Пайплайн на процедурах и стримах. `SP_STAGE1_TO_STAGE2` читает `STR_S1_PASSENGER`, `SP_STAGE2_TO_STAGE3` читает `STR_S2_PASSENGER`. Оба вызова делает DAG и передаёт туда `run_id`.
- Аудит. После каждого `COPY` и `MERGE` процедура пишет в `AUDIT.AUDIT_ROW_LOG` числа `rows_inserted` и `rows_updated` из `RESULT_SCAN(LAST_QUERY_ID())`. У MERGE без ветки `WHEN MATCHED` колонки `number of rows updated` нет, поэтому для них в аудит пишется `0`.
- Time travel, 2 DDL и 2 DML. Скрипт `sql/06_time_travel.sql` работает с клоном факта `F_PASSENGER_TRIP_TT`, живой факт не меняется. Подготовка: `UPDATE` флагов `ABVWIg` и `DELETE` пассажира `jkXXAX`, их `LAST_QUERY_ID()` сохраняются в `q_update` и `q_delete`.
  - DDL: `CLONE ... BEFORE (STATEMENT => $q_update)` в `F_PASSENGER_TRIP_TT_CLONE`.
  - DDL: `CREATE TABLE ... AS SELECT ... BEFORE (STATEMENT => $q_delete)` в `F_PASSENGER_TRIP_TT_CTAS`.
  - DML: `INSERT` строки `jkXXAX` обратно из состояния до удаления.
  - DML: `UPDATE` флагов `ABVWIg` из состояния до обновления.
- Secure view и row access policy. `sql/07_secure_view_rls.sql` создаёт `STAGE_3.VW_F_PASSENGER_TRIP` и политику `STAGE_3.RAP_CONTINENT` по колонке `airport_continent`. Перевозчика в файле нет, поэтому политика на континенте. `BI_ADMIN` видит все строки, `BI_EU` только `EU`. Политика смотрит на `CURRENT_ROLE()`: под `ACCOUNTADMIN` она не действует. Проверка: `USE SECONDARY ROLES NONE`, затем `USE ROLE`. Под `BI_ADMIN` шесть континентов и 98621 строка, под `BI_EU` только EU и 12335 строк.

## Необязательные шаги

Они сделаны. Внешнего бакета нет, поэтому Snowpipe читает тот же internal stage.

- `sql/08_snowpipe.sql` создаёт `STAGE_1.PIPE_S1_PASSENGER` с `AUTO_INGEST = FALSE` на префикс `snowpipe/`. Этот префикс не пересекается с `COPY` полного файла и дельты. Таск `load_via_snowpipe` вызывает `ALTER PIPE ... REFRESH` и ждёт запись в `COPY_HISTORY`. Файл `data/airline_passengers_snowpipe.csv` добавил пассажира `PIPE0001` (NAM, on time). В аудите это `SNOWPIPE_S1`, 1 вставка.
- Отчёт `bi/report_server.py` показывает пассажиров по статусу рейса и континенту из `VW_F_PASSENGER_TRIP`. Под `BI_EU` таблица схлопывается до EU, под `BI_ADMIN` видны все континенты.
