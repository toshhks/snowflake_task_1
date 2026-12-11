from pathlib import Path

import snowflake.connector

ROOT = Path(__file__).resolve().parents[1]
ENV_KEYS = (
    "SNOWFLAKE_ACCOUNT",
    "SNOWFLAKE_USER",
    "SNOWFLAKE_PASSWORD",
    "SNOWFLAKE_ROLE",
    "SNOWFLAKE_WAREHOUSE",
    "SNOWFLAKE_DATABASE",
)


def snowflake_env() -> dict[str, str]:
    found = {}
    for line in (ROOT / ".env").read_text().splitlines():
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        found[key] = value
    missing = [key for key in ENV_KEYS if not found.get(key)]
    if missing:
        raise RuntimeError(f"Missing from .env: {', '.join(missing)}")
    return found


def main() -> None:
    settings = snowflake_env()
    conn = snowflake.connector.connect(
        account=settings["SNOWFLAKE_ACCOUNT"],
        user=settings["SNOWFLAKE_USER"],
        password=settings["SNOWFLAKE_PASSWORD"],
        role=settings["SNOWFLAKE_ROLE"],
        warehouse=settings["SNOWFLAKE_WAREHOUSE"],
        database=settings["SNOWFLAKE_DATABASE"],
        schema="STAGE_1",
    )
    cur = conn.cursor()
    base = ROOT / "data"
    files = (
        ("passengers", "airline_passengers.csv"),
        ("passengers_delta", "airline_passengers_delta.csv"),
    )
    try:
        for prefix, name in files:
            cur.execute(
                f"PUT file://{base / name} "
                f"@AIRLINE_DWH.STAGE_1.AIRLINE_STAGE/{prefix}/ "
                "AUTO_COMPRESS=TRUE OVERWRITE=TRUE"
            )
            print(prefix, cur.fetchall())
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    main()
