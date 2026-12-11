import html
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import snowflake.connector

ROOT = Path(__file__).resolve().parents[1]
ROLES = ("BI_ADMIN", "BI_EU")
ENV_KEYS = (
    "SNOWFLAKE_ACCOUNT",
    "SNOWFLAKE_USER",
    "SNOWFLAKE_PASSWORD",
    "SNOWFLAKE_WAREHOUSE",
    "SNOWFLAKE_DATABASE",
)

QUERY = """
SELECT
    airport_continent,
    SUM(is_on_time) AS on_time,
    SUM(is_delayed) AS delayed,
    SUM(is_cancelled) AS cancelled,
    COUNT(*) AS trips
FROM STAGE_3.VW_F_PASSENGER_TRIP
GROUP BY airport_continent
ORDER BY airport_continent
"""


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


def load_report(role: str) -> list[tuple]:
    settings = snowflake_env()
    conn = snowflake.connector.connect(
        account=settings["SNOWFLAKE_ACCOUNT"],
        user=settings["SNOWFLAKE_USER"],
        password=settings["SNOWFLAKE_PASSWORD"],
        role=role,
        warehouse=settings["SNOWFLAKE_WAREHOUSE"],
        database=settings["SNOWFLAKE_DATABASE"],
        schema="STAGE_3",
    )
    try:
        cur = conn.cursor()
        cur.execute("USE SECONDARY ROLES NONE")
        cur.execute(QUERY)
        return cur.fetchall()
    finally:
        conn.close()


def page(role: str, rows: list[tuple], error: str | None) -> bytes:
    total = sum(row[4] for row in rows)
    peak = max((row[4] for row in rows), default=1) or 1
    body = []
    for continent, on_time, delayed, cancelled, trips in rows:
        width = round(100 * trips / peak)
        body.append(
            "<tr>"
            f"<td>{html.escape(str(continent))}</td>"
            f"<td>{on_time}</td><td>{delayed}</td><td>{cancelled}</td>"
            f"<td>{trips}</td>"
            f"<td><span class='bar' style='width:{width}%'></span></td>"
            "</tr>"
        )
    links = " ".join(
        f"<a href='/?role={name}'>{name}</a>"
        + (" (current)" if name == role else "")
        for name in ROLES
    )
    message = f"<p class='error'>{html.escape(error)}</p>" if error else ""
    document = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Passenger trips</title>
<style>
body {{ font-family: sans-serif; margin: 2rem; }}
table {{ border-collapse: collapse; width: 100%; max-width: 52rem; }}
th, td {{ border-bottom: 1px solid #ddd; text-align: left; padding: 0.4rem; }}
.bar {{ display: inline-block; height: 0.8rem; background: #1f6feb; }}
.error {{ color: #9a1b1b; }}
</style>
</head>
<body>
<h1>Passengers by flight status and continent</h1>
<p>{links}</p>
{message}
<p>Trips visible to {html.escape(role)}: {total}</p>
<table>
<tr><th>Continent</th><th>On time</th><th>Delayed</th><th>Cancelled</th><th>Trips</th><th></th></tr>
{''.join(body)}
</table>
</body>
</html>
"""
    return document.encode()


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        role = parse_qs(urlparse(self.path).query).get("role", ["BI_ADMIN"])[0]
        if role not in ROLES:
            role = "BI_ADMIN"
        rows: list[tuple] = []
        error = None
        try:
            rows = load_report(role)
        except Exception as exc:
            error = str(exc)
        payload = page(role, rows, error)
        try:
            self.send_response(200 if error is None else 500)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        except BrokenPipeError:
            return

    def log_message(self, fmt: str, *args):
        print(self.address_string(), fmt % args)


if __name__ == "__main__":
    port = int(os.environ.get("BI_PORT", "8501"))
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    print(f"BI report at http://127.0.0.1:{port}")
    server.serve_forever()
