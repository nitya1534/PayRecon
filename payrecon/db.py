"""PostgreSQL connections for the three PayRecon databases."""
import os
from pathlib import Path

import psycopg
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

# name: (environment variable prefix, host port from compose.yaml)
DATABASES = {
    "merchant": ("MERCHANT", 5433),
    "gateway": ("GATEWAY", 5434),
    "warehouse": ("WAREHOUSE", 5435),
}


def connect(name: str) -> psycopg.Connection:
    prefix, port = DATABASES[name]
    return psycopg.connect(
        host="127.0.0.1",
        port=port,
        dbname=os.environ[f"{prefix}_DB"],
        user=os.environ[f"{prefix}_USER"],
        password=os.environ[f"{prefix}_PASSWORD"],
        connect_timeout=5,
    )


if __name__ == "__main__":
    for name in DATABASES:
        with connect(name) as conn:
            row = conn.execute("SELECT current_database(), current_user").fetchone()
            print(f"{name}: connected to {row[0]} as {row[1]}")
