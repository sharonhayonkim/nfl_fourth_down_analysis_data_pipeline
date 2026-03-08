import os
import sys
from pathlib import Path

import snowflake.connector
from dotenv import load_dotenv


def read_sql_file(path: Path) -> str:
    with open(path, "r", encoding="utf-8") as f:
        return f.read()


def execute_sql_file(cur, file_path: Path) -> None:
    sql_text = read_sql_file(file_path)
    # print(f"\n--- Running {file_path.name} ---")

    statements = [s.strip() for s in sql_text.split(";") if s.strip()]

    for i, stmt in enumerate(statements, start=1):
        # print(f"Executing statement {i} from {file_path.name}...")
        cur.execute(stmt)

        try:
            rows = cur.fetchall()
            if rows:
                print(rows[:5])
        except Exception:
            pass

    # print(f"--- Finished {file_path.name} ---")


def main():
    repo_root = Path(__file__).resolve().parent
    load_dotenv(repo_root / ".env")

    sql_dir = repo_root / "dags" / "sql"

    sql_files = [
        sql_dir / "10_copy_into_staging.sql",
        sql_dir / "20_build_dims_facts.sql",
    ]

    missing = [str(p) for p in sql_files if not p.exists()]
    if missing:
        print("Missing SQL files:")
        for m in missing:
            print(m)
        sys.exit(1)

    conn = snowflake.connector.connect(
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "FOURTH_DOWN_WH"),
        database=os.getenv("SNOWFLAKE_DATABASE", "FOURTH_DOWN_DM"),
        schema=os.getenv("SNOWFLAKE_SCHEMA", "STAGING"),
        role=os.getenv("SNOWFLAKE_ROLE"),
    )

    try:
        with conn.cursor() as cur:
            for sql_file in sql_files:
                execute_sql_file(cur, sql_file)
    finally:
        conn.close()

    print("\nAll Snowflake SQL files ran successfully.")


if __name__ == "__main__":
    main()