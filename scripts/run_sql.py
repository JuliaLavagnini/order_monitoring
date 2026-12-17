"""Run T-SQL script files against the database in the settings file (.env, or .env.<name> with ORDER_MONITORING_ENV).

Used for Azure SQL, where the Docker sqlcmd isn't available and the portal query editor rejects GO.
Usage: python scripts/run_sql.py sql/002_create_order_events.sql sql/003_create_export_watermark.sql
"""

import argparse
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # so `replayer` imports when run as a file

from replayer import db  # noqa: E402
from replayer.config import env_file, load_db_settings  # noqa: E402

# GO is not T-SQL: it's a client-side batch separator (sqlcmd, SSMS). The server would reject it,
# so each batch between GO lines is sent on its own, which is what sqlcmd does too.
GO_LINE = re.compile(r"^\s*GO\s*;?\s*$", re.IGNORECASE | re.MULTILINE)


def split_batches(script: str) -> list[str]:
    return [batch.strip() for batch in GO_LINE.split(script) if batch.strip()]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("files", nargs="+", type=Path)
    args = parser.parse_args()

    settings = load_db_settings()
    print(f"Settings {env_file().name}: {settings.server} / {settings.database}")
    conn = db.connect(settings)
    try:
        for path in args.files:
            batches = split_batches(path.read_text(encoding="utf-8"))
            cursor = conn.cursor()
            for batch in batches:
                cursor.execute(batch)
            conn.commit()  # one transaction per file: a failing batch leaves that file's changes undone
            print(f"{path}: {len(batches)} batch(es) OK")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
