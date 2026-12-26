"""Generate local credentials once. Never replace an existing configuration."""
import os
from pathlib import Path
import secrets

ROOT = Path(__file__).resolve().parent
KEYS = ("MYSQL_ROOT_PASSWORD", "AIRFLOW_PASSWORD", "AIRFLOW_SECRET_KEY", "GRAFANA_PASSWORD")


def initialize(root):
    path = root / ".env"
    settings = ["SMARTBIKE_MODE=demo", "MAX_STATIONS=60", "POLL_SECONDS=30"]
    settings.extend(f"{key}={secrets.token_hex(20)}" for key in KEYS)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write("\n".join(settings) + "\n")


if __name__ == "__main__":
    try:
        initialize(ROOT)
    except FileExistsError:
        raise SystemExit("Existing .env preserved. Check the keys against .env.example.")
    print("Created .env. Keep this file private. Local usernames are admin.")
