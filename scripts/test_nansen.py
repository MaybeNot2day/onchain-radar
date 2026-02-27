from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.db.models import init_db
from src.db.queries import Database
from src.monitoring.nansen_client import NansenClient
from src.utils.config import load_config


def main() -> None:
    config = load_config()
    api_key = config["env"].get("NANSEN_API_KEY", "")
    if not api_key:
        raise SystemExit("NANSEN_API_KEY is missing in .env")

    init_db(config["paths"]["db"])
    db = Database(config["paths"]["db"])
    try:
        client = NansenClient(api_key=api_key, db=db)
        body = client.post(
            "token-screener",
            {
                "chains": ["solana", "base"],
                "timeframe": "24h",
                "pagination": {"page": 1, "per_page": 5},
            },
        )
        print("Nansen token-screener OK")
        print(f"Rows returned: {len(body.get('data', []))}")
    finally:
        db.close()


if __name__ == "__main__":
    main()
