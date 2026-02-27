from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.db.models import init_db
from src.utils.config import load_config


def main() -> None:
    config = load_config()
    init_db(config["paths"]["db"])
    print(f"Database initialized at {config['paths']['db']}")


if __name__ == "__main__":
    main()
