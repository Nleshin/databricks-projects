"""Command-line interface for one generator batch."""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path
from typing import Any

from retail_data_generator.generator import RetailGenerator


def load_config(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as stream:
        data = json.load(stream)
    if not isinstance(data, dict):
        raise ValueError("Configuration root must be a JSON object")
    return data


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate one retail data batch")
    parser.add_argument("--config", type=Path, default=Path("config.json"))
    parser.add_argument("--log-level", default="INFO", choices=("DEBUG", "INFO", "WARNING", "ERROR"))
    args = parser.parse_args()
    logging.basicConfig(level=getattr(logging, args.log_level), format="%(asctime)s %(levelname)s %(message)s")
    try:
        config = load_config(args.config)
        result = RetailGenerator(config).run()
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except (OSError, ValueError, KeyError) as exc:
        logging.error("Generation failed: %s", exc)
        return 1


if __name__ == "__main__":
    main()
