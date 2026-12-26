import os
from typing import Any
from pathlib import Path

import yaml
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = PROJECT_ROOT / "config" / "platform.yaml"

def load_config(path: Path = CONFIG_PATH) -> dict[str, Any]:
    load_dotenv(PROJECT_ROOT / ".env")
    with open(path, encoding="utf-8") as f:
        config = yaml.safe_load(f)
    if not isinstance(config, dict):
        raise ValueError(f"{path} is empty or is not a YAML mapping")
    return config

def require_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"{name} is not set. Copy .env.example to .env and fill it in.")
    return value

def layer_path(config: dict[str, Any], layer: str) -> Path:
    paths = config["paths"]
    return PROJECT_ROOT / paths["data_root"] / paths[layer]