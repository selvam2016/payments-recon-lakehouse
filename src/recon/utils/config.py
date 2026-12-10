"""Load per-environment settings from conf/<env>.yml.

Every catalog, schema and volume path comes from here, so the same code runs in
dev and prod and the only difference between them is one YAML file.
"""

from pathlib import Path
from typing import Any

import yaml

VALID_ENVS = ("dev", "prod")

# Top-level keys every env file must have. Checked at load time so a typo in
# prod.yml fails the job at startup, not halfway through a write.
REQUIRED_KEYS = ("env", "catalog", "schemas", "storage", "recon")

# src/recon/utils/config.py -> repo root is three levels above the package dir
DEFAULT_CONF_DIR = Path(__file__).resolve().parents[3] / "conf"


def load_config(env: str, conf_dir: Path | None = None) -> dict[str, Any]:
    if env not in VALID_ENVS:
        raise ValueError(f"unknown env {env!r}, expected one of {VALID_ENVS}")

    path = (conf_dir or DEFAULT_CONF_DIR) / f"{env}.yml"
    with path.open(encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    missing = [k for k in REQUIRED_KEYS if k not in cfg]
    if missing:
        raise KeyError(f"{path.name} is missing keys: {missing}")
    # Guard against loading prod.yml while thinking it's dev (copy-paste mistake)
    if cfg["env"] != env:
        raise ValueError(f"{path.name} says env={cfg['env']!r}, expected {env!r}")
    # Volumes belong to a catalog. A dev path pointing into payflow_prod would let
    # a dev run write prod files, so every storage path must sit under this env's catalog.
    prefix = f"/Volumes/{cfg['catalog']}/"
    wrong = {k: v for k, v in cfg["storage"].items() if not v.startswith(prefix)}
    if wrong:
        raise ValueError(f"{path.name}: storage paths outside {prefix}: {wrong}")
    return cfg


def table_name(cfg: dict[str, Any], layer: str, table: str) -> str:
    """Three-part Unity Catalog name, e.g. payflow_dev.silver.dim_merchant."""
    return f"{cfg['catalog']}.{cfg['schemas'][layer]}.{table}"


def landing_path(cfg: dict[str, Any], source: str) -> str:
    """Folder in the landing volume for one source, e.g. .../landing/files/gateway."""
    return f"{cfg['storage']['landing_volume']}/{source}"


def checkpoint_path(cfg: dict[str, Any], stream: str) -> str:
    """Checkpoint folder for one Auto Loader stream. One folder per stream: two
    streams sharing a checkpoint would each skip files the other already read."""
    return f"{cfg['storage']['checkpoint_volume']}/{stream}"
