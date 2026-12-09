import pytest

from recon.utils.config import DEFAULT_CONF_DIR, load_config, table_name


def _keys(d, prefix=""):
    """Flatten nested keys, e.g. storage.landing_volume."""
    out = set()
    for k, v in d.items():
        out.add(prefix + k)
        if isinstance(v, dict):
            out |= _keys(v, prefix + k + ".")
    return out


def test_dev_and_prod_have_the_same_keys():
    # If prod.yml drifts from dev.yml, a job that works in dev breaks in prod.
    assert _keys(load_config("dev")) == _keys(load_config("prod"))


def test_dev_and_prod_point_at_different_storage():
    dev, prod = load_config("dev"), load_config("prod")
    assert dev["catalog"] != prod["catalog"]
    assert dev["storage"]["landing_volume"] != prod["storage"]["landing_volume"]
    assert dev["storage"]["checkpoint_volume"] != prod["storage"]["checkpoint_volume"]


def test_unknown_env_is_rejected():
    with pytest.raises(ValueError, match="unknown env"):
        load_config("staging")


def test_env_field_must_match_file_name(tmp_path):
    src = (DEFAULT_CONF_DIR / "prod.yml").read_text(encoding="utf-8")
    (tmp_path / "dev.yml").write_text(src, encoding="utf-8")
    with pytest.raises(ValueError, match="expected 'dev'"):
        load_config("dev", conf_dir=tmp_path)


def test_missing_key_fails_fast(tmp_path):
    (tmp_path / "dev.yml").write_text("env: dev\ncatalog: payflow_dev\n", encoding="utf-8")
    with pytest.raises(KeyError, match="missing keys"):
        load_config("dev", conf_dir=tmp_path)


def test_storage_path_in_another_catalog_is_rejected(tmp_path):
    # A dev config whose volume points at the prod catalog must not load.
    src = (DEFAULT_CONF_DIR / "dev.yml").read_text(encoding="utf-8")
    bad = src.replace("/Volumes/payflow_dev/landing", "/Volumes/payflow_prod/landing")
    (tmp_path / "dev.yml").write_text(bad, encoding="utf-8")
    with pytest.raises(ValueError, match="storage paths outside"):
        load_config("dev", conf_dir=tmp_path)


def test_table_name_uses_catalog_and_layer():
    name = table_name(load_config("dev"), "silver", "dim_merchant")
    assert name == "payflow_dev.silver.dim_merchant"
