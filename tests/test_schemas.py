"""Configuration loader tests for strict application schemas."""

from pathlib import Path

from dark_store_sim.schemas import load_store_config

ROOT = Path(__file__).resolve().parents[1]


def test_store_config_loader_validates_utf8_yaml_configuration() -> None:
    config = load_store_config(ROOT / "config" / "store_config.yaml")

    assert config.layout.rows == 6
    assert config.layout.cols == 5
    assert config.layout.cooler_rule == "last_row"
    assert len(config.inventory) == 31
