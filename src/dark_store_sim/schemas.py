"""Strict API and configuration schemas with explicit UTF-8 loaders."""

import json
import math
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator


class StrictModel(BaseModel):
    """Base for schemas that reject coercion and undeclared fields."""

    model_config = ConfigDict(strict=True, extra="forbid")


class StoreLayout(StrictModel):
    rows: int = Field(gt=0)
    cols: int = Field(gt=0)
    cooler_rule: Literal["last_row"]


class TimingConfig(StrictModel):
    switch_sku_seconds: float = Field(ge=0)
    switch_row_seconds: float = Field(ge=0)
    picker_speed_cells_per_second: float = Field(gt=0)


class InventoryConfig(StrictModel):
    name: str = Field(min_length=1)
    units: int = Field(ge=0)


class RestockingConfig(StrictModel):
    threshold: int = Field(ge=0)
    restock_duration_seconds: float = Field(gt=0)
    units_to_add: int = Field(gt=0)


class PickerConfig(StrictModel):
    initial_count: int = Field(gt=0)


class GeneratorConfig(StrictModel):
    basket_size_weights: dict[int, float]
    sku_popularity_weights: dict[str, float]

    @model_validator(mode="after")
    def validate_weights(self) -> "GeneratorConfig":
        if not self.basket_size_weights:
            raise ValueError("basket_size_weights cannot be empty")
        if any(size < 1 for size in self.basket_size_weights):
            raise ValueError("basket sizes must be positive")
        if any(
            not math.isfinite(weight) or weight <= 0
            for weight in self.basket_size_weights.values()
        ):
            raise ValueError("basket weights must be finite and positive")
        if not math.isclose(sum(self.basket_size_weights.values()), 1.0):
            raise ValueError("basket_size_weights must sum to 1")
        if not self.sku_popularity_weights or any(
            not math.isfinite(weight) or weight <= 0
            for weight in self.sku_popularity_weights.values()
        ):
            raise ValueError("SKU popularity weights must be finite and positive")
        return self


class StoreConfig(StrictModel):
    layout: StoreLayout
    special_skus: list[str]
    timing: TimingConfig
    inventory: list[InventoryConfig]
    restocking: RestockingConfig
    pickers: PickerConfig
    generator: GeneratorConfig

    @model_validator(mode="after")
    def validate_sku_references(self) -> "StoreConfig":
        inventory_names = [item.name for item in self.inventory]
        if len(inventory_names) != len(set(inventory_names)):
            raise ValueError("inventory SKU names must be unique")
        inventory_set = set(inventory_names)
        if not set(self.special_skus) <= inventory_set:
            raise ValueError("special_skus must refer to configured inventory")
        if set(self.generator.sku_popularity_weights) != inventory_set:
            raise ValueError("SKU popularity weights must cover configured inventory")
        if max(self.generator.basket_size_weights) > len(self.inventory):
            raise ValueError("basket sizes cannot exceed the number of SKUs")
        return self


class RankingPolicy(StrictModel):
    sku_process_time: float = Field(gt=0)
    row_change_penalty: float = Field(ge=0)
    restock_delay_multiplier: float = Field(ge=1)
    cooler_row_constant: float = Field(ge=0)
    backlog_threshold_seconds: float = Field(ge=0)


class SimulationStepRequest(StrictModel):
    steps: int = Field(gt=0)
    max_events: int | None = Field(default=None, gt=0)


class SimulationRunRequest(StrictModel):
    duration_s: float = Field(gt=0)
    time_scale: float = Field(default=1.0, gt=0)
    seed: int | None = None


class SimulationResponse(StrictModel):
    sim_t: float = Field(ge=0)
    running: bool
    processed_events: int = Field(ge=0)


class OrderCreateRequest(StrictModel):
    sku_ids: list[int] = Field(min_length=1)


class OrderResponse(StrictModel):
    order_id: int
    status: Literal["pending", "picking", "completed", "failed"]
    arrival_sim_t: float = Field(ge=0)
    sku_ids: tuple[int, ...]
    etc_seconds: float = Field(ge=0)


class InventoryItemResponse(StrictModel):
    sku_id: int
    name: str
    units: int = Field(ge=0)
    row_id: int = Field(ge=0)
    col_id: int = Field(ge=0)


class InventoryResponse(StrictModel):
    items: list[InventoryItemResponse]


class RestockRequest(StrictModel):
    row_id: int = Field(ge=0)
    units_to_add: int | None = Field(default=None, gt=0)


class RestockResponse(StrictModel):
    row_id: int = Field(ge=0)
    started_sim_t: float = Field(ge=0)
    completes_sim_t: float = Field(ge=0)
    units_added: int = Field(gt=0)


class SlottingRequest(StrictModel):
    lookback_orders: int = Field(gt=0)


class SlottingMove(StrictModel):
    sku_id: int
    from_row_id: int = Field(ge=0)
    from_col_id: int = Field(ge=0)
    to_row_id: int = Field(ge=0)
    to_col_id: int = Field(ge=0)


class SlottingResponse(StrictModel):
    moves: list[SlottingMove]
    efficiency_gain_pct: float


class HeatmapCell(StrictModel):
    row_id: int = Field(ge=0)
    col_id: int = Field(ge=0)
    pick_count: int = Field(ge=0)


class HeatmapResponse(StrictModel):
    cells: list[HeatmapCell]


class AnalyticsResponse(StrictModel):
    completed_orders: int = Field(ge=0)
    failed_orders: int = Field(ge=0)
    average_pick_seconds: float = Field(ge=0)
    total_pick_seconds: float = Field(ge=0)


class ExportRequest(StrictModel):
    format: Literal["parquet", "jsonl"]
    max_rows_per_chunk: int = Field(gt=0)


class ExportResponse(StrictModel):
    export_id: int
    path: Path
    rows_exported: int = Field(ge=0)


class ResetRequest(StrictModel):
    confirmation: Literal["RESET"]


class ResetResponse(StrictModel):
    reset: bool
    sim_t: float = Field(ge=0)
    orders_deleted: int = Field(ge=0)


def load_store_config(path: Path) -> StoreConfig:
    """Load and validate a store YAML file using UTF-8."""
    with path.open(encoding="utf-8") as config_file:
        contents = yaml.safe_load(config_file)
    return StoreConfig.model_validate(contents)


def load_ranking_policy(path: Path) -> RankingPolicy:
    """Load and validate a ranking policy JSON file using UTF-8."""
    with path.open(encoding="utf-8") as policy_file:
        contents = json.load(policy_file)
    return RankingPolicy.model_validate(contents)
