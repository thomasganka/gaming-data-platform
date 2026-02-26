from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import dagster as dg
from dagster_sling import SlingReplicationCollectionComponent


@dataclass
class GamingSlingComponent(SlingReplicationCollectionComponent):
    """Custom Sling component that aligns target asset keys for downstream consumption.

    Overrides default Sling key generation to produce flat 2-level keys
    (e.g., gaming_raw/player_events) that Databricks and dbt components
    can reference directly.
    """

    def get_asset_spec(self, stream_definition: Mapping[str, Any]) -> dg.AssetSpec:
        base_spec = super().get_asset_spec(stream_definition)
        original_key = base_spec.key.path

        # Only remap target assets (not source assets)
        # Target keys come as ["target", "gaming_raw", "table_name"]
        # We flatten to ["gaming_raw", "table_name"]
        if len(original_key) >= 3 and original_key[0] == "target":
            new_key = dg.AssetKey(list(original_key[1:]))
            return base_spec.replace_attributes(key=new_key)

        return base_spec
