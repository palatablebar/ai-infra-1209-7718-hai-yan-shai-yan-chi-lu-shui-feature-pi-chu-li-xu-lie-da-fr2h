"""Multi-generation Baume feature schema bridge with transform DAG cycle detection."""

from .contracts import BridgedBrineFrame, BridgedFeatureRecord
from .service import (
    BaumeSchemaBridgeService,
    CyclicTransformDagError,
    validate_transform_dag,
)

__all__ = [
    "BaumeSchemaBridgeService",
    "BridgedBrineFrame",
    "BridgedFeatureRecord",
    "CyclicTransformDagError",
    "validate_transform_dag",
]
