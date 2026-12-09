"""Batch-invariant feature frame packing with strict valid-slot masking."""

from __future__ import annotations

from .contracts import (
    FEATURE_NAMES,
    LOCKED_FEATURE_MEANS,
    LOCKED_FEATURE_STDS,
    CompactBatchResult,
    CompactLaneFrame,
    ItemScore,
    PackedBatchResult,
    PackedBerthFrame,
    StowPackRequest,
    TideHydroContext,
)
from .memory_profile import (
    build_long_short_mixed_requests,
    format_bench_report,
    make_bench_vehicle,
    make_mux,
    measure_peak_memory,
    run_memory_benchmark,
)
from .publish import (
    FramePublicationRegistry,
    PublishReceipt,
    StaleFrameContractError,
)
from .service import (
    StowBatchPackerService,
    align_slot_raw_vector,
    canonical_digest,
    resolve_hydro,
)

__all__ = [
    "FEATURE_NAMES",
    "LOCKED_FEATURE_MEANS",
    "LOCKED_FEATURE_STDS",
    "CompactBatchResult",
    "CompactLaneFrame",
    "ItemScore",
    "PackedBerthFrame",
    "PackedBatchResult",
    "StowPackRequest",
    "TideHydroContext",
    "StowBatchPackerService",
    "align_slot_raw_vector",
    "canonical_digest",
    "resolve_hydro",
    "FramePublicationRegistry",
    "PublishReceipt",
    "StaleFrameContractError",
    "build_long_short_mixed_requests",
    "format_bench_report",
    "make_bench_vehicle",
    "make_mux",
    "measure_peak_memory",
    "run_memory_benchmark",
]
