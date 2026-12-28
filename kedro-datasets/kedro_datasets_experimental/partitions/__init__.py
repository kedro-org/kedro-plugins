"""``AbstractDataset`` implementation to save partitioned data in parallel."""

from typing import Any

import lazy_loader as lazy

try:
    from .parallel_partitioned_dataset import ParallelPartitionedDataset
except (ImportError, RuntimeError):
    # For documentation builds that might fail due to dependency issues
    ParallelPartitionedDataset: Any

__getattr__, __dir__, __all__ = lazy.attach(
    __name__,
    submod_attrs={"parallel_partitioned_dataset": ["ParallelPartitionedDataset"]},
)
