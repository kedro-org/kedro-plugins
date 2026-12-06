"""``AbstractDataset`` implementation to load every page of a paginated HTTP(S) API."""

from typing import Any

import lazy_loader as lazy

try:
    from .paginated_api_dataset import PaginatedAPIDataset
except (ImportError, RuntimeError):
    # For documentation builds that might fail due to dependency issues
    # https://github.com/pylint-dev/pylint/issues/4300#issuecomment-1043601901
    PaginatedAPIDataset: Any

__getattr__, __dir__, __all__ = lazy.attach(
    __name__, submod_attrs={"paginated_api_dataset": ["PaginatedAPIDataset"]}
)
