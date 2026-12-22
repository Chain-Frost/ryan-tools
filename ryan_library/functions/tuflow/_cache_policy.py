"""Shared mode names and key validation for the TUFLOW caches."""

import hashlib
import json
import re
from pathlib import Path
from typing import Literal

CacheMode = Literal["off", "auto", "refresh", "readonly"]
CACHE_KEY = re.compile(r"[0-9a-f]{64}\Z")
COLLECTION_CACHE_DIRECTORY = "tuflow-v1"


def cache_key(identity: bytes) -> str:
    """Return the cache filename key for a serialized identity."""
    return hashlib.sha256(identity).hexdigest()


def collection_cache_key(identity: str, signature: dict[str, object]) -> str:
    """Include the working directory in keys for frames with relative path columns."""
    return cache_key(json.dumps([identity, str(Path.cwd()), signature], sort_keys=True).encode())


def validate_cache_mode(mode: CacheMode) -> None:
    """Reject an unsupported cache policy passed by an untyped caller."""
    if mode not in ("off", "auto", "refresh", "readonly"):
        msg = f"Unsupported cache mode: {mode!r}"
        raise ValueError(msg)
