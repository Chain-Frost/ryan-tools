# ryan_library/processors/tuflow/__init__.py
"""TUFLOW processor package."""

from typing import TYPE_CHECKING

from ryan_tuflow.processors import tuflow as _owner

if TYPE_CHECKING:
    from .maximums_1d import CmxProcessor, NmxProcessor, ccAProcessor
    from .other_processors import (
        ChanProcessor,
        EOFProcessor,
        LProcessor,
        MBHistoryProcessor,
        MBNodeProcessor,
        POMMProcessor,
        POProcessor,
        RLLQmxProcessor,
        RLLQProcessor,
        RLPHmxProcessor,
        RLPHProcessor,
        RLRVolmxProcessor,
        RLRVolProcessor,
        SHmxProcessor,
        Split2dHProcessor,
        Split2dQProcessor,
        Split2dVProcessor,
        SQProcessor,
        TSMBProcessor,
    )
    from .timeseries_1d import CFProcessor, HProcessor, QProcessor, VProcessor

__all__ = [
    "CFProcessor",
    "ChanProcessor",
    "CmxProcessor",
    "EOFProcessor",
    "HProcessor",
    "LProcessor",
    "MBHistoryProcessor",
    "MBNodeProcessor",
    "NmxProcessor",
    "POMMProcessor",
    "POProcessor",
    "QProcessor",
    "RLLQProcessor",
    "RLLQmxProcessor",
    "RLPHProcessor",
    "RLPHmxProcessor",
    "RLRVolProcessor",
    "RLRVolmxProcessor",
    "SHmxProcessor",
    "SQProcessor",
    "Split2dHProcessor",
    "Split2dQProcessor",
    "Split2dVProcessor",
    "TSMBProcessor",
    "VProcessor",
    "ccAProcessor",
]


def __getattr__(name: str) -> object:
    if name in __all__:
        obj = getattr(_owner, name)
        globals()[name] = obj
        return obj
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)
