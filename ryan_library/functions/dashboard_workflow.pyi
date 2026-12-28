import math as math
import time as time
from collections.abc import Callable as Callable
from collections.abc import Sequence as Sequence
from concurrent.futures import Future as Future
from dataclasses import dataclass as dataclass
from multiprocessing import Pool as Pool
from multiprocessing import Queue as Queue
from multiprocessing import pool as _multiprocessing_pool
from multiprocessing.pool import ApplyResult as ApplyResult
from pathlib import Path as Path
from queue import Empty as Empty
from queue import Full as Full
from typing import TYPE_CHECKING as TYPE_CHECKING
from typing import Generic as Generic
from typing import Protocol as Protocol
from typing import cast as cast
from typing import runtime_checkable as runtime_checkable

from loguru import logger as logger
from ryan_core.functions.dashboard_workflow import DetachableProgressQueue as DetachableProgressQueue
from ryan_core.functions.dashboard_workflow import IndexedWorkflowItem as IndexedWorkflowItem
from ryan_core.functions.dashboard_workflow import MaybeEncodingError as MaybeEncodingError
from ryan_core.functions.dashboard_workflow import ProgressQueue as ProgressQueue
from ryan_core.functions.dashboard_workflow import TItem as TItem
from ryan_core.functions.dashboard_workflow import TResult as TResult
from ryan_core.functions.dashboard_workflow import WorkflowItemOutcome as WorkflowItemOutcome
from ryan_core.functions.dashboard_workflow import WorkflowRunReport as WorkflowRunReport
from ryan_core.functions.dashboard_workflow import (
    await_future_with_dashboard_refresh as await_future_with_dashboard_refresh,
)
from ryan_core.functions.dashboard_workflow import run_dashboard_workflow as run_dashboard_workflow
from ryan_core.functions.dashboard_workflow import run_dashboard_workflow_report as run_dashboard_workflow_report
from ryan_core.functions.live_dashboard import LiveWorkflowDashboard as LiveWorkflowDashboard
from ryan_core.functions.live_dashboard import WorkflowStatus as WorkflowStatus
from ryan_core.functions.loguru_helpers import LogQueue as LogQueue
from ryan_core.functions.loguru_helpers import finish_worker_pool as finish_worker_pool
from ryan_core.functions.loguru_helpers import normalize_log_level as normalize_log_level
from ryan_core.functions.loguru_helpers import worker_initializer as worker_initializer
from typing_extensions import TypeVar as TypeVar

multiprocessing_pool = _multiprocessing_pool
