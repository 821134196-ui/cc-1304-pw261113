"""pointwise_delivery — feedback-edge iterative group executor.

Public API:

* :class:`Executor`, :class:`GroupSpec`, :class:`GroupHandle`, :class:`GroupReport`
* :class:`BoundedBuffer`, :class:`BufferLease`, :class:`Grant`, :class:`AllocationDenied`
* :class:`ThreadedDiskIO`, :class:`WriteTicket`, :class:`WriteReceipt`
* :class:`ThreadPoolNodeRunner`, :class:`NodeTask`, :class:`NodeOutcome`
* :class:`GroupRound`, :class:`RoundDecision`, :class:`RoundContext`,
  :class:`GroupStatus`, :class:`StopReason`
* :func:`execute_groups`

Deterministic test doubles live in :mod:`pointwise_delivery.testing`.
"""
from .buffer import BoundedBuffer, BufferLease, Grant
from .executor import (
    Executor,
    GroupHandle,
    GroupSpec,
    execute_groups,
)
from .io_backend import ThreadedDiskIO, WriteReceipt, WriteTicket
from .model import (
    AllocationDenied,
    DeliveryError,
    GroupReport,
    GroupRound,
    GroupStatus,
    GroupStopped,
    NodeBatchError,
    NodeFailure,
    OwnershipError,
    RoundContext,
    RoundDecision,
    StopReason,
)
from .nodes import NodeOutcome, NodeTask, ThreadPoolNodeRunner

__version__ = "0.1.0"

__all__ = [
    "Executor",
    "GroupSpec",
    "GroupHandle",
    "GroupReport",
    "execute_groups",
    "BoundedBuffer",
    "BufferLease",
    "Grant",
    "AllocationDenied",
    "ThreadedDiskIO",
    "WriteTicket",
    "WriteReceipt",
    "ThreadPoolNodeRunner",
    "NodeTask",
    "NodeOutcome",
    "GroupRound",
    "RoundDecision",
    "RoundContext",
    "GroupStatus",
    "StopReason",
    "GroupStopped",
    "NodeFailure",
    "NodeBatchError",
    "OwnershipError",
    "DeliveryError",
    "__version__",
]
