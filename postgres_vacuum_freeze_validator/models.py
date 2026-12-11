from __future__ import annotations

import dataclasses
import json
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Optional

from .config import ValidatorConfig

XID_MOD = 1 << 32
XID_MASK = XID_MOD - 1
FROZEN_XID_VALUE = 2
FIRST_NORMAL_XID = 3


class ValidatorError(Exception):
    def __init__(
        self,
        message: str,
        code: str = "VALIDATOR_ERROR",
        details: Optional[dict[str, Any]] = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.details = details or {}


class BudgetExceededError(ValidatorError):
    def __init__(self, message: str, details: Optional[dict[str, Any]] = None) -> None:
        super().__init__(message, "MEMORY_BUDGET_EXCEEDED", details)


class SnapshotFencedError(ValidatorError):
    def __init__(self, message: str, details: Optional[dict[str, Any]] = None) -> None:
        super().__init__(message, "SNAPSHOT_FENCED", details)


class WatermarkError(ValidatorError):
    def __init__(self, message: str, details: Optional[dict[str, Any]] = None) -> None:
        super().__init__(message, "WATERMARK_VIOLATION", details)


class SnapshotVersionMissingError(ValidatorError):
    def __init__(self, message: str, details: Optional[dict[str, Any]] = None) -> None:
        super().__init__(message, "SNAPSHOT_VERSION_MISSING", details)


@dataclass(frozen=True, slots=True)
class Xid:
    epoch: int
    value: int

    def __post_init__(self) -> None:
        if self.epoch < 0:
            raise ValueError("XID epoch must be non-negative")
        if not 0 <= self.value < XID_MOD:
            raise ValueError("raw XID must fit in uint32")

    @property
    def full(self) -> int:
        return self.epoch * XID_MOD + self.value

    @property
    def raw(self) -> int:
        return self.value

    @classmethod
    def raw32(cls, value: int, epoch: int = 0) -> "Xid":
        return cls(epoch, value & XID_MASK)

    @classmethod
    def from_full(cls, full: int) -> "Xid":
        epoch, value = divmod(int(full), XID_MOD)
        return cls(epoch, value)

    def retreat(self, amount: int) -> "Xid":
        return Xid.from_full(self.full - int(amount))

    def advance(self, amount: int) -> "Xid":
        return Xid.from_full(self.full + int(amount))

    def __lt__(self, other: object) -> bool:
        if not isinstance(other, Xid):
            return NotImplemented
        return self.full < other.full

    def __le__(self, other: object) -> bool:
        if not isinstance(other, Xid):
            return NotImplemented
        return self.full <= other.full

    def __gt__(self, other: object) -> bool:
        if not isinstance(other, Xid):
            return NotImplemented
        return self.full > other.full

    def __ge__(self, other: object) -> bool:
        if not isinstance(other, Xid):
            return NotImplemented
        return self.full >= other.full

    def __repr__(self) -> str:
        return f"Xid(epoch={self.epoch}, raw=0x{self.value:08x}, full={self.full})"


def frozen_xid() -> Xid:
    return Xid(0, FROZEN_XID_VALUE)


def is_frozen_xid(xid: Optional[Xid]) -> bool:
    return xid is not None and xid.epoch == 0 and xid.value == FROZEN_XID_VALUE


class XidClock:
    def __init__(self, epoch: int = 0, next_value: int = FIRST_NORMAL_XID) -> None:
        self.epoch = epoch
        self.next_value = next_value

    @property
    def next_xid(self) -> Xid:
        return Xid(self.epoch, self.next_value)

    def allocate(self) -> Xid:
        xid = Xid(self.epoch, self.next_value)
        self.next_value += 1
        if self.next_value >= XID_MOD:
            self.epoch += 1
            self.next_value = FIRST_NORMAL_XID
        return xid

    def advance(self, count: int) -> Xid:
        last = self.next_xid
        for _ in range(max(0, int(count))):
            last = self.allocate()
        return last

    def jump_to(self, xid: Xid) -> None:
        self.epoch = xid.epoch
        self.next_value = xid.value


class CommitState(str, Enum):
    IN_PROGRESS = "in_progress"
    COMMITTED = "committed"
    ABORTED = "aborted"


class CommitLog:
    def __init__(self) -> None:
        self._states: dict[Xid, CommitState] = {}
        self._lsn: dict[Xid, int] = {}

    def set_state(self, xid: Xid, state: CommitState, lsn: int = 0) -> None:
        self._states[xid] = state
        self._lsn[xid] = lsn

    def commit(self, xid: Xid, lsn: int = 0) -> None:
        self.set_state(xid, CommitState.COMMITTED, lsn)

    def abort(self, xid: Xid) -> None:
        self.set_state(xid, CommitState.ABORTED)

    def state(self, xid: Xid) -> CommitState:
        return self._states.get(xid, CommitState.IN_PROGRESS)

    def is_committed(self, xid: Optional[Xid]) -> bool:
        return xid is not None and self.state(xid) is CommitState.COMMITTED

    def lsn(self, xid: Xid) -> int:
        return self._lsn.get(xid, 0)


class SnapshotStatus(str, Enum):
    ACTIVE = "active"
    RENEWED = "renewed"
    DISCONNECTED_GRACE = "disconnected_grace"
    CLOSED = "closed"
    FENCED = "fenced"


RETENTION_SNAPSHOT_STATUSES = frozenset(
    {
        SnapshotStatus.ACTIVE.value,
        SnapshotStatus.RENEWED.value,
        SnapshotStatus.DISCONNECTED_GRACE.value,
    }
)


class FeedbackStatus(str, Enum):
    CURRENT = "current"
    LAGGING = "lagging"
    STALE = "stale"
    CAUGHT_UP = "caught_up"


class NodeRole(str, Enum):
    PRIMARY = "primary"
    REPLICA = "replica"
    FENCED_OLD_PRIMARY = "fenced_old_primary"


@dataclass(slots=True)
class TupleVersion:
    version_id: str
    relation_id: str
    key: str
    value: dict[str, Any]
    xmin: Xid
    xmax: Optional[Xid] = None
    sequence: int = 0
    insert_lsn: int = 0
    delete_lsn: Optional[int] = None
    original_xmin: Optional[Xid] = None
    frozen: bool = False
    removed: bool = False
    removed_at_ms: Optional[int] = None
    removal_code: Optional[str] = None


@dataclass(slots=True)
class DatabaseInfo:
    database_id: str
    name: str
    frozen_xid: Xid


@dataclass(slots=True)
class RelationInfo:
    relation_id: str
    database_id: str
    name: str
    frozen_xid: Xid


@dataclass(slots=True)
class Snapshot:
    snapshot_id: str
    owner: str
    kind: str
    node_id: str
    term: int
    timeline: int
    xmin: Xid
    xmax: Xid
    created_at_ms: int
    heartbeat_at_ms: int
    lease_ms: int = 10_000
    status: str = SnapshotStatus.ACTIVE.value
    lsn: int = 0
    active_xids: tuple[Xid, ...] = field(default_factory=tuple)
    own_xids: tuple[Xid, ...] = field(default_factory=tuple)
    closed_at_ms: Optional[int] = None
    close_reason: Optional[str] = None


@dataclass(slots=True)
class FeedbackRecord:
    replica_id: str
    node_id: str
    feedback_xmin: Xid
    feedback_xmax: Xid
    feedback_lsn: int
    sent_at_ms: int
    received_at_ms: int
    heartbeat_at_ms: int
    status: str = FeedbackStatus.LAGGING.value
    lag_bytes: int = 0
    lag_ms: int = 0
    snapshot_id: Optional[str] = None
    history: list[dict[str, Any]] = field(default_factory=list)


@dataclass(slots=True)
class WatermarkTransition:
    at_ms: int
    previous: Xid
    current: Xid
    reason: str


@dataclass(slots=True)
class WatermarkRecord:
    key: str
    kind: str
    frozen_xid: Xid
    updated_at_ms: int
    cutoff_xid: Optional[Xid] = None
    database_id: Optional[str] = None
    relation_id: Optional[str] = None
    history: list[WatermarkTransition] = field(default_factory=list)


@dataclass(slots=True)
class DeadTupleCandidate:
    candidate_id: str
    version_id: str
    relation_id: str
    key: str
    xmin: Xid
    xmax: Optional[Xid]
    reason: str
    enqueued_at_ms: int
    size_bytes: int = 0


@dataclass(slots=True)
class NodeInfo:
    node_id: str
    role: str = NodeRole.REPLICA.value
    term: int = 1
    timeline: int = 1
    lsn: int = 0
    healthy: bool = True
    writer_fenced: bool = False
    promoted_at_ms: Optional[int] = None


@dataclass(slots=True)
class ConnectionInfo:
    connection_id: str
    pool_id: str
    current_primary_id: str
    term: int
    timeline: int
    state: str = "connected"
    snapshot_id: Optional[str] = None


@dataclass(slots=True)
class Violation:
    code: str
    severity: str
    subject: str
    detail: str
    at_ms: int
    evidence: dict[str, Any] = field(default_factory=dict)


def json_default(obj: Any) -> Any:
    if isinstance(obj, Xid):
        return {"epoch": obj.epoch, "raw_xid": obj.value, "full_xid": obj.full}
    if isinstance(obj, Enum):
        return obj.value
    if dataclasses.is_dataclass(obj):
        return dataclasses.asdict(obj)
    if isinstance(obj, (set, frozenset, tuple)):
        return list(obj)
    if isinstance(obj, bytes):
        return obj.decode("utf-8", errors="replace")
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


def canonical_json(obj: Any) -> str:
    return json.dumps(
        obj,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=json_default,
    )


def dumps_json(obj: Any, indent: Optional[int] = 2) -> str:
    return json.dumps(
        obj,
        ensure_ascii=False,
        indent=indent,
        default=json_default,
    )


def config_from_dict(values: dict[str, Any]) -> ValidatorConfig:
    allowed = {field.name for field in dataclasses.fields(ValidatorConfig)}
    return ValidatorConfig(**{key: value for key, value in values.items() if key in allowed})
