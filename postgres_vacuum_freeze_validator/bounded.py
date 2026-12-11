from __future__ import annotations

from collections import deque
from typing import Any, Generic, Iterator, Optional, TypeVar

from .models import BudgetExceededError, canonical_json

T = TypeVar("T")


class MemoryBudget:
    def __init__(self, name: str, max_entries: int, max_bytes: int) -> None:
        if max_entries < 0 or max_bytes < 0:
            raise ValueError("memory limits must be non-negative")
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self.used_bytes = 0
        self.peak_bytes = 0
        self.entries = 0
        self.peak_entries = 0

    @staticmethod
    def measure(record: Any) -> int:
        return len(canonical_json(record).encode("utf-8"))

    def reserve(self, size_bytes: int, entries: int = 1) -> None:
        if self.entries + entries > self.max_entries:
            raise BudgetExceededError(
                f"{self.name} entry limit exceeded",
                {
                    "name": self.name,
                    "entries": self.entries + entries,
                    "max_entries": self.max_entries,
                },
            )
        if self.used_bytes + size_bytes > self.max_bytes:
            raise BudgetExceededError(
                f"{self.name} byte limit exceeded",
                {
                    "name": self.name,
                    "used_bytes": self.used_bytes + size_bytes,
                    "max_bytes": self.max_bytes,
                },
            )
        self.used_bytes += size_bytes
        self.entries += entries
        self.peak_bytes = max(self.peak_bytes, self.used_bytes)
        self.peak_entries = max(self.peak_entries, self.entries)

    def release(self, size_bytes: int, entries: int = 1) -> None:
        self.used_bytes = max(0, self.used_bytes - size_bytes)
        self.entries = max(0, self.entries - entries)

    def replace(
        self,
        old_size: int,
        new_size: int,
        *,
        same_entry: bool = True,
        add_entry: int = 0,
    ) -> None:
        entry_delta = 0 if same_entry else add_entry
        projected_entries = self.entries + entry_delta
        projected_bytes = self.used_bytes - old_size + new_size
        if projected_entries > self.max_entries:
            raise BudgetExceededError(
                f"{self.name} entry limit exceeded",
                {"name": self.name, "entries": projected_entries, "max_entries": self.max_entries},
            )
        if projected_bytes > self.max_bytes:
            raise BudgetExceededError(
                f"{self.name} byte limit exceeded",
                {"name": self.name, "used_bytes": projected_bytes, "max_bytes": self.max_bytes},
            )
        self.used_bytes = projected_bytes
        self.entries = projected_entries
        self.peak_bytes = max(self.peak_bytes, self.used_bytes)
        self.peak_entries = max(self.peak_entries, self.entries)

    def report(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "used_bytes": self.used_bytes,
            "peak_bytes": self.peak_bytes,
            "limit_bytes": self.max_bytes,
            "entries": self.entries,
            "peak_entries": self.peak_entries,
            "max_entries": self.max_entries,
            "within_budget": (
                self.used_bytes <= self.max_bytes and self.entries <= self.max_entries
            ),
        }


class BoundedRecordStore(Generic[T]):
    def __init__(self, name: str, max_entries: int, max_bytes: int) -> None:
        self.budget = MemoryBudget(name, max_entries, max_bytes)
        self._records: dict[str, T] = {}
        self._sizes: dict[str, int] = {}

    def put(self, key: str, record: T) -> int:
        new_size = self.budget.measure(record)
        if key in self._records:
            old_size = self._sizes[key]
            self.budget.replace(old_size, new_size, same_entry=True)
            self._records[key] = record
            self._sizes[key] = new_size
            return new_size
        self.budget.reserve(new_size, 1)
        self._records[key] = record
        self._sizes[key] = new_size
        return new_size

    def get(self, key: str) -> Optional[T]:
        return self._records.get(key)

    def require(self, key: str) -> T:
        try:
            return self._records[key]
        except KeyError as exc:
            raise KeyError(f"{self.budget.name} missing key {key}") from exc

    def remove(self, key: str) -> Optional[T]:
        record = self._records.pop(key, None)
        size = self._sizes.pop(key, 0)
        if record is not None:
            self.budget.release(size, 1)
        return record

    def keys(self) -> list[str]:
        return list(self._records)

    def values(self) -> list[T]:
        return list(self._records.values())

    def items(self) -> list[tuple[str, T]]:
        return list(self._records.items())

    def __contains__(self, key: object) -> bool:
        return key in self._records

    def __len__(self) -> int:
        return len(self._records)

    def report(self) -> dict[str, Any]:
        return self.budget.report()


class BoundedDeadTupleQueue:
    def __init__(self, max_entries: int, max_bytes: int, name: str = "dead_tuple_queue") -> None:
        self.budget = MemoryBudget(name, max_entries, max_bytes)
        self._items: deque[Any] = deque()
        self._index: dict[str, Any] = {}

    def upsert(self, item: Any) -> int:
        item.size_bytes = self.budget.measure(item)
        if item.candidate_id in self._index:
            old = self._index[item.candidate_id]
            old_size = old.size_bytes
            self.budget.replace(old_size, item.size_bytes, same_entry=True)
            self._index[item.candidate_id] = item
            try:
                position = self._items.index(old)
                self._items[position] = item
            except ValueError:
                self._items.append(item)
            return item.size_bytes
        self.budget.reserve(item.size_bytes, 1)
        self._items.append(item)
        self._index[item.candidate_id] = item
        return item.size_bytes

    def discard(self, candidate_id: str) -> bool:
        item = self._index.pop(candidate_id, None)
        if item is None:
            return False
        try:
            self._items.remove(item)
        except ValueError:
            pass
        self.budget.release(item.size_bytes, 1)
        return True

    def get(self, candidate_id: str) -> Optional[Any]:
        return self._index.get(candidate_id)

    def all(self) -> list[Any]:
        return list(self._items)

    def __iter__(self) -> Iterator[Any]:
        return iter(self._items)

    def __len__(self) -> int:
        return len(self._items)

    def report(self) -> dict[str, Any]:
        return self.budget.report()
