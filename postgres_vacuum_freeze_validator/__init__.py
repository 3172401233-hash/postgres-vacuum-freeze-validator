"""Deterministic validator for PostgreSQL vacuum freeze and failover watermarks."""

from .acceptance import run_acceptance
from .config import ValidatorConfig
from .models import Xid
from .scenario import run_naive_incident, run_safe_incident

__all__ = [
    "ValidatorConfig",
    "Xid",
    "run_acceptance",
    "run_naive_incident",
    "run_safe_incident",
]

__version__ = "0.1.0"
