from dataclasses import dataclass
from typing import Any, Optional


@dataclass
class Job:
    id: int
    name: str
    payload: Any
    priority: int
    attempts: int
    max_attempts: int
    last_error: Optional[str] = None
