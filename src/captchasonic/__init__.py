__version__ = "1.0.0"

from .client import CaptchaSonic
from .async_client import AsyncCaptchaSonic
from .exceptions import (
    SonicError,
    InvalidApiKeyError,
    InsufficientBalanceError,
    DailyLimitExceededError,
    MinuteLimitExceededError,
    QuotaExceededError,
    PlanExpiredError,
    TaskNotReadyError,
)

__all__ = [
    "CaptchaSonic",
    "AsyncCaptchaSonic",
    "SonicError",
    "InvalidApiKeyError",
    "InsufficientBalanceError",
    "DailyLimitExceededError",
    "MinuteLimitExceededError",
    "QuotaExceededError",
    "PlanExpiredError",
    "TaskNotReadyError",
]
