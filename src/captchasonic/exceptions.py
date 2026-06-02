"""CaptchaSonic SDK exceptions — mapped from server errorId values."""


class SonicError(Exception):
    """Base exception for all CaptchaSonic SDK errors."""
    def __init__(self, message: str, error_id: int = -1):
        super().__init__(message)
        self.error_id = error_id


class InvalidApiKeyError(SonicError):
    """API key does not exist or is invalid."""


class InsufficientBalanceError(SonicError):
    """Account balance is zero or too low."""


class DailyLimitExceededError(SonicError):
    """Daily plan limit has been reached. Check retry_after for reset time."""
    def __init__(self, message: str, retry_after: int = 0):
        super().__init__(message)
        self.retry_after = retry_after


class MinuteLimitExceededError(SonicError):
    """Per-minute rate limit reached. Check retry_after for reset time."""
    def __init__(self, message: str, retry_after: int = 0):
        super().__init__(message)
        self.retry_after = retry_after


class QuotaExceededError(SonicError):
    """Count-based plan quota exhausted."""


class PlanExpiredError(SonicError):
    """Subscription plan has expired."""


class TaskNotReadyError(SonicError):
    """Task result is not yet available (still processing)."""


# Map server errorId → exception class
_ERROR_MAP: dict[int, type[SonicError]] = {
    1: InvalidApiKeyError,
    2: InsufficientBalanceError,
    3: DailyLimitExceededError,
    4: MinuteLimitExceededError,
    5: QuotaExceededError,
    6: PlanExpiredError,
}


def raise_for_error_id(error_id: int, description: str) -> None:
    """Raise the appropriate exception for a given errorId (non-zero)."""
    exc_class = _ERROR_MAP.get(error_id, SonicError)
    raise exc_class(description or f"Server error (errorId={error_id})", error_id)
