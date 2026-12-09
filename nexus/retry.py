import random

MAX_BACKOFF_EXPONENT = 60


def calculate_backoff(attempt: int, base_seconds: float = 1.0, max_seconds: float = 60.0) -> float:
    """
    Calculates exponential backoff with jitter to avoid thundering herd problem.
    """
    if base_seconds < 0 or max_seconds < 0:
        raise ValueError("base_seconds and max_seconds must be non-negative")
    if base_seconds == 0 or max_seconds == 0:
        return 0.0

    clamped_attempt = max(0, min(int(attempt), MAX_BACKOFF_EXPONENT))
    factor = 2 ** clamped_attempt
    backoff = min(max_seconds, base_seconds * factor)
    return random.uniform(0.5 * backoff, backoff)
