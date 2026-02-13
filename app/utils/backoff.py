"""
Exponential backoff utility for retry logic.
Calculates delay times based on retry attempts.
"""
import random
from typing import Optional


def exponential_backoff(
    retry_count: int,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    exponential_base: float = 2.0,
    jitter: bool = True
) -> float:
    """
    Calculate exponential backoff delay with optional jitter.
    
    Args:
        retry_count: Current retry attempt number (0-indexed)
        base_delay: Base delay in seconds
        max_delay: Maximum delay cap in seconds
        exponential_base: Base for exponential calculation
        jitter: Whether to add random jitter to prevent thundering herd
    
    Returns:
        Delay in seconds before next retry attempt
    """
    # Calculate exponential delay: base * (exponential_base ^ retry_count)
    delay = base_delay * (exponential_base ** retry_count)
    
    # Cap at maximum delay
    delay = min(delay, max_delay)
    
    # Add jitter (±25%) to prevent synchronized retries
    if jitter:
        jitter_amount = delay * 0.25
        delay = delay + random.uniform(-jitter_amount, jitter_amount)
        delay = max(0, delay)  # Ensure non-negative
    
    return delay
