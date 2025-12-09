"""
Shared utility functions for LakeFlow Connect connectors.
"""

from typing import Dict, Any, Optional
import os


def get_connection_options(
    prefix: str,
    env_vars: Optional[Dict[str, str]] = None
) -> Dict[str, Any]:
    """
    Extract connection options from environment variables.
    
    Args:
        prefix: Environment variable prefix (e.g., "MAXIMO")
        env_vars: Optional dict of environment variables (defaults to os.environ)
    
    Returns:
        Dictionary of connection options
    """
    if env_vars is None:
        env_vars = dict(os.environ)
    
    options = {}
    prefix = prefix.upper() + "_"
    
    for key, value in env_vars.items():
        if key.startswith(prefix):
            option_key = key[len(prefix):].lower()
            options[option_key] = value
    
    return options


def mask_sensitive_options(options: Dict[str, Any]) -> Dict[str, Any]:
    """
    Mask sensitive values in options dict for logging.
    
    Args:
        options: Dictionary of options
    
    Returns:
        Dictionary with sensitive values masked
    """
    sensitive_keys = {"password", "apikey", "api_key", "secret", "token"}
    
    masked = {}
    for key, value in options.items():
        if any(sensitive in key.lower() for sensitive in sensitive_keys):
            masked[key] = "***MASKED***"
        else:
            masked[key] = value
    
    return masked


def validate_required_options(
    options: Dict[str, Any],
    required_keys: list
) -> None:
    """
    Validate that all required options are present.
    
    Args:
        options: Dictionary of options
        required_keys: List of required keys
    
    Raises:
        ValueError: If any required key is missing
    """
    missing = [key for key in required_keys if key not in options]
    
    if missing:
        raise ValueError(f"Missing required options: {', '.join(missing)}")


def parse_date_range(
    startdate: Optional[str] = None,
    enddate: Optional[str] = None,
    default_days: int = 30
) -> tuple:
    """
    Parse and validate date range.
    
    Args:
        startdate: Start date string (YYYY-MM-DD)
        enddate: End date string (YYYY-MM-DD)
        default_days: Default number of days if not specified
    
    Returns:
        Tuple of (startdate, enddate) as strings
    """
    from datetime import datetime, timedelta
    
    if enddate is None:
        enddate = datetime.now().strftime("%Y-%m-%d")
    
    if startdate is None:
        end = datetime.strptime(enddate, "%Y-%m-%d")
        start = end - timedelta(days=default_days)
        startdate = start.strftime("%Y-%m-%d")
    
    return startdate, enddate

