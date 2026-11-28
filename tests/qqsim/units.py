# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Parsing and formatting of the sizes, durations and timestamps used by batch systems.

Sizes are kept in kilobytes internally, as PBS does.
"""

import re
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from datetime import datetime

_SIZE_RE = re.compile(r"^\s*(\d+)\s*([kmgtp]?)(b|w)?\s*$", re.IGNORECASE)
_SIZE_FACTORS = {"": 1, "k": 1, "m": 1024, "g": 1024**2, "t": 1024**3, "p": 1024**4}

PBS_DATE_FORMAT = "%a %b %d %H:%M:%S %Y"


def parse_size_kb(text: str) -> int:
    """
    Parse a PBS size (e.g. `8gb`, `512mb`, `1024kb`, `100b`) into kilobytes.

    A number without a unit is in bytes, as in PBS. Byte values are rounded up to whole kilobytes.

    Raises:
        ValueError: If the text is not a valid size.
    """
    match = _SIZE_RE.match(text)
    if not match:
        raise ValueError(f"illegal size '{text}'")
    value, prefix, unit = int(match.group(1)), match.group(2).lower(), match.group(3)
    if unit is not None and unit.lower() == "w":
        raise ValueError(f"word sizes are not supported: '{text}'")
    if not prefix:
        # plain bytes
        return -(-value // 1024)
    return value * _SIZE_FACTORS[prefix]


def format_size_kb(kb: int) -> str:
    """Format kilobytes the way PBS prints sizes: in the largest unit that keeps an integer."""
    for unit, factor in (("tb", 1024**3), ("gb", 1024**2), ("mb", 1024)):
        if kb != 0 and kb % factor == 0:
            return f"{kb // factor}{unit}"
    return f"{kb}kb"


def parse_duration(text: str) -> int:
    """
    Parse a duration given as `[[hh:]mm:]ss` or as plain seconds into seconds.

    Raises:
        ValueError: If the text is not a valid duration.
    """
    parts = text.strip().split(":")
    if not 1 <= len(parts) <= 3 or not all(p.isdigit() for p in parts):
        raise ValueError(f"illegal duration '{text}'")
    seconds = 0
    for part in parts:
        seconds = seconds * 60 + int(part)
    return seconds


def format_duration(seconds: float) -> str:
    """Format seconds as `hh:mm:ss` (hours may exceed 24)."""
    seconds = max(0, int(seconds))
    return f"{seconds // 3600:02d}:{seconds % 3600 // 60:02d}:{seconds % 60:02d}"


def format_pbs_time(moment: datetime) -> str:
    """Format a timestamp as PBS prints it (e.g. `Sun Sep 21 00:00:00 2025`)."""
    return moment.strftime(PBS_DATE_FORMAT)
