"""
Redis string protocol parser utilities.
Handles parsing of Redis string values in format "{key}:{value},{key}:{value},..."
"""

from itertools import islice
from typing import TypeVar, Callable

T = TypeVar('T')
SUPPORTED_PAYLOAD_MODES = {"text"}


def parse_key_value_pairs(
    data: str | bytes | None,
    separator: str = ",",
    key_value_sep: str = ":",
    max_items: int | None = None,
    value_parser: Callable[[str], T] = lambda x: x
) -> dict[str, T]:
    """
    Parse key-value pairs from Redis string format.
    
    Format: "{key1}:{value1},{key2}:{value2},..."
    
    Args:
        data: Redis string value or None
        separator: Separator between pairs (default: ",")
        key_value_sep: Separator between key and value (default: ":")
        max_items: Maximum number of items to parse (None = no limit)
        value_parser: Function to parse value string (default: identity)
    
    Returns:
        Dictionary mapping key -> parsed value. Invalid entries are skipped.
    
    Examples:
        >>> parse_key_value_pairs("a:1.0,b:2.0", value_parser=float)
        {'a': 1.0, 'b': 2.0}
        
        >>> parse_key_value_pairs("x:1,y:2,z:3", max_items=2)
        {'x': '1', 'y': '2'}
        
        >>> parse_key_value_pairs(None)
        {}
    """
    if isinstance(data, bytes):
        data = data.decode("utf-8", errors="ignore")

    if not data:
        return {}
    
    result = {}
    if max_items is not None:
        if max_items <= 0:
            return result
        start = 0
        processed = 0
        sep_len = len(separator)
        while processed < max_items:
            idx = data.find(separator, start)
            if idx == -1:
                pair = data[start:]
            else:
                pair = data[start:idx]
            processed += 1
            try:
                parts = pair.split(key_value_sep, 1)  # Split only on first occurrence
                if len(parts) == 2:
                    key, value_str = parts
                    result[key] = value_parser(value_str)
            except (ValueError, IndexError):
                pass
            if idx == -1:
                break
            start = idx + sep_len
        return result

    for pair in data.split(separator):
        try:
            parts = pair.split(key_value_sep, 1)  # Split only on first occurrence
            if len(parts) != 2:
                continue
            key, value_str = parts
            result[key] = value_parser(value_str)
        except (ValueError, IndexError):
            continue
    
    return result


def parse_list(
    data: str | bytes | None,
    separator: str = ",",
    max_items: int | None = None
) -> list[str]:
    """
    Parse simple list from Redis string format.
    
    Format: "{item1},{item2},..."
    
    Args:
        data: Redis string value or None
        separator: Separator between items (default: ",")
        max_items: Maximum number of items to parse (None = no limit)
    
    Returns:
        List of items. Empty list only if data is None.
    
    Examples:
        >>> parse_list("a,b,c")
        ['a', 'b', 'c']
        
        >>> parse_list("x,y,z", max_items=2)
        ['x', 'y']
        
        >>> parse_list(None)
        []
    """
    if isinstance(data, bytes):
        data = data.decode("utf-8", errors="ignore")

    if data is None:
        return []
    
    items = data.split(separator)
    if max_items is not None:
        items = items[:max_items]
    
    return items


def parse_key_value_pairs_by_mode(
    data: str | bytes | None,
    mode: str,
    max_items: int | None = None,
) -> dict[str, float]:
    """
    Parse key-value payload using the selected mode.
    - text: parse legacy "a:1,b:2" string payload
    """
    selected = mode.strip().lower()
    if selected not in SUPPORTED_PAYLOAD_MODES:
        raise ValueError(f"unsupported payload mode: {mode}")

    if selected == "text":
        return parse_key_value_pairs(
            data,
            separator=",",
            key_value_sep=":",
            max_items=max_items,
            value_parser=float,
        )

    raise ValueError(f"unsupported payload mode: {mode}")


def parse_list_by_mode(
    data: str | bytes | None,
    mode: str,
    max_items: int | None = None,
) -> list[str]:
    """
    Parse list payload using the selected mode.
    - text: parse legacy "a,b,c" string payload
    """
    selected = mode.strip().lower()
    if selected not in SUPPORTED_PAYLOAD_MODES:
        raise ValueError(f"unsupported payload mode: {mode}")

    if selected == "text":
        return parse_list(data, separator=",", max_items=max_items)

    raise ValueError(f"unsupported payload mode: {mode}")

