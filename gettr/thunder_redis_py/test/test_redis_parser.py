"""
Unit tests for Redis parser utilities.
"""

import pytest

from ..utils.redis_parser import (
    parse_key_value_pairs,
    parse_list,
    parse_key_value_pairs_by_mode,
    parse_list_by_mode,
)


class TestParseKeyValuePairs:
    """Tests for parse_key_value_pairs function."""
    
    def test_basic_parsing(self):
        """Test basic key-value pair parsing."""
        data = "a:1.0,b:2.0,c:3.5"
        result = parse_key_value_pairs(data, value_parser=float)
        assert result == {"a": 1.0, "b": 2.0, "c": 3.5}
    
    def test_none_input(self):
        """Test parsing None input."""
        result = parse_key_value_pairs(None, value_parser=float)
        assert result == {}
    
    def test_empty_string(self):
        """Test parsing empty string."""
        result = parse_key_value_pairs("", value_parser=float)
        assert result == {}
    
    def test_max_items(self):
        """Test max_items limit."""
        data = "a:1,b:2,c:3,d:4"
        result = parse_key_value_pairs(data, max_items=2, value_parser=int)
        assert result == {"a": 1, "b": 2}
        assert "c" not in result
        assert "d" not in result

    def test_max_items_counts_raw_entries(self):
        """Test max_items applies to raw entries before invalid filtering."""
        data = "a:1,invalid,b:2,c:3"
        result = parse_key_value_pairs(data, max_items=2, value_parser=int)
        assert result == {"a": 1}
    
    def test_custom_separators(self):
        """Test custom separators."""
        data = "a|1.0;b|2.0"
        result = parse_key_value_pairs(
            data,
            separator=";",
            key_value_sep="|",
            value_parser=float
        )
        assert result == {"a": 1.0, "b": 2.0}
    
    def test_invalid_entries_skipped(self):
        """Test that invalid entries are skipped."""
        data = "a:1.0,invalid,b:2.0,c:,d:3.0"
        result = parse_key_value_pairs(data, value_parser=float)
        assert result == {"a": 1.0, "b": 2.0, "d": 3.0}
        assert "invalid" not in result
        assert "c" not in result
    
    def test_string_values(self):
        """Test parsing with string values (default parser)."""
        data = "key1:value1,key2:value2"
        result = parse_key_value_pairs(data)
        assert result == {"key1": "value1", "key2": "value2"}
    
    def test_int_parser(self):
        """Test parsing with int parser."""
        data = "a:1,b:2,c:3"
        result = parse_key_value_pairs(data, value_parser=int)
        assert result == {"a": 1, "b": 2, "c": 3}
    
    def test_multiple_colons(self):
        """Test handling of multiple colons (should split only on first)."""
        data = "key:value:extra,other:123"
        result = parse_key_value_pairs(data)
        assert result == {"key": "value:extra", "other": "123"}
    
    def test_whitespace_handling(self):
        """Test that whitespace is preserved."""
        data = "a: 1.0 ,b: 2.0"
        result = parse_key_value_pairs(data, value_parser=float)
        # Note: split doesn't strip whitespace, so values will have spaces
        # This is expected behavior - caller should strip if needed
        assert "a" in result
        assert "b" in result

    def test_bytes_input(self):
        """Test parsing bytes input for legacy string format."""
        data = b"a:1.0,b:2.0"
        result = parse_key_value_pairs(data, value_parser=float)
        assert result == {"a": 1.0, "b": 2.0}


class TestParseList:
    """Tests for parse_list function."""
    
    def test_basic_parsing(self):
        """Test basic list parsing."""
        data = "a,b,c"
        result = parse_list(data)
        assert result == ["a", "b", "c"]
    
    def test_none_input(self):
        """Test parsing None input."""
        result = parse_list(None)
        assert result == []
    
    def test_empty_string(self):
        """Test parsing empty string."""
        result = parse_list("")
        assert result == [""]  # split on empty string returns ['']
    
    def test_max_items(self):
        """Test max_items limit."""
        data = "a,b,c,d"
        result = parse_list(data, max_items=2)
        assert result == ["a", "b"]
        assert len(result) == 2
    
    def test_custom_separator(self):
        """Test custom separator."""
        data = "a|b|c"
        result = parse_list(data, separator="|")
        assert result == ["a", "b", "c"]
    
    def test_single_item(self):
        """Test parsing single item."""
        data = "single"
        result = parse_list(data)
        assert result == ["single"]
    
    def test_empty_items(self):
        """Test handling of empty items."""
        data = "a,,b,"
        result = parse_list(data)
        assert result == ["a", "", "b", ""]

    def test_bytes_input(self):
        """Test parsing bytes input for legacy list format."""
        data = b"a,b,c"
        result = parse_list(data)
        assert result == ["a", "b", "c"]


class TestModeSwitchParsers:
    def test_text_mode_for_key_value_pairs(self):
        result = parse_key_value_pairs_by_mode("a:1.0,b:2.0", mode="text", max_items=2)
        assert result == {"a": 1.0, "b": 2.0}

    def test_text_mode_for_list(self):
        result = parse_list_by_mode("a,b,c", mode="text", max_items=2)
        assert result == ["a", "b"]

    def test_invalid_mode_raises(self):
        with pytest.raises(ValueError):
            parse_key_value_pairs_by_mode("a:1", mode="xxx")
        with pytest.raises(ValueError):
            parse_list_by_mode("a,b", mode="xxx")
        with pytest.raises(ValueError):
            parse_key_value_pairs_by_mode("a:1", mode="auto")
        with pytest.raises(ValueError):
            parse_list_by_mode("a,b", mode="auto")


if __name__ == "__main__":
    pytest.main([__file__, "-v"])

