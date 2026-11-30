import pytest

from pipeline.steps.transform.operators import (
    CellError,
    apply_transform,
    is_empty,
    matches,
    to_number,
    to_text,
)


class TestIsEmpty:
    @pytest.mark.parametrize("cell", [None, "", "   ", "\t\n", [], {}])
    def test_empty(self, cell) -> None:
        assert is_empty(cell)

    @pytest.mark.parametrize("cell", ["a", " a ", 0, 0.0, False, [0], {"k": 1}, "0"])
    def test_not_empty(self, cell) -> None:
        assert not is_empty(cell)


class TestToNumber:
    @pytest.mark.parametrize(
        ("cell", "expected"),
        [("42", 42.0), (" 3.5 ", 3.5), ("-1e3", -1000.0), (7, 7.0), (2.5, 2.5)],
    )
    def test_valid(self, cell, expected) -> None:
        assert to_number(cell) == expected

    @pytest.mark.parametrize("cell", ["abc", "12abc", "1,5", "nan", "inf", "-inf", True, [1], {}])
    def test_invalid(self, cell) -> None:
        with pytest.raises(CellError):
            to_number(cell)


class TestToText:
    @pytest.mark.parametrize(
        ("cell", "expected"),
        [("x", "x"), (None, ""), (True, "true"), (False, "false"), (5, "5"), (1.5, "1.5")],
    )
    def test_scalars(self, cell, expected) -> None:
        assert to_text(cell) == expected

    def test_containers_become_json(self) -> None:
        assert to_text({"a": [1, "ü"]}) == '{"a": [1, "ü"]}'


class TestNumericComparisons:
    @pytest.mark.parametrize(
        ("op", "cell", "value", "expected"),
        [
            ("eq", "30", 30, True),
            ("eq", "30.0", 30, True),
            ("eq", 30, 30.0, True),
            ("ne", "30", 30, False),
            ("gt", "31", 30, True),
            ("gt", "30", 30, False),
            ("gte", "30", 30, True),
            ("lt", "29.9", 30, True),
            ("lte", "30", 30, True),
            ("lte", "30.1", 30, False),
            ("gt", "10", 9, True),  # numeric, not lexicographic ("10" < "9" as text)
            ("gt", 10, 9, True),
        ],
    )
    def test_numbers(self, op, cell, value, expected) -> None:
        assert matches(op, cell, value) is expected

    @pytest.mark.parametrize("op", ["eq", "ne", "gt", "gte", "lt", "lte"])
    def test_non_numeric_cell_is_a_data_error(self, op) -> None:
        with pytest.raises(CellError, match="'abc'"):
            matches(op, "abc", 5)

    def test_boolean_cell_is_not_a_number(self) -> None:
        with pytest.raises(CellError):
            matches("eq", True, 1)


class TestTextComparisons:
    def test_equality_is_exact_and_case_sensitive(self) -> None:
        assert matches("eq", "Bob", "Bob")
        assert not matches("eq", "bob", "Bob")
        assert not matches("eq", " Bob", "Bob")
        assert matches("ne", "bob", "Bob")

    def test_ordering_is_lexicographic(self) -> None:
        assert matches("lt", "apple", "banana")
        assert matches("gte", "b", "b")
        assert matches("gt", "10", "9") is False  # text comparison when the value is a string

    def test_json_number_cell_compared_with_a_string_value(self) -> None:
        assert matches("eq", 30, "30")

    def test_contains_is_a_case_sensitive_substring_test(self) -> None:
        assert matches("contains", "hello world", "lo wo")
        assert not matches("contains", "hello", "HELLO")
        assert matches("contains", 12345, "234")


class TestIn:
    def test_strings(self) -> None:
        assert matches("in", "IL", ["IL", "US"])
        assert not matches("in", "FR", ["IL", "US"])

    def test_numbers_compare_numerically(self) -> None:
        assert matches("in", "18.0", [18, 21])
        assert not matches("in", "19", [18, 21])

    def test_non_numeric_cell_against_numbers_is_a_data_error(self) -> None:
        with pytest.raises(CellError):
            matches("in", "abc", [1, 2])


class TestEmptyCells:
    @pytest.mark.parametrize("cell", ["", "  ", None])
    @pytest.mark.parametrize("op", ["eq", "gt", "gte", "lt", "lte", "contains"])
    def test_empty_cell_never_matches_a_comparison(self, op, cell) -> None:
        value = "x" if op == "contains" else 5
        assert matches(op, cell, value) is False

    def test_empty_cell_does_not_raise_for_numeric_comparison(self) -> None:
        assert matches("gt", "", 5) is False

    def test_empty_cell_is_not_equal_to_anything(self) -> None:
        assert matches("ne", "", 5) is True
        assert matches("ne", None, "x") is True

    def test_in_never_matches_an_empty_cell(self) -> None:
        assert matches("in", "", ["", "a"]) is False

    def test_is_empty_and_not_empty(self) -> None:
        assert matches("is_empty", "  ", None)
        assert matches("is_empty", None, None)
        assert not matches("is_empty", "x", None)
        assert matches("not_empty", "x", None)
        assert not matches("not_empty", "", None)
        assert matches("not_empty", 0, None)  # zero is a value


class TestApplyTransform:
    def test_upper_lower_trim(self) -> None:
        assert apply_transform("upper", "Bob ü") == "BOB Ü"
        assert apply_transform("lower", "BoB") == "bob"
        assert apply_transform("trim", "  x y \t") == "x y"

    @pytest.mark.parametrize("cell", [None, 5, 2.5, True, [" a "], {"k": " v "}])
    def test_non_strings_are_untouched(self, cell) -> None:
        assert apply_transform("upper", cell) == cell
        assert apply_transform("trim", cell) == cell
