import sys
from pathlib import Path
from decimal import Decimal

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from main import (
    format_decimal,
    generate_nested_sweep_positions,
    generate_sweep_positions,
    frequency_to_hz,
    normalize_step,
    to_decimal,
)


def test_generate_sweep_positions_forward() -> None:
    positions = generate_sweep_positions(Decimal("0"), Decimal("10"), Decimal("2"))
    assert positions == [Decimal("0"), Decimal("2"), Decimal("4"), Decimal("6"), Decimal("8"), Decimal("10")]


def test_generate_sweep_positions_reverse_autofix() -> None:
    positions = generate_sweep_positions(Decimal("10"), Decimal("0"), Decimal("2"))
    assert positions == [Decimal("10"), Decimal("8"), Decimal("6"), Decimal("4"), Decimal("2"), Decimal("0")]


def test_generate_nested_sweep_positions_two_fold() -> None:
    pairs = generate_nested_sweep_positions(
        Decimal("0"), Decimal("1"), Decimal("1"),
        Decimal("1"), Decimal("3"), Decimal("1"),
    )
    assert pairs == [
        (Decimal("0"), Decimal("1")),
        (Decimal("0"), Decimal("2")),
        (Decimal("0"), Decimal("3")),
        (Decimal("1"), Decimal("1")),
        (Decimal("1"), Decimal("2")),
        (Decimal("1"), Decimal("3")),
    ]


def test_generate_nested_sweep_positions_reverse_inner() -> None:
    pairs = generate_nested_sweep_positions(
        Decimal("0"), Decimal("1"), Decimal("1"),
        Decimal("3"), Decimal("1"), Decimal("1"),
    )
    assert pairs == [
        (Decimal("0"), Decimal("3")),
        (Decimal("0"), Decimal("2")),
        (Decimal("0"), Decimal("1")),
        (Decimal("1"), Decimal("3")),
        (Decimal("1"), Decimal("2")),
        (Decimal("1"), Decimal("1")),
    ]


def test_normalize_step_and_formatting() -> None:
    assert normalize_step(Decimal("0"), Decimal("5"), Decimal("-1")) == Decimal("1")
    assert normalize_step(Decimal("5"), Decimal("0"), Decimal("1")) == Decimal("-1")
    assert format_decimal(Decimal("10.0")) == "10"
    assert format_decimal(Decimal("10.500")) == "10.5"
    assert to_decimal("3.25") == Decimal("3.25")


def test_step_zero_rejected() -> None:
    try:
        normalize_step(Decimal("0"), Decimal("1"), Decimal("0"))
        raise AssertionError("step=0 should fail")
    except ValueError:
        pass


def test_frequency_to_hz() -> None:
    assert frequency_to_hz("1", "MHz") == 1_000_000.0
    assert frequency_to_hz(Decimal("2.5"), "kHz") == 2_500.0


def main() -> None:
    tests = [
        test_generate_sweep_positions_forward,
        test_generate_sweep_positions_reverse_autofix,
        test_generate_nested_sweep_positions_two_fold,
        test_generate_nested_sweep_positions_reverse_inner,
        test_normalize_step_and_formatting,
        test_step_zero_rejected,
        test_frequency_to_hz,
    ]
    for t in tests:
        t()
    print(f"OK: {len(tests)} tests passed")


if __name__ == "__main__":
    main()

