"""T0 smoke test: the package is importable from the src layout."""

import pipeline


def test_package_is_importable() -> None:
    assert pipeline.__version__ == "0.1.0"
