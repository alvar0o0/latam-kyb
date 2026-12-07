import pytest

from kyb import fetch


@pytest.fixture
def offline(monkeypatch):
    """Run connectors purely from the data/raw cache: any network access fails the test."""

    def boom(*a, **k):
        raise AssertionError("network access attempted in an offline test")

    monkeypatch.setattr(fetch, "_still_fresh", lambda url, meta: True)
    monkeypatch.setattr(fetch, "client", boom)
    fetch.reset_meter(fetch.SAMPLE_BUDGET_BYTES)
    yield
    fetch.reset_meter(fetch.SAMPLE_BUDGET_BYTES)
