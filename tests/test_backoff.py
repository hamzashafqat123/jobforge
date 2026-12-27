import pytest

from jobforge import Backoff


@pytest.mark.parametrize(("failures", "ceiling"), [(1, 2), (2, 4), (3, 8), (4, 10), (5000, 10)])
def test_delay_doubles_up_to_the_cap_with_jitter(failures: int, ceiling: float) -> None:
    delays = [Backoff(base=2, cap=10).delay(failures) for _ in range(200)]
    assert all(ceiling / 2 <= d <= ceiling for d in delays)
    assert len(set(delays)) > 100


def test_rejects_nonsense() -> None:
    with pytest.raises(ValueError, match="base"):
        Backoff(base=0)
    with pytest.raises(ValueError, match="cap"):
        Backoff(base=5, cap=1)
