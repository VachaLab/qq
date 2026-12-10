# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import pytest

from qq_lib.core.retryer import Retryer


class Flaky:
    """A function that fails a given number of times and then returns its arguments."""

    def __init__(self, failures: int):
        self.failures = failures
        self.calls = 0

    def __call__(self, *args, **kwargs):
        self.calls += 1
        if self.calls <= self.failures:
            raise OSError(f"failure {self.calls}")
        return args, kwargs


def test_function_that_succeeds_is_called_once():
    function = Flaky(failures=0)

    result = Retryer(function, 1, 2, x=5, max_tries=5, wait_seconds=0).run()

    assert result == ((1, 2), {"x": 5})
    assert function.calls == 1


def test_function_is_retried_until_it_succeeds(qq_log):
    function = Flaky(failures=2)

    Retryer(function, max_tries=5, wait_seconds=0.01).run()

    assert function.calls == 3
    warnings = [r.getMessage() for r in qq_log.records if r.levelname == "WARNING"]
    assert len(warnings) == 2
    assert "failure 1" in warnings[0]
    assert "Attempting again in 0.01 seconds" in warnings[0]


def test_last_error_is_raised_after_the_last_try():
    function = Flaky(failures=10)

    with pytest.raises(OSError, match="failure 3"):
        Retryer(function, max_tries=3, wait_seconds=0).run()

    assert function.calls == 3


def test_single_try_raises_the_original_error(qq_log):
    function = Flaky(failures=1)

    with pytest.raises(OSError) as error:
        Retryer(function, max_tries=1, wait_seconds=10).run()

    assert str(error.value) == "failure 1"
    assert function.calls == 1
    assert not [r for r in qq_log.records if r.levelname == "WARNING"]
