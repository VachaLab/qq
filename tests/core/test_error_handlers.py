# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
The error handlers that commands register with CommandRunner, used on real jobs.
"""

import logging

import pytest
from qqjob import job_in_state

from qq_lib.core.command_runner import CommandRunner
from qq_lib.core.config import CFG
from qq_lib.core.error import QQError, QQJobMismatchError
from qq_lib.core.error_handlers import handle_job_mismatch_error, ignore_error


@pytest.fixture
def directories(sim, qq, tmp_path):
    """Directories of two finished jobs."""
    for name in ("a", "b"):
        job_in_state(sim, qq, tmp_path / name, "finished")
    return (tmp_path / "a", tmp_path / "b")


def _run(directories, callback, exception, handler) -> int:
    runner = CommandRunner(
        (),
        directories,
        False,
        None,
        callback,
        logging.getLogger("qq_lib.tests"),
    ).on_exception(exception, handler)
    with pytest.raises(SystemExit) as exit_info:
        runner.run()
    code = exit_info.value.code
    assert isinstance(code, int)
    return code


def test_job_mismatch_stops_the_command(directories, qq_log):
    visited = []

    def callback(informer):
        visited.append(informer.info.input_dir.name)
        raise QQJobMismatchError("Info file does not correspond to the job")

    code = _run(directories, callback, QQJobMismatchError, handle_job_mismatch_error)

    assert code == CFG.exit_codes.default
    assert visited == ["a"]
    assert ("ERROR", "Info file does not correspond to the job.") in [
        (r.levelname, r.getMessage()) for r in qq_log.records
    ]


def test_ignored_errors_do_not_stop_the_command(directories):
    visited = []

    def callback(informer):
        visited.append(informer.info.input_dir.name)
        raise QQError("not interesting")

    code = _run(directories, callback, QQError, ignore_error)

    assert code == 0
    assert visited == ["a", "b"]
