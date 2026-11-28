# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Job collections: many jobs submitted at once and managed together through globs and
recursive searches.
"""

import pytest

pytestmark = pytest.mark.e2e

RUNTIME = {"job.qqinfo", "job.qqout", "job.out", "job.err"}


def _runtime(directory) -> set[str]:
    return {p.name for p in directory.iterdir()} & RUNTIME


def test_collection_is_managed_with_globs(sim, qq, script, tmp_path):
    # one job succeeds, one fails, and one keeps running
    for name, body in {
        "job01": "exit 0",
        "job02": "exit 3",
        "job03": "qqsim-barrier job03",
    }.items():
        script(tmp_path / name, body)

    submitted = qq("submit", *(f"job0{i}/job.sh" for i in (1, 2, 3)), cwd=tmp_path)
    # the jobs are submitted in parallel, in any order
    ids = {
        directory: next(iter(qq("info", "--brief", cwd=tmp_path / directory).states()))
        for directory in ("job01", "job02", "job03")
    }
    sim.wait_for_barrier("job03")
    sim.wait_for(ids["job01"], "F")
    sim.wait_for(ids["job02"], "F")

    assert submitted.says("3/3 jobs submitted successfully.")
    assert sorted(submitted.submitted()) == sorted(ids.values())
    assert sorted(
        qq("info", "-d", "job*", "--brief", cwd=tmp_path).states().values()
    ) == [
        "failed",
        "finished",
        "running",
    ]

    # only the running job can be killed
    killed = qq("kill", "-d", "job*", "-y", cwd=tmp_path)
    sim.open_barrier("job03")
    sim.wait_until_idle()
    assert killed.exit_code == 0
    assert list(qq("info", "--brief", cwd=tmp_path / "job03").states().values()) == [
        "killed"
    ]

    # only the failed and the killed job are respawned
    respawned = qq("respawn", "-d", "job*", cwd=tmp_path)
    assert len(respawned.submitted()) == 2
    sim.wait_until_idle()
    states = {
        directory: list(
            qq("info", "--brief", cwd=tmp_path / directory).states().values()
        )
        for directory in ("job01", "job02", "job03")
    }
    assert states == {
        "job01": ["finished"],
        "job02": ["failed"],
        "job03": ["finished"],
    }

    # only the files of the job that failed again are removed
    cleared = qq("clear", "-d", "job*", cwd=tmp_path)
    assert cleared.exit_code == 0
    assert _runtime(tmp_path / "job01") == RUNTIME
    assert _runtime(tmp_path / "job02") == set()
    assert _runtime(tmp_path / "job03") == RUNTIME


def test_collection_is_found_recursively(sim, qq, script, tmp_path):
    for directory in ("membrane/replica1", "membrane/peptide/replica1"):
        script(tmp_path / directory, "exit 3")
    # a directory inside the directory of a job is not searched
    script(tmp_path / "membrane/replica1/nested", "exit 3")
    jobs = [
        qq("submit", "job.sh", cwd=tmp_path / directory).job_id()
        for directory in ("membrane/replica1", "membrane/peptide/replica1")
    ]
    nested = qq("submit", "job.sh", cwd=tmp_path / "membrane/replica1/nested").job_id()
    sim.wait_until_idle()

    found = qq("info", "-r", "--brief", cwd=tmp_path)
    respawned = qq("respawn", "-d", "membrane", "-r", cwd=tmp_path)

    assert set(found.states()) == set(jobs)
    assert nested not in found.states()
    assert len(respawned.submitted()) == 2
