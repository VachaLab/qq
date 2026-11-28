# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Jobs that depend on other jobs: they are held until the dependency is decided, and
then run or never run.
"""

import pytest

pytestmark = pytest.mark.e2e

# dependency types and the outcomes of the first job that let the second one run
DEPENDENCIES = {
    "after": {0, 3},
    "afterok": {0},
    "afternotok": {3},
    "afterany": {0, 3},
}


@pytest.mark.parametrize("outcome", [0, 3])
@pytest.mark.parametrize("dependency", DEPENDENCIES)
def test_dependent_job(sim, cluster, qq, script, tmp_path, dependency, outcome):
    script(tmp_path / "first", f"qqsim-barrier first\nexit {outcome}")
    script(tmp_path / "second", "touch ran")
    first = qq("submit", "job.sh", cwd=tmp_path / "first").job_id()
    sim.wait_for_barrier("first")

    second = qq(
        "submit", "job.sh", "--depend", f"{dependency}={first}", cwd=tmp_path / "second"
    ).job_id()

    if dependency == "after":
        # the first job has started, so the second one can run
        sim.wait_for(second, "F")
    else:
        assert qq("info", "--brief", cwd=tmp_path / "second").states() == {
            second: "held"
        }
    sim.open_barrier("first")
    sim.wait_for(first, "F")

    if outcome in DEPENDENCIES[dependency]:
        sim.wait_for(second, "F")
        assert (tmp_path / "second" / "ran").exists()
        return

    assert not (tmp_path / "second" / "ran").exists()
    if cluster.is_pbs:
        # PBS deletes a job whose dependency can never be satisfied (see BUG-013)
        sim.wait_for(second, "F")
        assert not sim.job(second).script_started
        return
    # Slurm keeps the job waiting until the user kills it
    assert qq("info", "--brief", cwd=tmp_path / "second").states() == {second: "held"}
    assert qq("kill", "-y", cwd=tmp_path / "second").exit_code == 0
    assert qq("info", "--brief", cwd=tmp_path / "second").states() == {second: "killed"}


def test_job_depends_on_several_jobs(sim, qq, script, tmp_path):
    for name in ("a", "b", "c"):
        script(tmp_path / name, f"qqsim-barrier {name}")
    a, b, c = (qq("submit", "job.sh", cwd=tmp_path / n).job_id() for n in "abc")
    script(tmp_path / "last", "touch ran", f"depend after={a},afterok={b}:{c}")
    sim.wait_for_barrier("a")

    last = qq("submit", "job.sh", cwd=tmp_path / "last").job_id()

    sim.open_barrier("a")
    sim.open_barrier("b")
    sim.wait_for(b, "F")
    # one of the jobs it waits for to succeed is still running
    assert qq("info", "--brief", cwd=tmp_path / "last").states() == {last: "held"}

    sim.open_barrier("c")
    sim.wait_for(last, "F")

    assert (tmp_path / "last" / "ran").exists()
