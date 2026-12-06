# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Continuous jobs: they submit themselves again until they stop themselves, fail or are
killed, and they can be extended and respawned.
"""

import pytest

pytestmark = pytest.mark.e2e

# runs until it has run three times in total
THREE_RUNS = """\
echo run >> runs.txt
[ $(wc -l < runs.txt) -ge 3 ] && exit "$QQ_NO_RESUBMIT"
exit 0
"""


def _runs(job_dir) -> int:
    return len((job_dir / "runs.txt").read_text().splitlines())


def test_continuous_job_runs_until_it_stops_itself(sim, qq, script, job_dir):
    script(job_dir, THREE_RUNS, "job-type continuous")

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    jobs = sim.jobs()
    assert [job.name for job in jobs] == ["job.sh"] * 3
    assert _runs(job_dir) == 3
    # the runtime files of each run replace those of the previous one
    assert [p.name for p in job_dir.glob("*.qqinfo")] == ["job.qqinfo"]
    assert qq("info", "--brief", cwd=job_dir).states() == {jobs[-1].id: "finished"}


def test_continuous_job_is_extended(sim, qq, script, job_dir):
    script(job_dir, THREE_RUNS, "job-type continuous")
    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    extended = qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    assert extended.exit_code == 0
    # the extension stops itself again after its first run
    assert len(sim.jobs()) == 4
    assert _runs(job_dir) == 4


@pytest.mark.parametrize("killed", [False, True], ids=["failed", "killed"])
def test_continuous_job_stops_when_a_run_does_not_succeed(
    sim, qq, script, job_dir, killed
):
    # the second run fails or waits to be killed, the others go on
    end = "qqsim-barrier job" if killed else "exit 3"
    script(
        job_dir,
        f'echo run >> runs.txt\n[ $(wc -l < runs.txt) = 2 ] && [ ! -f "$QQ_INPUT_DIR/../done" ] && {{ touch "$QQ_INPUT_DIR/../done"; {end}; }}\n'
        + THREE_RUNS.split("\n", 1)[1],
        "job-type continuous",
        "transfer-mode always",
    )
    qq("submit", "job.sh", cwd=job_dir)
    if killed:
        sim.wait_for_barrier("job")
        qq("kill", "-y", cwd=job_dir)
    sim.wait_until_idle()

    assert len(sim.jobs()) == 2
    second = sim.jobs()[-1].id
    state = "killed" if killed else "failed"
    assert qq("info", "--brief", cwd=job_dir).states() == {second: state}

    # a respawned run goes on submitting itself
    sim.open_barrier("job")
    assert qq("respawn", cwd=job_dir).exit_code == 0
    sim.wait_until_idle()

    # the files of a killed run were not transferred, so it does not count
    assert _runs(job_dir) == 3
    assert len(sim.jobs()) == (4 if killed else 3)
    assert list(qq("info", "--brief", cwd=job_dir).states().values()) == ["finished"]


def test_continuous_job_with_a_custom_name_keeps_it(sim, qq, script, job_dir):
    script(job_dir, THREE_RUNS, "job-type continuous")

    qq("submit", "-n", "equil", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    assert [job.name for job in sim.jobs()] == ["equil"] * 3
    assert _runs(job_dir) == 3
    assert [p.name for p in job_dir.glob("*.qqinfo")] == ["equil.qqinfo"]
