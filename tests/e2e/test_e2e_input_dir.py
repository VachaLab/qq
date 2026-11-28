# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Jobs that run in their input directory: nothing is transferred, whatever the transfer
mode or the file selections, and the commands that work on the working directory know
that it is the input directory.
"""

import pytest

pytestmark = pytest.mark.e2e


@pytest.mark.parametrize("outcome", [0, 3, None])
@pytest.mark.parametrize("mode", ["success", "always", "never"])
def test_job_in_the_input_directory(sim, qq, script, job_dir, mode, outcome):
    job_dir.mkdir()
    (job_dir / "excluded.txt").write_text("input\n")
    end = "qqsim-barrier job" if outcome is None else f"exit {outcome}"
    # the job sees the excluded file, because it runs where the file is
    script(job_dir, f"cat excluded.txt > seen.txt\necho result > result.txt\n{end}")
    job_id = qq(
        "submit",
        "job.sh",
        "--work-dir",
        "input_dir",
        "--transfer-mode",
        mode,
        "--exclude",
        "excluded.txt",
        cwd=job_dir,
    ).job_id()
    if outcome is None:
        sim.wait_for_barrier("job")
        qq("kill", "-y", cwd=job_dir)
    sim.wait_for(job_id, "F")

    state = {0: "finished", None: "killed"}.get(outcome, "failed")
    assert qq("info", "--brief", cwd=job_dir).states() == {job_id: state}
    assert (job_dir / "result.txt").read_text() == "result\n"
    assert (job_dir / "seen.txt").read_text() == "input\n"

    synced = qq("sync", cwd=job_dir)
    assert synced.exit_code == 91
    assert synced.says("implicitly synchronized")

    # the input directory is never deleted, not even by force
    for option in ("-y", "--force"):
        wiped = qq("wipe", option, cwd=job_dir)
        assert wiped.exit_code == 91
        assert wiped.says("Cannot delete the input directory")
    assert (job_dir / "job.sh").is_file()

    gone = qq("go", cwd=job_dir)
    assert gone.exit_code == 0
    assert gone.says("You are already in the working directory.")


def test_failed_job_in_the_input_directory_is_respawned(sim, qq, script, job_dir):
    script(
        job_dir,
        "echo run >> runs.txt\n[ $(wc -l < runs.txt) -ge 2 ] || exit 1",
        "work-dir input_dir",
    )
    first = qq("submit", "job.sh", cwd=job_dir).job_id()
    sim.wait_for(first, "F")

    second = qq("respawn", cwd=job_dir).job_id()
    sim.wait_for(second, "F")

    assert qq("info", "--brief", cwd=job_dir).states() == {second: "finished"}
    # the files the failed job wrote into the input directory are kept
    assert (job_dir / "runs.txt").read_text() == "run\nrun\n"
