# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Jobs that end because of the batch system or the cluster: an exceeded walltime, a node
that goes down, a batch server that does not respond, and a loop job whose next cycle
cannot be submitted.
"""

import pytest
from qqjob import work_dir

pytestmark = pytest.mark.e2e


def test_job_that_exceeds_its_walltime(sim, qq, script, job_dir):
    script(job_dir, "echo partial > result.txt\nqqsim-barrier job", "walltime 1h")
    job_id = qq("submit", "job.sh", cwd=job_dir).job_id()
    sim.wait_for_barrier("job")

    sim.expire_walltime(job_id)
    sim.wait_for(job_id, "F")

    assert qq("info", "--brief", cwd=job_dir).states() == {job_id: "killed"}
    # the results stay in the working directory
    assert not (job_dir / "result.txt").exists()
    assert (work_dir(job_dir) / "result.txt").is_file()
    sim.open_barrier("job")
    second = qq("respawn", cwd=job_dir).job_id()
    sim.wait_for(second, "F")
    assert qq("info", "--brief", cwd=job_dir).states() == {second: "finished"}


def test_job_whose_node_goes_down(sim, qq, script, job_dir):
    script(job_dir, "echo partial > result.txt\nqqsim-barrier job")
    job_id = qq("submit", "job.sh", cwd=job_dir).job_id()
    sim.wait_for_barrier("job")

    sim.set_node_state(sim.job(job_id).nodes[0], "down", kill_jobs=True)
    sim.wait_for(job_id, "F")

    # qq run was killed with the job, so qq and the batch system disagree
    assert qq("info", "--brief", cwd=job_dir).states() == {
        job_id: "in an inconsistent state"
    }
    refused = qq("respawn", cwd=job_dir)
    assert refused.exit_code == 91
    assert refused.says("Job cannot be respawned. Job is in an inconsistent state")

    # the partial results can be fetched and the job submitted again
    assert qq("sync", cwd=job_dir).exit_code == 0
    assert (job_dir / "result.txt").read_text() == "partial\n"
    assert qq("wipe", "-y", cwd=job_dir).exit_code == 0
    assert qq("clear", cwd=job_dir).exit_code == 0
    sim.set_node_state(sim.job(job_id).nodes[0], "free")
    sim.open_barrier("job")
    second = qq("submit", "job.sh", cwd=job_dir).job_id()
    sim.wait_for(second, "F")
    assert qq("info", "--brief", cwd=job_dir).states() == {second: "finished"}


def test_batch_server_that_does_not_respond(sim, qq, script, job_dir):
    script(job_dir, "qqsim-barrier job")
    job_id = qq("submit", "job.sh", cwd=job_dir).job_id()
    sim.wait_for_barrier("job")
    server = sim.job(job_id).server

    sim.set_server_reachable(server, False)
    unreachable = qq("info", "--brief", cwd=job_dir)
    sim.set_server_reachable(server, True)

    assert unreachable.states() == {job_id: "unknown"}
    assert qq("info", "--brief", cwd=job_dir).states() == {job_id: "running"}
    sim.open_barrier("job")


def test_loop_job_whose_next_cycle_cannot_be_submitted(
    sim, cluster, qq, script, job_dir
):
    script(
        job_dir,
        'echo "$QQ_LOOP_CURRENT" > "$QQ_ARCHIVE_NEXT.dat"',
        "job-type loop",
        "loop-end 3",
    )
    sim.pause("start")
    qq("submit", "job.sh", cwd=job_dir)
    sim.fail(cluster.submit_command, times=100)
    sim.resume("start")
    sim.wait_until_idle()
    sim.clear_failures(cluster.submit_command)

    info = qq("info", "--brief", cwd=job_dir)
    assert list(info.states().values()) == ["failed"]
    # the cycle itself finished and archived its files
    assert (job_dir / "storage" / "job0002.dat").is_file()

    respawned = qq("respawn", "--force-continue", cwd=job_dir)
    sim.wait_until_idle()

    assert respawned.exit_code == 0
    assert [job.name for job in sim.jobs()] == [
        "job+0001.sh",
        "job+0002.sh",
        "job+0003.sh",
    ]
    assert list(qq("info", "--brief", cwd=job_dir).states().values()) == ["finished"]
