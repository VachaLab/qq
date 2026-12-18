# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
The hosts from which loop and continuous jobs submit their next cycle.

In the simulator, the input machine and the working node are both the machine that
runs the tests, so `input` and `working` cannot be told apart by where the next cycle
was submitted from. Explicit hosts can.
"""

import socket

import pytest

from qq_lib.core.config import CFG

pytestmark = pytest.mark.e2e

# a host of each simulated cluster from which jobs can be submitted
HOSTS = {
    "pbs": "frontend.qqsim",
    "slurm-it4i": "cn2.qqsim",
    "slurm-lumi": "nid002.qqsim",
}

ONE_MORE_RUN = """\
echo run >> runs.txt
[ $(wc -l < runs.txt) -ge 2 ] && exit "$QQ_NO_RESUBMIT"
exit 0
"""


@pytest.mark.parametrize("hosts", [None, "input", "working", "input,working"])
def test_loop_job_is_resubmitted_from_this_machine(sim, qq, script, job_dir, hosts):
    script(job_dir, "", "job-type loop", "loop-end 3")
    options = ["--resubmit-from", hosts] if hosts else []

    qq("submit", "job.sh", *options, cwd=job_dir)
    sim.wait_until_idle()

    assert [job.submit_host for job in sim.jobs()] == [socket.getfqdn()] * 3
    assert list(qq("info", "--brief", cwd=job_dir).states().values()) == ["finished"]


@pytest.mark.parametrize("job_type", ["loop", "continuous"])
def test_job_is_resubmitted_from_the_first_reachable_host(
    sim, cluster, qq, script, job_dir, job_type
):
    host = HOSTS[cluster.kind]
    script(
        job_dir,
        ONE_MORE_RUN,
        f"job-type {job_type}",
        "loop-end 5",
        # the first host does not exist, so the job falls back to the second one
        f"resubmit-from nowhere.qqsim,{host}",
    )

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    assert [job.submit_host for job in sim.jobs()] == [socket.getfqdn(), host]
    assert list(qq("info", "--brief", cwd=job_dir).states().values()) == ["finished"]


def test_job_is_resubmitted_only_once_after_a_submission_timed_out(
    sim, cluster, qq, script, job_dir
):
    host = HOSTS[cluster.kind]
    script(job_dir, "", "job-type loop", "loop-end 2", f"resubmit-from {host}")
    # the first attempt to submit the second cycle does not finish in time, so qq tries again
    sim.hang(cluster.submit_command, CFG.timeouts.submit + 1, match="+0002")

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()
    sim.wait_for_commands()

    assert [job.name for job in sim.jobs()] == ["job+0001.sh", "job+0002.sh"]
    assert list(qq("info", "--brief", cwd=job_dir).states().values()) == ["finished"]


def test_job_that_cannot_be_resubmitted_from_any_host(
    sim, cluster, qq, script, job_dir
):
    host = HOSTS[cluster.kind]
    script(job_dir, "", "job-type loop", "loop-end 3", f"resubmit-from {host}")
    sim.set_host_reachable(host, False)

    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    assert len(sim.jobs()) == 1
    assert list(qq("info", "--brief", cwd=job_dir).states().values()) == ["failed"]

    # once the host is back, the job continues with the cycle it prepared
    sim.set_host_reachable(host, True)
    qq("respawn", "--force-continue", cwd=job_dir)
    sim.wait_until_idle()

    assert [job.name for job in sim.jobs()] == [
        "job+0001.sh",
        "job+0002.sh",
        "job+0003.sh",
    ]
