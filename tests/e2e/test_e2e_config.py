# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Defaults set in the qq configuration file. The file is only given to qq submit, as on
the input machine: the jobs themselves run with the configuration of the tests.
"""

import os
import socket
from pathlib import Path

import pytest
from qqjob import work_dir

pytestmark = pytest.mark.e2e

HOSTS = {
    "pbs": "frontend.qqsim",
    "slurm-it4i": "cn2.qqsim",
    "slurm-lumi": "nid002.qqsim",
}


def _config(tmp_path, transfer: str, archive: str, resubmit: str) -> dict[str, str]:
    """A configuration with the given defaults, as the environment for qq submit."""
    base = Path(os.environ["QQ_CONFIG"]).read_text()
    path = tmp_path / "qq_config.toml"
    path.write_text(
        base.replace(
            "[resubmitter]\n", f'[resubmitter]\ndefault_resubmit_hosts = "{resubmit}"\n'
        )
        + "\n[transfer_files_options]\n"
        + f'default_transfer_mode = "{transfer}"\n'
        + f'default_archive_mode = "{archive}"\n'
    )
    return {"QQ_CONFIG": str(path)}


def test_defaults_from_the_configuration(sim, cluster, qq, script, tmp_path):
    job_dir = tmp_path / "job"
    host = HOSTS[cluster.kind]
    env = _config(tmp_path, "always", "always", f"nowhere.qqsim,{host}")
    # cycle 1 succeeds, cycle 2 fails
    script(
        job_dir,
        'echo "$QQ_LOOP_CURRENT" > "$QQ_ARCHIVE_NEXT.dat"\n'
        'echo "$QQ_LOOP_CURRENT" > "out$QQ_LOOP_CURRENT.txt"\n'
        '[ "$QQ_LOOP_CURRENT" = 2 ] && exit 3\nexit 0',
        "job-type loop",
        "loop-end 3",
    )

    qq("submit", "job.sh", cwd=job_dir, env=env)
    sim.wait_until_idle()

    # the next cycle was submitted from the host of the configuration
    assert [job.submit_host for job in sim.jobs()] == [socket.getfqdn(), host]
    # the failed cycle was archived and transferred, as the configuration says
    assert (job_dir / "storage" / "job0003.dat").is_file()
    assert (job_dir / "out2.txt").read_text() == "2\n"
    assert not work_dir(job_dir, "job+0002").exists()


def test_options_take_precedence_over_the_configuration(sim, qq, script, tmp_path):
    job_dir = tmp_path / "job"
    env = _config(tmp_path, "always", "success", "input")
    script(job_dir, "echo result > result.txt\nexit 3")

    job_id = qq(
        "submit", "job.sh", "--transfer-mode", "never", cwd=job_dir, env=env
    ).job_id()
    sim.wait_for(job_id, "F")

    assert not (job_dir / "result.txt").exists()
    assert work_dir(job_dir).is_dir()
