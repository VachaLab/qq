# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import pytest
from qqjob import job_in_state, submitted_id, write_script
from qqsim import default_pbs_cluster, default_slurm_cluster

from qq_lib.core.config import CFG


@pytest.fixture
def qqsim_cluster(request):
    return getattr(request, "param", None) or default_pbs_cluster()


@pytest.mark.parametrize("state", ["queued", "finished"])
def test_input_directory_of_a_job_is_printed(sim, qq, tmp_path, state):
    job_dir = tmp_path / "job"
    job_id = job_in_state(sim, qq, job_dir, state)

    result = qq("cd", job_id, cwd=tmp_path)

    assert result.exit_code == 0
    assert result.stdout == f"{job_dir}\n"


def test_directory_of_a_job_not_submitted_by_qq(sim, qq, tmp_path):
    (tmp_path / "plain.sh").write_text("#!/bin/bash\n")
    sim.pause("start")
    job_id = sim.command("qsub", ["-q", "cpu", "plain.sh"], tmp_path).stdout.strip()

    result = qq("cd", job_id, cwd=tmp_path.parent)

    assert result.stdout == f"{tmp_path}\n"


@pytest.mark.parametrize("qqsim_cluster", [default_slurm_cluster()], indirect=True)
def test_input_directory_of_a_slurm_job(sim, qq, tmp_path):
    job_dir = tmp_path / "job"
    write_script(job_dir, "", "queue qcpu", "account proj-1", "ncpus 1")
    sim.pause("start")
    job_id = submitted_id(qq("submit", "job.sh", cwd=job_dir))

    assert qq("cd", job_id, cwd=tmp_path).stdout == f"{job_dir}\n"


@pytest.mark.usefixtures("sim")
def test_unknown_job(qq, tmp_path):
    result = qq("cd", "99.pbs1.qqsim", cwd=tmp_path)

    assert result.exit_code == CFG.exit_codes.default
    assert result.stdout == ""
    assert result.logged("Job '99.pbs1.qqsim' does not exist", "ERROR")
