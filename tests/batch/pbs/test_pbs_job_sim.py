# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from pathlib import Path

import pytest

from qq_lib.batch.pbs import PBSJob


@pytest.fixture
def job_dir(tmp_path):
    directory = tmp_path / "job"
    directory.mkdir()
    script = directory / "job.sh"
    script.write_text("#!/bin/bash\nexit 0\n")
    script.chmod(0o755)
    return directory


@pytest.mark.parametrize("input_dir", ["/data/plain/job", "/data/a,b/job"])
def test_pbs_job_reads_input_dir_and_info_file_from_job_variables(
    sim, job_dir, input_dir
):
    variables = f"QQ_INPUT_DIR='{input_dir}',QQ_INFO='{input_dir}/job.qqinfo'"
    sim.run(["qsub", "-q", "cpu", "-v", variables, "job.sh"], cwd=job_dir)

    job = PBSJob("1")

    assert job.get_input_dir() == Path(input_dir)
    assert job.get_info_file() == Path(f"{input_dir}/job.qqinfo")
