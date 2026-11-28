# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Writing and submitting job scripts: interpreters, qq directives, the shebang, the
environment of a job, and the rule of one job per directory.
"""

import pytest
from qqjob import job_env, write_script

pytestmark = pytest.mark.e2e

BATCH_SYSTEMS = {"pbs": "PBS", "slurm-it4i": "SlurmIT4I", "slurm-lumi": "SlurmLumi"}

PYTHON = """\
import os
print("pi is about", round(4 * sum((-1) ** k / (2 * k + 1) for k in range(1000)), 2))
print("in", os.path.basename(os.getcwd()) != "job")
"""

# a loop job in Python that carries a running total from cycle to cycle
PYTHON_LOOP = """\
import json
import os

current = int(os.environ["QQ_LOOP_CURRENT"])
archive_format = os.environ["QQ_ARCHIVE_FORMAT"]
checkpoint = f"{archive_format % current}.json"
total = json.load(open(checkpoint))["total"] if os.path.exists(checkpoint) else 0
with open(f"{archive_format % (current + 1)}.json", "w") as f:
    json.dump({"total": total + current}, f)
"""


def test_python_script(sim, cluster, qq, job_dir):
    write_script(
        job_dir, PYTHON, *cluster.directives, "interpreter python3", name="calc.py"
    )

    job_id = qq("submit", "calc.py", cwd=job_dir).job_id()
    sim.wait_for(job_id, "F")

    assert qq("info", "--brief", cwd=job_dir).states() == {job_id: "finished"}
    # the script ran in the working directory, not in the input directory
    assert (job_dir / "calc.out").read_text() == "pi is about 3.14\nin True\n"


def test_python_loop_job(sim, cluster, qq, job_dir):
    write_script(job_dir, PYTHON_LOOP, *cluster.directives, name="loop.py")

    qq(
        "submit",
        "loop.py",
        "--interpreter",
        "python3 -u",
        "--job-type",
        "loop",
        "--loop-end",
        "3",
        cwd=job_dir,
    )
    sim.wait_until_idle()

    assert len(sim.jobs()) == 3
    assert (job_dir / "storage" / "job0004.json").read_text() == '{"total": 6}'


def test_script_without_the_shebang(sim, cluster, qq, job_dir):
    write_script(job_dir, "exit 0", *cluster.directives, shebang="#!/bin/bash")

    refused = qq("submit", "job.sh", cwd=job_dir)
    added = qq("shebang", "job.sh", cwd=job_dir)
    job_id = qq("submit", "job.sh", cwd=job_dir).job_id()
    sim.wait_for(job_id, "F")

    assert refused.exit_code == 91
    assert refused.says("has an invalid shebang")
    assert added.exit_code == 0
    assert qq("info", "--brief", cwd=job_dir).states() == {job_id: "finished"}


def test_directives_in_any_spelling(sim, cluster, qq, job_dir):
    script = job_dir / "job.sh"
    job_dir.mkdir()
    directives = "\n".join(f"# qq {d}" for d in cluster.directives)
    script.write_text(
        "#!/usr/bin/env -S qq run\n"
        f"{directives}\n"
        "# QQ job_type loop\n"
        "#qq   loopEnd=5\n"
        "# Qq ArchiveFormat md%02d\n"
        'echo next > "$QQ_ARCHIVE_NEXT.dat"\n'
    )
    script.chmod(0o755)

    # the command line takes precedence over the script
    qq("submit", "job.sh", "--loop-end", "2", cwd=job_dir)
    sim.wait_until_idle()

    assert len(sim.jobs()) == 2
    assert {p.name for p in (job_dir / "storage").iterdir()} >= {"md02.dat", "md03.dat"}


def test_environment_of_a_job(sim, cluster, qq, script, job_dir):
    script(job_dir, "env -0 > env.txt", "job-type loop", "loop-start 2", "loop-end 2")

    job_id = qq("submit", "job.sh", cwd=job_dir, env={"QQ_DEBUG": "1"}).job_id()
    sim.wait_for(job_id, "F")

    env = job_env(job_dir / "env.txt")
    assert env["QQ_ENV_SET"] == "true"
    assert env["QQ_INPUT_DIR"] == str(job_dir)
    assert env["QQ_INFO"] == str(job_dir / "job+0002.qqinfo")
    assert env["QQ_BATCH_SYSTEM"] == BATCH_SYSTEMS[cluster.kind]
    assert env["QQ_NNODES"] == "1"
    assert int(env["QQ_NCPUS"]) >= 1
    # debug mode is turned on in the job (qq sets the variable to 'true')
    assert "QQ_DEBUG" in env
    assert (env["QQ_LOOP_START"], env["QQ_LOOP_CURRENT"], env["QQ_LOOP_END"]) == (
        "2",
        "2",
        "2",
    )
    assert env["QQ_LOOP_NEXT"] == "3"
    assert (env["QQ_ARCHIVE_CURRENT"], env["QQ_ARCHIVE_NEXT"]) == ("job0002", "job0003")
    assert "QQ_NO_RESUBMIT" in env


@pytest.mark.parametrize("outcome", [0, 3])
def test_one_job_per_directory(sim, qq, script, job_dir, outcome):
    script(job_dir, f"exit {outcome}")
    job_id = qq("submit", "job.sh", cwd=job_dir).job_id()
    sim.wait_for(job_id, "F")

    again = qq("submit", "job.sh", cwd=job_dir)
    assert again.exit_code == 91
    assert again.says("Detected qq runtime files in the submission directory")

    # the files of a failed job can be cleared, those of a finished job only by force
    cleared = qq("clear", cwd=job_dir)
    assert cleared.exit_code == 0
    if outcome == 0:
        assert cleared.says("could not be safely cleared")
        qq("clear", "--force", cwd=job_dir)
    second = qq("submit", "job.sh", cwd=job_dir).job_id()
    sim.wait_for(second, "F")
    assert second != job_id


def test_script_submitted_from_another_directory(sim, qq, script, tmp_path):
    script(tmp_path / "job", "pwd > where.txt")

    job_id = qq("submit", "job/job.sh", cwd=tmp_path).job_id()
    sim.wait_for(job_id, "F")

    # the input directory is the directory of the script
    assert (tmp_path / "job" / "job.qqinfo").is_file()
    assert (tmp_path / "job" / "where.txt").is_file()
    assert qq("cd", job_id, cwd=tmp_path).stdout == f"{tmp_path / 'job'}\n"


def test_interpreter_that_is_not_on_the_node(sim, cluster, qq, job_dir):
    write_script(job_dir, "print(1)", *cluster.directives, "interpreter no-such-python")

    job_id = qq("submit", "job.sh", cwd=job_dir).job_id()
    sim.wait_for(job_id, "F")

    assert qq("info", "--brief", cwd=job_dir).states() == {job_id: "failed"}
    assert (
        "Interpreter 'no-such-python' is not available on node"
        in (job_dir / "job.qqout").read_text()
    )
