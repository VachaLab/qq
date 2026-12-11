# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import socket
import subprocess
import sys
from pathlib import Path

import pytest
from qqjob import files, info, job_env, submitted_id, submitted_ids, write_script
from qqsim import default_pbs_cluster, default_slurm_cluster

from qq_lib.batch.pbs import PBS
from qq_lib.core.config import CFG
from qq_lib.properties.depend import Depend, DependType
from qq_lib.properties.interpreter import Interpreter
from qq_lib.properties.job_type import JobType
from qq_lib.properties.path_pattern import PathPattern
from qq_lib.properties.size import Size
from qq_lib.properties.states import NaiveState
from qq_lib.properties.transfer_mode import Success

GB = 1024**2


@pytest.fixture
def qqsim_cluster(request):
    """The default PBS cluster, or the Slurm cluster of the kind given as an indirect parameter."""
    if kind := getattr(request, "param", None):
        return default_slurm_cluster(kind)
    return default_pbs_cluster()


@pytest.fixture
def job_dir(tmp_path):
    return tmp_path / "job"


def test_job_is_submitted_with_resources_from_the_script(sim, qq, job_dir):
    write_script(job_dir, "", "queue cpu", "ncpus 4", "mem 2gb", "walltime 2h")
    sim.pause("start")

    result = qq("submit", "job.sh", cwd=job_dir)

    assert result.exit_code == 0
    job = sim.job(submitted_id(result))
    assert job.queue == "cpu"
    assert job.chunks == [
        {"ncpus": 4, "mpiprocs": 4, "mem": 2 * GB, "scratch_local": 4 * GB}
    ]
    assert job.walltime == 2 * 3600
    assert job.name == "job.sh"


def test_info_file_describes_the_queued_job(sim, qq, job_dir):
    write_script(job_dir, "", "ncpus 2", "mem 1gb")
    sim.pause("start")

    result = qq("submit", "-q", "cpu", "job.sh", cwd=job_dir)

    job_info = info(job_dir).info
    assert job_info.job_id == submitted_id(result)
    assert job_info.job_state == NaiveState.QUEUED
    assert job_info.batch_system is PBS
    assert job_info.job_name == "job.sh"
    assert job_info.script_name == "job.sh"
    assert job_info.job_type == JobType.STANDARD
    assert job_info.queue == "cpu"
    assert job_info.input_dir == job_dir
    assert job_info.input_machine == socket.getfqdn()
    assert job_info.resources.ncpus == 2
    assert job_info.resources.mem == Size.from_string("1gb")
    assert job_info.transfer_mode == [Success()]
    assert job_info.loop_info is None
    assert (job_info.stdout_file, job_info.stderr_file) == ("job.out", "job.err")


def test_job_gets_the_documented_environment_variables(sim, qq, job_dir):
    write_script(job_dir, "env -0 > env.txt", "ncpus 3", "mem 1gb", "walltime 90m")

    job_id = submitted_id(qq("submit", "-q", "cpu", "job.sh", cwd=job_dir))
    sim.wait_for(job_id, "F")

    env = job_env(job_dir / "env.txt")
    assert env["QQ_ENV_SET"] == "true"
    assert env["QQ_INPUT_MACHINE"] == socket.getfqdn()
    assert env["QQ_INPUT_DIR"] == str(job_dir)
    assert env["QQ_INFO"] == str(job_dir / "job.qqinfo")
    assert env["QQ_BATCH_SYSTEM"] == "PBS"
    assert (env["QQ_NNODES"], env["QQ_NCPUS"], env["QQ_NGPUS"]) == ("1", "3", "0")
    assert float(env["QQ_WALLTIME"]) == 1.5
    # only for loop and continuous jobs
    assert "QQ_NO_RESUBMIT" not in env
    assert "QQ_LOOP_CURRENT" not in env


def test_resources_per_node_are_reported_for_the_whole_job(sim, qq, job_dir):
    write_script(job_dir, "env -0 > env.txt")

    job_id = submitted_id(
        qq(
            "submit",
            "-q",
            "gpu",
            "--nnodes",
            "1",
            "--ncpus-per-node",
            "2",
            "--ngpus-per-node",
            "1",
            "--mem",
            "1gb",
            "job.sh",
            cwd=job_dir,
        )
    )
    sim.wait_for(job_id, "F")

    env = job_env(job_dir / "env.txt")
    assert (env["QQ_NNODES"], env["QQ_NCPUS"], env["QQ_NGPUS"]) == ("1", "2", "1")


def test_debug_mode_is_passed_to_the_job(sim, qq, job_dir, monkeypatch):
    write_script(job_dir, "env -0 > env.txt", "ncpus 1")
    monkeypatch.setenv("QQ_DEBUG", "1")

    job_id = submitted_id(qq("submit", "-q", "cpu", "job.sh", cwd=job_dir))
    sim.wait_for(job_id, "F")

    assert job_env(job_dir / "env.txt")["QQ_DEBUG"] == "true"


def test_command_line_takes_precedence_over_the_script(sim, qq, job_dir):
    write_script(job_dir, "", "queue gpu", "ncpus 4", "mem 2gb")
    sim.pause("start")

    result = qq("submit", "-q", "cpu", "--ncpus", "2", "job.sh", cwd=job_dir)

    job = sim.job(submitted_id(result))
    assert job.queue == "cpu"
    assert (job.ncpus, job.mem_kb) == (2, 2 * GB)


@pytest.mark.parametrize(
    "directive",
    [
        "# qq ncpus 3",
        "# qq ncpus=3",
        "#qq ncpus 3",
        "# QQ ncpus = 3",
        "#   Qq   ncpus   3   # three cores",
    ],
)
def test_directive_formats(sim, qq, job_dir, directive):
    job_dir.mkdir()
    (job_dir / "job.sh").write_text(f"#!/usr/bin/env -S qq run\n{directive}\n")
    sim.pause("start")

    result = qq("submit", "-q", "cpu", "job.sh", cwd=job_dir)

    assert sim.job(submitted_id(result)).ncpus == 3


@pytest.mark.parametrize(
    "option", ["work-dir", "workdir", "work_dir", "workDir", "WorkDir"]
)
def test_option_names_in_any_case_style(sim, qq, job_dir, option):
    write_script(job_dir, "", f"{option} scratch_ssd", "ncpus 1", "worksize 1gb")
    sim.pause("start")

    result = qq("submit", "-q", "cpu", "job.sh", cwd=job_dir)

    assert sim.job(submitted_id(result)).chunks[0].get("scratch_ssd") == GB


def test_directives_end_at_the_first_command(sim, qq, job_dir):
    job_dir.mkdir()
    (job_dir / "job.sh").write_text(
        "#!/usr/bin/env -S qq run\n"
        "# qq queue cpu\n"
        "\n"
        "# a comment between directives\n"
        "# qq ncpus 3\n"
        "echo start\n"
        "# qq ncpus 5\n"
    )
    sim.pause("start")

    result = qq("submit", "job.sh", cwd=job_dir)

    assert sim.job(submitted_id(result)).ncpus == 3


def test_repeated_directive_uses_the_last_value(sim, qq, job_dir):
    write_script(job_dir, "", "ncpus 2", "ncpus 3")
    sim.pause("start")

    result = qq("submit", "-q", "cpu", "job.sh", cwd=job_dir)

    assert sim.job(submitted_id(result)).ncpus == 3
    assert result.logged("Option 'ncpus' is specified multiple times", "WARNING")


def test_repeated_directive_overridden_on_the_command_line_is_not_reported(
    sim, qq, job_dir
):
    write_script(job_dir, "", "ncpus 2", "ncpus 3", "walltime 1h", "walltime 2h")
    sim.pause("start")

    result = qq("submit", "-q", "cpu", "--ncpus", "4", "job.sh", cwd=job_dir)

    assert sim.job(submitted_id(result)).ncpus == 4
    assert not result.logged("Option 'ncpus' is specified multiple times")
    # overriding one option does not hide the warning about another
    assert result.logged("Option 'walltime' is specified multiple times", "WARNING")


@pytest.mark.parametrize(
    ("directives", "args"),
    [
        (["mem 1gb", "mem 2gb"], ["--mem-per-cpu", "1gb"]),
        (["mem-per-cpu 1gb", "mem-per-cpu 2gb"], ["--mem", "4gb"]),
        (["ncpus-per-node 2", "ncpus-per-node 4"], ["--ncpus", "8"]),
        (["workdir scratch_local", "work-dir input_dir"], ["--work-dir", "input_dir"]),
        (["exclude a.txt", "exclude b.txt"], ["--exclude", "c.txt"]),
        (["ngpus 1", "ngpus 2"], ["--ngpus", "0"]),
    ],
    ids=[
        "coupled-resource",
        "coupled-resource-reversed",
        "coupled-cpus",
        "alternative-spelling",
        "pattern-list",
        "zero-value",
    ],
)
def test_repeated_directive_overridden_by_a_related_option_is_not_reported(
    sim, qq, job_dir, directives, args
):
    write_script(job_dir, "", *directives)
    sim.pause("start")

    result = qq("submit", "-q", "cpu", *args, "job.sh", cwd=job_dir)

    assert result.exit_code == 0
    assert not result.logged("is specified multiple times")


def test_repeated_directive_with_an_empty_command_line_value_is_reported(
    sim, qq, job_dir
):
    # an empty value on the command line does not override the script
    write_script(job_dir, "", "exclude a.txt", "exclude b.txt")
    sim.pause("start")

    result = qq("submit", "-q", "cpu", "--exclude", "", "job.sh", cwd=job_dir)

    assert result.exit_code == 0
    assert result.logged("Option 'exclude' is specified multiple times", "WARNING")


@pytest.mark.parametrize(
    ("directive", "message"),
    [
        ("ncpu 3", "Unknown qq submit option 'ncpu'"),
        ("q cpu", "Unknown qq submit option 'q'"),
        ("ncpus", "Invalid qq submit option line"),
    ],
)
def test_invalid_directives_are_refused(sim, qq, job_dir, directive, message):
    write_script(job_dir, "", directive)

    result = qq("submit", "-q", "cpu", "job.sh", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged(message, "ERROR")
    assert sim.jobs() == []
    assert files(job_dir) == {"job.sh"}


def test_numeric_file_names_in_directives_are_kept(sim, qq, job_dir):
    write_script(job_dir, "", "exclude 007")
    sim.pause("start")

    qq("submit", "-q", "cpu", "job.sh", cwd=job_dir)

    assert info(job_dir).info.excluded_files == [PathPattern(f"{job_dir}/007")]


@pytest.mark.parametrize(
    ("setup", "message"),
    [
        (lambda d: write_script(d, ""), "Submission queue not specified"),
        (
            lambda d: write_script(d, "", "queue cpu", shebang="#!/bin/bash"),
            "has an invalid shebang",
        ),
        (
            lambda d: write_script(d, "", "queue nonexistent"),
            "Queue 'nonexistent' does not exist",
        ),
        (
            lambda d: write_script(d, "", "queue cpu", "walltime 200h"),
            "Failed to submit script",
        ),
    ],
)
def test_jobs_that_cannot_be_submitted(sim, qq, job_dir, setup, message):
    setup(job_dir)

    result = qq("submit", "job.sh", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged(message, "ERROR")
    assert sim.jobs() == []
    assert not list(job_dir.glob("*.qqinfo"))


def test_missing_script(sim, qq, job_dir):
    job_dir.mkdir()

    result = qq("submit", "-q", "cpu", "job.sh", cwd=job_dir)

    assert result.exit_code == 2
    assert "File 'job.sh' does not exist" in result.stderr
    assert sim.jobs() == []


def test_directory_with_runtime_files_is_refused(sim, qq, job_dir):
    write_script(job_dir, "", "queue cpu")
    sim.pause("start")
    assert qq("submit", "job.sh", cwd=job_dir).exit_code == 0

    result = qq("submit", "job.sh", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("Detected qq runtime files in the submission directory")
    assert len(sim.jobs()) == 1


def test_job_is_submitted_from_its_directory(sim, qq, job_dir, tmp_path):
    write_script(job_dir, "pwd > pwd.txt", "queue cpu", "work-dir input_dir")

    job_id = submitted_id(qq("submit", "job/job.sh", cwd=tmp_path))
    sim.wait_for(job_id, "F")

    assert (job_dir / "pwd.txt").read_text().strip() == str(job_dir)
    assert (job_dir / "job.qqinfo").is_file()


def test_several_scripts_are_submitted_at_once(sim, qq, tmp_path):
    for name in ("a", "b", "c"):
        write_script(tmp_path / name, "", "queue cpu")
    (tmp_path / "c" / "job.sh").write_text("#!/bin/bash\n")
    sim.pause("start")

    result = qq("submit", "a/job.sh", "b/job.sh", "c/job.sh", cwd=tmp_path)

    assert result.exit_code == 0
    assert len(submitted_ids(result)) == 2
    assert result.logged("2/3 jobs submitted successfully, 1 failed.")
    assert len(sim.jobs()) == 2
    assert [(tmp_path / n / "job.qqinfo").is_file() for n in "abc"] == [
        True,
        True,
        False,
    ]


def test_submission_fails_when_no_script_is_submitted(sim, qq, tmp_path):
    for name in ("a", "b"):
        write_script(tmp_path / name, "", shebang="#!/bin/bash")

    result = qq("submit", "-q", "cpu", "a/job.sh", "b/job.sh", cwd=tmp_path)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("0/2 jobs submitted successfully, 2 failed.")
    assert sim.jobs() == []


@pytest.mark.parametrize(
    ("scripts", "args", "message"),
    [
        (
            ["a/job.sh", "b/job.sh"],
            ["a/job.sh", "b/job.sh", "./a/../a/job.sh"],
            "Script './a/../a/job.sh' ({tmp}/a/job.sh) is the same as script 'a/job.sh' ({tmp}/a/job.sh)",
        ),
        (
            ["a/job.sh", "a/other.sh"],
            ["a/job.sh", "a/other.sh"],
            "Script 'a/other.sh' ({tmp}/a/other.sh) is in the same directory as script 'a/job.sh' ({tmp}/a/job.sh)",
        ),
        (
            ["a/job.sh", "a/b/job.sh"],
            ["a/b/job.sh", "a/job.sh"],
            "Script 'a/b/job.sh' ({tmp}/a/b/job.sh) is in a subdirectory of the directory of script 'a/job.sh' ({tmp}/a/job.sh)",
        ),
        (
            ["a/job.sh", "a/b/c/job.sh"],
            ["a/job.sh", "a/b/c/job.sh"],
            "Script 'a/b/c/job.sh' ({tmp}/a/b/c/job.sh) is in a subdirectory of the directory of script 'a/job.sh' ({tmp}/a/job.sh)",
        ),
        (
            ["a/job.sh", "b/job.sh"],
            ["a/job.sh", "b/job.sh", "link/job.sh"],
            "Script 'link/job.sh' ({tmp}/a/job.sh) is the same as script 'a/job.sh' ({tmp}/a/job.sh)",
        ),
        (
            ["a/job.sh", "a/b/job.sh"],
            ["link/b/job.sh", "a/job.sh"],
            "Script 'link/b/job.sh' ({tmp}/a/b/job.sh) is in a subdirectory of the directory of script 'a/job.sh' ({tmp}/a/job.sh)",
        ),
    ],
    ids=[
        "duplicate",
        "same-directory",
        "nested",
        "nested-deeper",
        "symlink",
        "symlink-nested",
    ],
)
def test_scripts_submitted_together_must_have_separate_directories(
    sim, qq, tmp_path, scripts, args, message
):
    for script in scripts:
        path = tmp_path / script
        write_script(path.parent, "", "queue cpu", name=path.name)
    (tmp_path / "link").symlink_to(tmp_path / "a")

    result = qq("submit", *args, cwd=tmp_path)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged(message.format(tmp=tmp_path.resolve()), "ERROR")
    assert result.logged("Submission aborted. No jobs were submitted.", "ERROR")
    assert sim.jobs() == []
    assert not list(tmp_path.rglob("*.qqinfo"))


def test_all_problems_with_directories_are_reported(sim, qq, tmp_path):
    for directory in ("a", "a/b", "c"):
        write_script(tmp_path / directory, "", "queue cpu")
    write_script(tmp_path / "c", "", "queue cpu", name="other.sh")

    result = qq(
        "submit", "a/job.sh", "a/b/job.sh", "c/job.sh", "c/other.sh", cwd=tmp_path
    )

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("'c/other.sh'", "ERROR")
    assert result.logged("'a/b/job.sh'", "ERROR")
    assert sim.jobs() == []


def test_directories_with_a_common_prefix_are_not_nested(sim, qq, tmp_path):
    for directory in ("job", "job-2"):
        write_script(tmp_path / directory, "", "queue cpu")
    sim.pause("start")

    result = qq("submit", "job/job.sh", "job-2/job.sh", cwd=tmp_path)

    assert result.exit_code == 0
    assert len(sim.jobs()) == 2


def test_dependent_job_waits(sim, qq, tmp_path):
    write_script(tmp_path / "first", "qqsim-barrier first", "queue cpu")
    write_script(tmp_path / "second", "", "queue cpu")
    first = submitted_id(qq("submit", "first/job.sh", cwd=tmp_path))
    sim.wait_for_barrier("first")

    result = qq("submit", "--depend", f"afterok={first}", "second/job.sh", cwd=tmp_path)

    second = submitted_id(result)
    assert sim.job(second).state == "H"
    assert info(tmp_path / "second").info.depend == [
        Depend(DependType.AFTER_SUCCESS, [first])
    ]
    sim.open_barrier("first")
    sim.wait_for(second, "F")
    assert info(tmp_path / "second").info.job_state == NaiveState.FINISHED


@pytest.mark.parametrize("source", ["option", "directive", "environment"])
def test_batch_system_can_be_selected(sim, qq, job_dir, monkeypatch, source):
    directives = ["queue cpu"]
    args = []
    match source:
        case "option":
            args = ["--batch-system", "PBS"]
        case "directive":
            directives.append("batch-system PBS")
        case "environment":
            monkeypatch.setenv("QQ_BATCH_SYSTEM", "PBS")
    write_script(job_dir, "", *directives)
    sim.pause("start")

    result = qq("submit", *args, "job.sh", cwd=job_dir)

    assert result.exit_code == 0
    assert info(job_dir).info.batch_system is PBS


def test_unknown_batch_system_is_refused(sim, qq, job_dir):
    write_script(job_dir, "", "queue cpu")

    result = qq("submit", "--batch-system", "LSF", "job.sh", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("No batch system registered as 'LSF'")
    assert sim.jobs() == []


@pytest.mark.parametrize(
    ("args", "warning"),
    [
        (
            ["--loop-end", "5"],
            "Option 'loop_end' is specified but job type is 'standard'",
        ),
        (
            ["--archive", "data"],
            "Option 'archive' is specified but job type is 'standard'",
        ),
        (
            ["--resubmit-from", "input"],
            "Option 'resubmit_from' is specified but job type is 'standard'",
        ),
        (
            ["--job-type", "continuous", "--loop-start", "2"],
            "Option 'loop_start' is specified but job type is 'continuous'",
        ),
    ],
)
def test_options_of_other_job_types_are_ignored_with_a_warning(
    sim, qq, job_dir, args, warning
):
    write_script(job_dir, "", "queue cpu")
    sim.pause("start")

    result = qq("submit", *args, "job.sh", cwd=job_dir)

    assert result.exit_code == 0
    assert result.logged(warning, "WARNING")
    assert info(job_dir).info.loop_info is None


def test_job_without_info_file_is_killed(sim, qq, job_dir):
    write_script(job_dir, "", "queue cpu")
    # something that is not a file occupies the path of the info file
    (job_dir / "job.qqinfo").mkdir()
    sim.pause("start")

    result = qq("submit", "job.sh", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("was submitted but its qq info file could not be written")
    [job] = sim.jobs()
    assert job.state == "F"


def test_selections_are_stored_as_patterns(sim, qq, job_dir, tmp_path):
    write_script(job_dir, "", "queue cpu")
    for name in ("a.dat", "b.dat", "c.txt"):
        (job_dir / name).write_text("")
    (tmp_path / "shared.itp").write_text("")
    sim.pause("start")

    qq(
        "submit",
        "--exclude",
        "*.dat",
        "--include",
        "../shared.itp",
        "--ignore",
        "c.txt",
        "job.sh",
        cwd=job_dir,
    )

    job_info = info(job_dir).info
    assert job_info.excluded_files == [PathPattern(f"{job_dir}/*.dat")]
    assert job_info.included_files == [PathPattern(f"{tmp_path}/shared.itp")]
    assert job_info.ignored_files == [PathPattern(f"{job_dir}/c.txt")]


@pytest.mark.parametrize("server", ["pbs2.qqsim", "second"])
def test_job_is_submitted_to_another_server(sim, qq, job_dir, server):
    write_script(job_dir, "", "queue default", "ncpus 1")

    result = qq("submit", "-s", server, "job.sh", cwd=job_dir)

    job_id = submitted_id(result)
    assert sim.job(job_id).server == "pbs2.qqsim"
    assert info(job_dir).info.server == "pbs2.qqsim"
    sim.wait_for(job_id, "F")
    assert info(job_dir).info.job_state == NaiveState.FINISHED


def test_scripts_are_completed_in_the_shell(tmp_path):
    from click.shell_completion import ShellComplete

    from qq_lib.qq import cli

    for name in ("run1", "run2"):
        write_script(tmp_path / name)
    (tmp_path / "other.txt").write_text("")
    completion = ShellComplete(cli, {}, "qq", "_QQ_COMPLETE")

    def complete(incomplete):
        items = completion.get_completions(["submit"], str(tmp_path / incomplete))
        return sorted(str(Path(i.value).relative_to(tmp_path)) for i in items)

    assert complete("run") == ["run1", "run2"]
    assert complete("run1/") == ["run1/job.sh"]
    assert complete("o") == ["other.txt"]
    assert complete("run*/j") == ["run1/job.sh", "run2/job.sh"]


@pytest.mark.parametrize(
    ("qqsim_cluster", "queue"),
    [(None, "cpu"), ("slurm-it4i", "qcpu"), ("slurm-lumi", "small")],
    indirect=["qqsim_cluster"],
)
@pytest.mark.parametrize(
    ("args", "directives", "message"),
    [
        (["--ncpus", "0"], [], "Attribute 'ncpus' must be at least 1, not 0"),
        ([], ["ncpus 0"], "Attribute 'ncpus' must be at least 1, not 0"),
        (["--ncpus", "-2"], [], "Attribute 'ncpus' must be at least 1, not -2"),
        (
            ["--ncpus-per-node", "0"],
            [],
            "Attribute 'ncpus-per-node' must be at least 1, not 0",
        ),
        (
            [],
            ["ncpus-per-node 0"],
            "Attribute 'ncpus-per-node' must be at least 1, not 0",
        ),
        # zero is refused even if another option would provide the cores
        (
            ["--ncpus", "0", "--ncpus-per-node", "4"],
            [],
            "Attribute 'ncpus' must be at least 1, not 0",
        ),
    ],
)
def test_job_without_cpus_is_refused(
    sim, qq, job_dir, queue, args, directives, message
):
    write_script(job_dir, "", f"queue {queue}", "account proj-1", *directives)

    result = qq("submit", *args, "job.sh", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged(message, "ERROR")
    assert sim.jobs() == []
    assert not list(job_dir.glob("*.qqinfo"))


def test_interpreter_from_the_command_line(sim, qq, job_dir):
    write_script(job_dir, "", "queue cpu")
    sim.pause("start")

    qq("submit", "--interpreter", "python3 -u", "job.sh", cwd=job_dir)

    assert info(job_dir).info.interpreter == Interpreter.from_str("python3 -u")


def test_archive_and_server_from_directives(sim, qq, job_dir):
    write_script(
        job_dir,
        "",
        "queue default",
        "server second",
        "job-type loop",
        "loop-end 2",
        "archive results",
    )
    sim.pause("start")

    job_id = submitted_id(qq("submit", "job.sh", cwd=job_dir))

    assert sim.job(job_id).server == "pbs2.qqsim"
    loop_info = info(job_dir, "job+0001").info.loop_info
    assert loop_info is not None
    assert loop_info.archive == job_dir / "results"


def test_gpus_of_a_job_are_in_its_environment(sim, qq, job_dir):
    write_script(job_dir, "env -0 > env.txt", "queue gpu", "ngpus 1")

    sim.wait_for(submitted_id(qq("submit", "job.sh", cwd=job_dir)), "F")

    assert job_env(job_dir / "env.txt")["QQ_NGPUS"] == "1"


def test_job_without_info_file_that_cannot_be_killed(sim, qq, job_dir):
    write_script(job_dir, "", "queue cpu")
    (job_dir / "job.qqinfo").mkdir()
    sim.pause("start")
    sim.fail("qdel", times=10)

    result = qq("submit", "job.sh", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("which has no qq info file. Please kill it manually", "ERROR")
    assert sim.jobs()[0].state == "Q"


@pytest.mark.parametrize(
    "directives", [["ncpus eight"], ["job-type loop", "loop-end ten"]]
)
def test_directive_that_is_not_a_number_is_refused(sim, qq, job_dir, directives):
    write_script(job_dir, "", "queue cpu", *directives)

    result = qq("submit", "job.sh", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    bad = directives[-1].split()[-1]
    assert result.logged(f"'{bad}'", "ERROR")
    assert not any(line.startswith("CRITICAL") for line in result.log)
    assert sim.jobs() == []


def test_help_without_a_batch_system(sim, tmp_path):
    # the help is built when qq starts, so a new process is needed
    env = sim.env | {"PATH": sim.env["PATH"].split(":", 1)[1]}

    result = subprocess.run(
        [sys.executable, "-c", "from qq_lib.qq import cli; cli()", "submit", "--help"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0
    assert "no batch system detected" in " ".join(result.stdout.split())


@pytest.mark.parametrize(
    ("qqsim_cluster", "queue"),
    [(None, "cpu"), ("slurm-it4i", "qcpu"), ("slurm-lumi", "small")],
    indirect=["qqsim_cluster"],
)
@pytest.mark.parametrize(
    ("args", "directives"),
    [
        (["-n", "equil"], []),
        (["--name", "equil"], []),
        ([], ["name equil"]),
        (["-n", "equil"], ["name other"]),
    ],
)
def test_job_is_submitted_with_a_custom_name(sim, qq, job_dir, queue, args, directives):
    write_script(
        job_dir, "", f"queue {queue}", "account proj-1", "ncpus 1", *directives
    )
    sim.pause("start")

    result = qq("submit", *args, "job.sh", cwd=job_dir)

    assert result.exit_code == 0
    assert sim.job(submitted_id(result)).name == "equil"
    job_info = info(job_dir, "equil").info
    assert job_info.job_name == "equil"
    assert job_info.script_name == "job.sh"
    assert job_info.custom_name == "equil"
    assert (job_info.stdout_file, job_info.stderr_file) == ("equil.out", "equil.err")
    assert files(job_dir) == {"job.sh", "equil.qqinfo"}
    # the job is found through its info file
    assert qq("info", cwd=job_dir).exit_code == 0


def test_job_without_a_custom_name_is_named_after_its_script(sim, qq, job_dir):
    write_script(job_dir, "", "queue cpu", "ncpus 1")
    sim.pause("start")

    qq("submit", "job.sh", cwd=job_dir)

    assert info(job_dir).info.custom_name is None
    assert "custom_name:" not in (job_dir / "job.qqinfo").read_text()


@pytest.mark.parametrize("name", ["1", "Equil_2-b", "007", "a" * 100])
def test_valid_custom_names(sim, qq, job_dir, name):
    write_script(job_dir, "", "queue cpu", "ncpus 1")
    sim.pause("start")

    result = qq("submit", "-n", name, "job.sh", cwd=job_dir)

    assert result.exit_code == 0
    assert sim.job(submitted_id(result)).name == name
    assert info(job_dir, name).info.custom_name == name


@pytest.mark.parametrize(
    "name",
    ["", "eq.v2", "eq.sh", "-eq", "_eq", "eq 2", "eq/2", "eq+2", "eq(2)", "rovnováha"],
)
def test_invalid_custom_names_are_refused(sim, qq, job_dir, name):
    write_script(job_dir, "", "queue cpu", "ncpus 1")

    result = qq("submit", f"--name={name}", "job.sh", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged(f"Invalid job name '{name}'", "ERROR")
    assert sim.jobs() == []
    assert files(job_dir) == {"job.sh"}


def test_invalid_custom_name_in_a_directive_is_refused(sim, qq, job_dir):
    write_script(job_dir, "", "queue cpu", "ncpus 1", "name eq.v2")

    result = qq("submit", "job.sh", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged("Invalid job name 'eq.v2'", "ERROR")
    assert sim.jobs() == []


def _finished_loop_job(sim, qq, job_dir, *args):
    """A loop job whose two cycles finished."""
    write_script(
        job_dir,
        "echo $QQ_LOOP_CURRENT > $QQ_ARCHIVE_NEXT.dat",
        "queue cpu",
        "ncpus 1",
        "job-type loop",
        "loop-end 2",
    )
    assert qq("submit", *args, "job.sh", cwd=job_dir).exit_code == 0
    sim.wait_until_idle()


@pytest.mark.parametrize(
    ("first", "extension"),
    [([], []), (["-n", "equil"], ["-n", "equil"])],
)
def test_loop_job_with_the_same_name_is_extended(sim, qq, job_dir, first, extension):
    _finished_loop_job(sim, qq, job_dir, *first)

    result = qq("submit", *extension, "--loop-end", "3", "job.sh", cwd=job_dir)

    assert result.exit_code == 0
    sim.wait_until_idle()
    assert len(sim.jobs()) == 3
    name = "equil" if first else "job"
    assert sim.jobs()[-1].name == f"{name}+0003" + ("" if first else ".sh")
    # the runtime files of cycle 2 were archived when cycle 3 started
    # (the archive format does not depend on the job name)
    assert "storage/job0002.qqinfo" in files(job_dir)
    assert [p.name for p in job_dir.glob("*.qqinfo")] == [f"{name}+0003.qqinfo"]


@pytest.mark.parametrize(
    ("first", "extension", "message"),
    [
        (
            [],
            ["-n", "equil"],
            (
                "The previous job in the submission directory was named 'job.sh', "
                "but this job would be named 'equil'. Loop and continuous jobs must keep "
                "their name. Submit 'job.sh' without a custom name"
            ),
        ),
        (
            ["-n", "equil"],
            [],
            (
                "was named 'equil', but this job would be named 'job.sh'. "
                "Loop and continuous jobs must keep their name. Use '-n equil'"
            ),
        ),
        (
            ["-n", "equil"],
            ["-n", "prod"],
            "was named 'equil', but this job would be named 'prod'",
        ),
    ],
)
def test_loop_job_with_another_name_is_not_extended(
    sim, qq, job_dir, first, extension, message
):
    _finished_loop_job(sim, qq, job_dir, *first)

    result = qq("submit", *extension, "--loop-end", "3", "job.sh", cwd=job_dir)

    assert result.exit_code == CFG.exit_codes.default
    assert result.logged(message, "ERROR")
    assert len(sim.jobs()) == 2


def test_continuous_job_with_another_name_is_not_submitted_again(sim, qq, job_dir):
    write_script(job_dir, "exit $QQ_NO_RESUBMIT", "queue cpu", "job-type continuous")
    qq("submit", "-n", "equil", "job.sh", cwd=job_dir)
    sim.wait_until_idle()

    refused = qq("submit", "job.sh", cwd=job_dir)
    accepted = qq("submit", "-n", "equil", "job.sh", cwd=job_dir)

    assert refused.exit_code == CFG.exit_codes.default
    assert refused.logged("Use '-n equil'", "ERROR")
    assert accepted.exit_code == 0
    assert [job.name for job in sim.jobs()] == ["equil", "equil"]
