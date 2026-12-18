# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import pytest

from qq_lib.batch.slurmit4i import SlurmIT4I
from qq_lib.batch.slurmlumi import SlurmLumi
from qq_lib.core.config import CFG
from qq_lib.core.error import QQError
from qq_lib.properties.depend import Depend
from qq_lib.properties.resources import Resources
from qq_lib.properties.size import Size

GB = 1024**2


@pytest.fixture
def script(job_dir):
    return job_dir / "ok.sh"


def _env_script(directory):
    """A job script that saves the environment of the job into `env.txt`."""
    script = directory / "env.sh"
    script.write_text("#!/bin/bash\nenv -0 > env.txt\n")
    return script


def _job_env(sim, job_id, directory):
    sim.wait_for(job_id, "F")
    items = (directory / "env.txt").read_text().split("\0")
    return dict(item.split("=", 1) for item in items if "=" in item)


def _submit(script, resources, queue="qcpu", batch=SlurmIT4I, **kwargs):
    """Fill in the defaults of the partition and submit, the way qq submits jobs."""
    res = batch.transform_resources(queue, None, resources)
    return batch.job_submit(
        res,
        queue,
        script,
        kwargs.pop("job_name", "job"),
        kwargs.pop("depend", []),
        kwargs.pop("env_vars", {}),
        account=kwargs.pop("account", "proj-1"),
        **kwargs,
    )


@pytest.mark.parametrize(
    ("resources", "queue", "chunks"),
    [
        (Resources(ncpus=4, mem="8gb"), "qcpu", [{"ncpus": 4, "mem": 8 * GB}]),
        (Resources(ncpus=2, mem_per_cpu="3gb"), "qcpu", [{"ncpus": 2, "mem": 6 * GB}]),
        (
            Resources(nnodes=2, ncpus=8, mem="16gb"),
            "qcpu",
            [{"ncpus": 4, "mem": 8 * GB}] * 2,
        ),
        (
            Resources(nnodes=2, ncpus_per_node=3, mem_per_node="2gb"),
            "qcpu",
            [{"ncpus": 3, "mem": 2 * GB}] * 2,
        ),
        (
            Resources(ncpus=4, ngpus=2, mem="4gb", props={"a100": "true"}),
            "qgpu",
            [{"ncpus": 4, "mem": 4 * GB, "ngpus": 2, "a100": "true"}],
        ),
        (
            Resources(ncpus_per_node=2, ngpus_per_node=2, mem_per_node="2gb"),
            "qgpu",
            [{"ncpus": 2, "mem": 2 * GB, "ngpus": 2}],
        ),
    ],
)
def test_resources_are_requested_per_node(sim, script, resources, queue, chunks):
    job_id = _submit(script, resources, queue)

    job = sim.wait_for(job_id, "F")
    assert job.queue == queue
    assert job.chunks == chunks
    assert job.returncode == 0


def test_whole_nodes_are_requested_by_default(sim, script):
    job_id = _submit(script, Resources())

    job = sim.job(job_id)
    # 128 cores per node and the server default of 1000 MB per CPU
    assert job.chunks == [{"ncpus": 128, "mem": 128 * 1000 * 1024}]
    assert job.walltime == 24 * 3600
    assert job.account == "proj-1"


def test_walltime_is_passed_to_slurm(sim, script):
    job_id = _submit(script, Resources(ncpus=1, mem="1gb", walltime="1d2h30m"))

    assert sim.job(job_id).walltime == 26 * 3600 + 30 * 60


def test_job_name_output_and_working_directory(sim, script):
    job_id = _submit(script, Resources(ncpus=1, mem="1gb"), job_name="my-job")

    job = sim.job(job_id)
    qq_out = str((script.parent / "my-job").with_suffix(CFG.suffixes.qq_out))
    assert job.name == "my-job"
    assert (job.output_path, job.error_path) == (qq_out, qq_out)
    assert job.workdir == str(script.parent)


def test_environment_variables_are_exported_to_the_job(sim, job_dir):
    job_id = _submit(
        _env_script(job_dir),
        Resources(ncpus=1, mem="1gb"),
        env_vars={"QQ_A": "plain", "QQ_B": "with space", "QQ_C": "x=y 'q'"},
    )

    env = _job_env(sim, job_id, job_dir)
    assert env["QQ_A"] == "plain"
    assert env["QQ_B"] == "with space"
    assert env["QQ_C"] == "x=y 'q'"
    # IT4I storage is always shared
    assert env[CFG.env_vars.shared_submit] == "true"
    # the environment of the submitting process is exported as well
    assert env["HOME"] == sim.env["HOME"]


@pytest.mark.parametrize("name", ["a,b", 'a"b', "a$b", "a`b`"])
def test_environment_variables_with_special_characters_are_exported_whole(
    sim, job_dir, name
):
    directory = job_dir / name
    directory.mkdir()

    job_id = _submit(
        _env_script(directory),
        Resources(ncpus=1, mem="1gb"),
        env_vars={"QQ_INFO": str(directory)},
    )

    assert _job_env(sim, job_id, directory)["QQ_INFO"] == str(directory)


def test_dependencies_are_passed_to_slurm(sim, script, sbatch):
    sim.pause("start")
    first = sbatch("ok.sh")
    second = sbatch("ok.sh")

    job_id = _submit(
        script,
        Resources(ncpus=1, mem="1gb"),
        depend=Depend.multi_from_str(f"afterok={first}:{second},after={first}"),
    )

    assert sim.job(job_id).depend == [
        ("afterok", [first, second]),
        ("after", [first]),
    ]


def test_server_is_ignored_with_a_warning(sim, script, qq_log):
    job_id = _submit(script, Resources(ncpus=1, mem="1gb"), server="other")

    assert sim.job(job_id).server == "karolina.qqsim"
    assert "The 'server' option is ignored for Slurm." in qq_log.messages


def test_job_can_be_submitted_from_another_host(sim, script):
    job_id = _submit(script, Resources(ncpus=1, mem="1gb"), remote_host="cn1.qqsim")

    assert sim.job(job_id).submit_host == "cn1.qqsim"
    assert sim.calls("ssh")[0][-2] == "cn1.qqsim"


@pytest.mark.parametrize(
    ("resources", "queue", "message"),
    [
        (
            Resources(nnodes=2, ncpus=3, mem="1gb"),
            "qcpu",
            "'ncpus' \\(3\\) must be divisible by 'nnodes' \\(2\\)",
        ),
        (
            Resources(nnodes=2, ncpus=2, ngpus=3, mem="1gb"),
            "qgpu",
            "'ngpus' \\(3\\) must be divisible by 'nnodes' \\(2\\)",
        ),
        (Resources(nnodes=0, ncpus=1, mem="1gb"), "qcpu", "'nnodes' cannot be 0"),
        (
            Resources(ncpus=1, mem="1gb", props={"cores": "64"}),
            "qcpu",
            "only supports properties with a value of 'true', not 'cores=64'",
        ),
    ],
)
def test_invalid_requests_are_refused_before_submission(
    sim, script, resources, queue, message
):
    with pytest.raises(QQError, match=message):
        _submit(script, resources, queue)

    assert sim.calls("sbatch") == []


def test_memory_must_be_defined(sim, script):
    res = Resources(nnodes=1, ncpus=1, work_dir="scratch")

    with pytest.raises(QQError, match="None of the attributes 'mem', 'mem-per-node'"):
        SlurmIT4I.job_submit(res, "qcpu", script, "job", [], {}, account="proj-1")

    assert sim.calls("sbatch") == []


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"account": None}, "Invalid account"),
        ({"account": "proj-2"}, "Invalid account"),
        ({"queue": "qcpu_long", "resources": Resources(nnodes=3)}, "Node count"),
        ({"resources": Resources(walltime="49h")}, "Requested time limit is invalid"),
    ],
)
def test_requests_refused_by_slurm_are_reported(sim, script, kwargs, message):
    resources = kwargs.pop("resources", Resources(ncpus=1, mem="1gb"))

    with pytest.raises(
        QQError, match=f"Failed to submit script '{script}':.*{message}"
    ):
        _submit(script, resources, **kwargs)

    assert sim.jobs() == []


def test_submission_timeout(sim, script):
    sim.hang("sbatch", CFG.timeouts.submit + 1)

    with pytest.raises(QQError, match="timed out after"):
        _submit(script, Resources(ncpus=1, mem="1gb"))


@pytest.mark.parametrize("remote_host", [None, "cn1.qqsim"])
def test_submission_that_timed_out_submits_no_job_later(sim, script, remote_host):
    sim.hang("sbatch", CFG.timeouts.submit + 1)

    with pytest.raises(QQError, match=f"timed out after {CFG.timeouts.submit} seconds"):
        _submit(script, Resources(ncpus=1, mem="1gb"), remote_host=remote_host)
    sim.wait_for_commands()

    assert sim.jobs() == []


def test_job_kill_cancels_the_job(sim, sbatch):
    job_id = sbatch("wait.sh")
    sim.wait_for_barrier("wait")

    SlurmIT4I.job_kill(job_id)

    job = sim.wait_for(job_id, "F")
    assert job.cancelled


def test_job_kill_force_kills_the_batch_script(sim, sbatch):
    job_id = sbatch("wait.sh")
    sim.wait_for_barrier("wait")

    SlurmIT4I.job_kill_force(job_id)

    assert sim.wait_for(job_id, "F", timeout=2).returncode == -9


@pytest.mark.parametrize("kill", [SlurmIT4I.job_kill, SlurmIT4I.job_kill_force])
@pytest.mark.usefixtures("sim")
def test_killing_an_unknown_job_fails(kill):
    with pytest.raises(QQError, match="Failed to kill job '99': .*Invalid job id"):
        kill("99")


@pytest.mark.parametrize(
    ("work_dir", "expected"),
    [
        ("scratch", "scratch"),
        ("Scratch", "scratch"),
        ("input_dir", "input_dir"),
        ("job-dir", "job_dir"),
    ],
)
def test_work_dir_is_canonicalized(sim, work_dir, expected):
    _ = sim
    res = SlurmIT4I.transform_resources("qcpu", None, Resources(work_dir=work_dir))

    assert res.work_dir == expected


@pytest.mark.parametrize(
    ("batch", "work_dir"),
    [(SlurmIT4I, "flash"), (SlurmIT4I, "scratch_local"), (SlurmLumi, "scratch_ssd")],
)
@pytest.mark.usefixtures("sim")
def test_unsupported_work_dir_is_refused(batch, work_dir):
    with pytest.raises(
        QQError,
        match=f"Unknown working directory type specified: work-dir='{work_dir}'",
    ):
        batch.transform_resources("qcpu", None, Resources(work_dir=work_dir))


@pytest.mark.parametrize(
    "resources",
    [
        Resources(work_size="10gb"),
        Resources(work_size_per_cpu="1gb"),
        Resources(work_size_per_node="5gb"),
    ],
)
@pytest.mark.usefixtures("sim")
def test_work_size_is_ignored_with_a_warning(qq_log, resources):
    SlurmIT4I.transform_resources("qcpu", None, resources)

    assert any("Setting work-size is not supported" in m for m in qq_log.messages)


def test_defaults_come_from_partition_then_server_then_qq(sim):
    _ = sim
    res = SlurmIT4I.transform_resources("qcpu", None, Resources(ncpus=4))
    no_default_time = SlurmIT4I.transform_resources("qcpu_long", None, Resources())

    assert res.ncpus == 4
    assert res.walltime == "24:00:00"  # partition DefaultTime
    assert res.mem_per_cpu == Size(1000, "mb")  # DefMemPerCPU in slurm.conf
    assert res.work_dir == "scratch"  # qq default on IT4I
    assert no_default_time.walltime == "24:00:00"  # qq default


@pytest.mark.usefixtures("sim")
def test_unknown_partition_is_refused():
    with pytest.raises(QQError, match="Queue 'nonexistent' does not exist"):
        SlurmIT4I.transform_resources("nonexistent", None, Resources())


@pytest.mark.parametrize("qqsim_cluster", ["slurm-lumi"], indirect=True)
@pytest.mark.parametrize(
    ("work_dir", "scratch_type"),
    [("scratch", "scratch"), ("Flash", "flash"), ("input_dir", None)],
)
def test_lumi_job_knows_which_scratch_to_use(sim, job_dir, work_dir, scratch_type):
    job_id = _submit(
        _env_script(job_dir),
        Resources(ncpus=1, work_dir=work_dir),
        queue="small",
        batch=SlurmLumi,
    )

    env = _job_env(sim, job_id, job_dir)
    assert env.get(CFG.env_vars.lumi_scratch_type) == scratch_type
    job = sim.job(job_id)
    # LUMI defaults: 500 MB per CPU from qq, overridden by the partition
    assert job.chunks == [{"ncpus": 1, "mem": 1000 * 1024}]
    assert job.walltime == 3600


@pytest.mark.parametrize(
    ("qqsim_cluster", "batch", "queue"),
    [("slurm-it4i", SlurmIT4I, "qcpu"), ("slurm-lumi", SlurmLumi, "small")],
    indirect=["qqsim_cluster"],
)
def test_job_is_submitted_when_the_configuration_of_slurm_cannot_be_read(
    sim, script, batch, queue
):
    sim.fail("scontrol", match="show config")

    job_id = _submit(script, Resources(ncpus=1), queue=queue, batch=batch)

    sim.wait_for(job_id, "F")
