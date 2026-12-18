# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import socket
from dataclasses import replace

import pytest
from qqsim import default_pbs_cluster

from qq_lib.batch.pbs import PBS
from qq_lib.core.config import CFG
from qq_lib.core.error import QQError
from qq_lib.properties.depend import Depend
from qq_lib.properties.resources import Resources

GB = 1024**2


@pytest.fixture
def qqsim_cluster(request):
    cluster = default_pbs_cluster()
    params = getattr(request, "param", {})
    if (shared_roots := params.get("shared_roots")) is not None:
        cluster = replace(cluster, shared_roots=shared_roots)
    if second_server := params.get("second_server"):
        server = replace(cluster.servers[1], name=second_server)
        cluster = replace(cluster, servers=[cluster.servers[0], server])
    return cluster


@pytest.fixture
def script(tmp_path):
    job_dir = tmp_path / "job"
    job_dir.mkdir()
    path = job_dir / "job.sh"
    path.write_text("#!/bin/bash\nexit 0\n")
    path.chmod(0o755)
    return path


def _submit(script, resources, queue="cpu", server=None, **kwargs):
    """Fill in the defaults of the queue and submit, the way qq submits jobs."""
    res = PBS.transform_resources(queue, server, resources)
    return PBS.job_submit(
        res,
        queue,
        script,
        kwargs.pop("job_name", "job"),
        kwargs.pop("depend", []),
        kwargs.pop("env_vars", {}),
        server=server,
        **kwargs,
    )


@pytest.mark.parametrize(
    ("resources", "queue", "chunks", "place"),
    [
        (
            Resources(ncpus=4, mem="8gb", work_dir="scratch_local", work_size="10gb"),
            "cpu",
            [{"ncpus": 4, "mpiprocs": 4, "mem": 8 * GB, "scratch_local": 10 * GB}],
            "free",
        ),
        (
            Resources(ncpus=2, mem_per_cpu="2gb", work_size_per_cpu="3gb"),
            "cpu",
            [{"ncpus": 2, "mpiprocs": 2, "mem": 4 * GB, "scratch_local": 6 * GB}],
            "free",
        ),
        (
            Resources(nnodes=2, ncpus=8, mem="16gb", work_size="20gb"),
            "cpu",
            [{"ncpus": 4, "mpiprocs": 4, "mem": 8 * GB, "scratch_local": 10 * GB}] * 2,
            "vscatter",
        ),
        (
            Resources(
                nnodes=2, ncpus_per_node=3, mem_per_node="2gb", work_size_per_node="5gb"
            ),
            "cpu",
            [{"ncpus": 3, "mpiprocs": 3, "mem": 2 * GB, "scratch_local": 5 * GB}] * 2,
            "vscatter",
        ),
        (
            Resources(
                nnodes=2, ncpus_per_node=2, mem_per_cpu="1gb", work_size_per_cpu="1gb"
            ),
            "cpu",
            [{"ncpus": 2, "mpiprocs": 2, "mem": 2 * GB, "scratch_local": 2 * GB}] * 2,
            "vscatter",
        ),
        (
            Resources(ncpus=2, mem="1gb", work_dir="scratch_ssd", work_size="4gb"),
            "cpu",
            [{"ncpus": 2, "mpiprocs": 2, "mem": GB, "scratch_ssd": 4 * GB}],
            "free",
        ),
        (
            Resources(ncpus=1, mem="1gb", work_dir="scratch_shm"),
            "cpu",
            [{"ncpus": 1, "mpiprocs": 1, "mem": GB, "scratch_shm": "true"}],
            "free",
        ),
        (
            Resources(ncpus=1, mem="1gb", work_dir="input_dir"),
            "cpu",
            [{"ncpus": 1, "mpiprocs": 1, "mem": GB}],
            "free",
        ),
        (
            Resources(ncpus=1, mem="1gb", work_dir="job_dir"),
            "cpu",
            [{"ncpus": 1, "mpiprocs": 1, "mem": GB}],
            "free",
        ),
        (
            Resources(ncpus=2, ngpus=1, mem="1gb", work_size="1gb", props="cuda"),
            "gpu",
            [
                {
                    "ncpus": 2,
                    "mpiprocs": 2,
                    "mem": GB,
                    "ngpus": 1,
                    "scratch_local": GB,
                    "cuda": "true",
                }
            ],
            "free",
        ),
        (
            Resources(
                nnodes=1, ncpus_per_node=2, ngpus_per_node=2, mem="1gb", work_size="1gb"
            ),
            "gpu",
            [{"ncpus": 2, "mpiprocs": 2, "mem": GB, "ngpus": 2, "scratch_local": GB}],
            "free",
        ),
        (
            # nothing requested: defaults of qq
            Resources(),
            "cpu",
            [{"ncpus": 1, "mpiprocs": 1, "mem": GB, "scratch_local": GB}],
            "free",
        ),
    ],
)
def test_submitted_job_gets_the_requested_resources(
    sim, script, resources, queue, chunks, place
):
    job_id = _submit(script, resources, queue)

    job = sim.job(job_id)
    assert job.queue == queue
    assert job.chunks == chunks
    assert job.place == place


def test_multi_node_job_runs_on_different_nodes(sim, script):
    job_id = _submit(script, Resources(nnodes=2, ncpus=2, mem="1gb"))

    assert sorted(sim.wait_for(job_id, "F").nodes) == ["node1", "node2"]


@pytest.mark.parametrize(
    ("resources", "server", "walltime"),
    [
        (Resources(walltime="2h"), None, 2 * 3600),
        (Resources(walltime="1d12h"), None, 36 * 3600),
        # the default of the queue
        (Resources(), "pbs2.qqsim", 12 * 3600),
    ],
)
def test_submitted_job_gets_the_walltime(sim, script, resources, server, walltime):
    job_id = _submit(
        script, resources, queue="default" if server else "cpu", server=server
    )

    assert sim.job(job_id).walltime == walltime


def test_job_id_and_name_are_those_of_the_batch_system(sim, script):
    job_id = _submit(script, Resources(), job_name="my_job")

    assert job_id == "1.pbs1.qqsim"
    assert sim.job(job_id).name == "my_job"


def test_qq_output_file_is_written_next_to_the_script(sim, script):
    job_id = _submit(script, Resources(), job_name="job")

    job = sim.wait_for(job_id, "F")
    assert job.join == "eo"
    assert job.error_path.endswith(f":{script.parent / 'job.qqout'}")
    assert (script.parent / "job.qqout").exists()


def test_output_of_job_on_other_server_goes_through_its_output_host(sim, script):
    job_id = _submit(script, Resources(), queue="default", server="pbs2.qqsim")

    job = sim.wait_for(job_id, "F")
    assert job_id == "1.pbs2.qqsim"
    assert job.error_path == f"frontend.qqsim:{script.parent / 'job.qqout'}"
    assert (script.parent / "job.qqout").exists()


def test_server_without_output_host_gets_output_on_submitting_host(sim, script, qq_log):
    job_id = _submit(script, Resources(), server="pbs1.qqsim")

    assert (
        sim.job(job_id).error_path
        == f"{socket.getfqdn()}:{script.parent / 'job.qqout'}"
    )
    assert "No output host configured for server 'pbs1.qqsim'" in qq_log.text


def test_environment_variables_are_passed_to_the_job(sim, script):
    env_vars = {"QQ_INFO": "/data/job.qqinfo", "WITH_COMMA": "a,b", "EMPTY": ""}

    job_id = _submit(script, Resources(), env_vars=env_vars)

    variables = sim.job(job_id).variables
    assert variables["QQ_INFO"] == "/data/job.qqinfo"
    assert variables["WITH_COMMA"] == "a,b"
    assert variables["EMPTY"] == ""


@pytest.mark.parametrize(
    ("qqsim_cluster", "shared"),
    [({"shared_roots": ["/"]}, True), ({"shared_roots": []}, False)],
    indirect=["qqsim_cluster"],
)
def test_job_is_told_whether_it_was_submitted_from_shared_storage(sim, script, shared):
    job_id = _submit(script, Resources())

    assert (sim.job(job_id).variables.get("QQ_SHARED_SUBMIT") == "true") is shared


def test_infinity_variables_are_passed_to_the_job(sim, script, monkeypatch):
    monkeypatch.setenv("AMS_SITE", "robox")
    monkeypatch.setenv("AMS_ROOT", "/software/ams")

    job_id = _submit(script, Resources())

    variables = sim.job(job_id).variables
    assert variables["AMS_SITE"] == "robox"
    assert variables["AMS_ROOT"] == "/software/ams"


def test_infinity_site_is_kept_for_server_unknown_to_infinity(
    sim, script, monkeypatch, qq_log
):
    monkeypatch.setenv("AMS_SITE", "robox")

    job_id = _submit(script, Resources(), queue="default", server="pbs2.qqsim")

    assert sim.job(job_id).variables["AMS_SITE"] == "robox"
    assert "not supported by the qq-AMS translation layer" in qq_log.text


# a server named like the real Sokar server, to test the translation of Infinity variables;
# it is still simulated, so nothing real is contacted
@pytest.mark.parametrize(
    "qqsim_cluster", [{"second_server": "sokar-pbs.ncbr.muni.cz"}], indirect=True
)
def test_infinity_variables_are_translated_for_known_server(sim, script, monkeypatch):
    monkeypatch.setenv("AMS_SITE", "robox")
    monkeypatch.setenv("AMS_SITE_SUPPORT", "linuxsupport@ics.muni.cz")
    monkeypatch.setenv("AMS_GROUPNS", "uvt")

    job_id = _submit(
        script, Resources(), queue="default", server="sokar-pbs.ncbr.muni.cz"
    )

    variables = sim.job(job_id).variables
    assert variables["AMS_SITE"] == "sokar"
    assert variables["AMS_SITE_SUPPORT"] == "support@lcc.ncbr.muni.cz"
    assert variables["AMS_GROUPNS"] == "ncbr"


def test_dependencies_are_passed_to_the_batch_system(sim, script):
    sim.pause("start")
    first = _submit(script, Resources())
    second = _submit(script, Resources())

    job_id = _submit(
        script,
        Resources(),
        depend=[
            Depend.from_str(f"afterok={first}:{second}"),
            Depend.from_str(f"afterany={first}"),
        ],
    )

    assert sim.job(job_id).depend == [
        ("afterok", [first, second]),
        ("afterany", [first]),
    ]
    assert sim.job(job_id).state == "H"


def test_job_can_be_submitted_from_another_host(sim, script):
    job_id = _submit(script, Resources(), remote_host="node1.qqsim")

    assert sim.job(job_id).submit_host == "node1.qqsim"
    assert sim.calls("ssh")[0][-2] == "node1.qqsim"


@pytest.mark.parametrize("qqsim_cluster", [{"shared_roots": []}], indirect=True)
@pytest.mark.parametrize(
    ("resources", "kwargs", "message"),
    [
        (
            Resources(work_dir="input_dir"),
            {},
            "submission is done from a local filesystem",
        ),
        (Resources(), {"server": "pbs1.qqsim"}, "potentially non-local"),
        (
            Resources(),
            {"remote_host": "node1.qqsim"},
            "submitted from host 'node1.qqsim'",
        ),
    ],
)
def test_submission_from_local_storage_is_refused_when_the_job_cannot_reach_it(
    sim, script, resources, kwargs, message
):
    with pytest.raises(QQError, match=message):
        _submit(script, resources, **kwargs)

    assert sim.jobs() == []


@pytest.mark.parametrize("qqsim_cluster", [{"shared_roots": []}], indirect=True)
def test_submission_from_local_storage_on_the_current_host_is_allowed(sim, script):
    job_id = _submit(script, Resources(), remote_host=socket.getfqdn())

    assert sim.wait_for(job_id, "F").exit_status == 0


@pytest.mark.parametrize(
    ("resources", "message"),
    [
        (
            Resources(nnodes=2, ncpus=3, mem="1gb"),
            "'ncpus' \\(3\\) must be divisible by 'nnodes' \\(2\\)",
        ),
        (
            Resources(nnodes=2, ncpus=2, ngpus=3, mem="1gb"),
            "'ngpus' \\(3\\) must be divisible",
        ),
        (
            Resources(nnodes=1, ncpus=1, work_dir="input_dir"),
            "None of the attributes 'mem'",
        ),
        (
            Resources(nnodes=1, mem_per_cpu="1gb", work_dir="input_dir"),
            "'mem-per-cpu' requires",
        ),
        (
            Resources(nnodes=1, ncpus=1, mem="1gb", work_dir="scratch_local"),
            "None of the attributes 'work-size'",
        ),
        (
            Resources(
                nnodes=1, mem="1gb", work_dir="scratch_local", work_size_per_cpu="1gb"
            ),
            "'work-size-per-cpu' requires",
        ),
        (
            Resources(nnodes=0, ncpus=1, mem="1gb"),
            "'nnodes' cannot be 0",
        ),
        (Resources(ncpus=1, mem="1gb"), "'nnodes' should not be undefined"),
    ],
)
def test_incomplete_resources_are_refused_before_submission(
    sim, script, resources, message
):
    # resources that did not get the defaults filled in by `transform_resources`
    with pytest.raises(QQError, match=message):
        PBS.job_submit(resources, "cpu", script, "job", [], {})

    assert sim.calls("qsub") == []


@pytest.mark.parametrize(
    ("resources", "kept"),
    [
        (Resources(work_dir="input_dir", work_size="10gb"), "input_dir"),
        (Resources(work_dir="job_dir", work_size_per_cpu="1gb"), "input_dir"),
        (Resources(work_dir="scratch_shm", work_size_per_node="1gb"), "scratch_shm"),
    ],
)
@pytest.mark.usefixtures("sim")
def test_work_size_is_ignored_for_working_directories_without_size(
    resources, kept, qq_log
):
    res = PBS.transform_resources("cpu", None, resources)

    assert res.work_dir == kept
    assert (
        res.work_size is None
        and res.work_size_per_cpu is None
        and res.work_size_per_node is None
    )
    assert "The work-size attribute will be ignored" in qq_log.text


@pytest.mark.parametrize("work_dir", ["SCRATCH_SSD", "scratch-shared", "Scratch_Local"])
@pytest.mark.usefixtures("sim")
def test_working_directory_names_are_normalized(work_dir):
    res = PBS.transform_resources("cpu", None, Resources(work_dir=work_dir))

    assert res.work_dir == work_dir.lower().replace("-", "_")


@pytest.mark.usefixtures("sim")
def test_unknown_working_directory_is_refused():
    with pytest.raises(
        QQError,
        match="Unknown working directory type specified: work-dir='scratch_cloud'",
    ):
        PBS.transform_resources("cpu", None, Resources(work_dir="scratch_cloud"))


@pytest.mark.usefixtures("sim")
def test_resources_of_unknown_queue_are_refused():
    with pytest.raises(QQError, match="Queue 'nonexistent' does not exist"):
        PBS.transform_resources("nonexistent", None, Resources())


def test_failed_submission_reports_the_error_of_the_batch_system(sim, script):
    sim.fail("qsub", stderr="qsub: Server is busy")

    with pytest.raises(
        QQError, match="Failed to submit script .*: qsub: Server is busy"
    ):
        _submit(script, Resources())


def test_submission_from_unreachable_host_fails(sim, script):
    sim.set_host_reachable("node1.qqsim", False)

    with pytest.raises(QQError, match="Failed to submit script"):
        _submit(script, Resources(), remote_host="node1.qqsim")


def test_submission_that_does_not_finish_in_time_fails(sim, script):
    sim.hang("qsub", 10)

    with pytest.raises(QQError, match="timed out after 2 seconds"):
        _submit(script, Resources())


@pytest.mark.parametrize("remote_host", [None, "node1.qqsim"])
def test_submission_that_timed_out_submits_no_job_later(sim, script, remote_host):
    sim.hang("qsub", CFG.timeouts.submit + 1)

    with pytest.raises(QQError, match="timed out after 2 seconds"):
        _submit(script, Resources(), remote_host=remote_host)
    sim.wait_for_commands()

    assert sim.jobs() == []


@pytest.mark.parametrize(("force", "exit_status"), [(False, 256 + 15), (True, 256 + 9)])
def test_running_job_is_killed(sim, tmp_path, force, exit_status):
    script = tmp_path / "wait.sh"
    script.write_text("#!/bin/bash\nqqsim-barrier never\n")
    script.chmod(0o755)
    job_id = _submit(script, Resources())
    sim.wait_for_barrier("never")

    if force:
        PBS.job_kill_force(job_id)
    else:
        PBS.job_kill(job_id)

    assert sim.wait_for(job_id, "F").exit_status == exit_status


@pytest.mark.parametrize("kill", [PBS.job_kill, PBS.job_kill_force])
@pytest.mark.usefixtures("sim")
def test_killing_unknown_job_fails(kill):
    with pytest.raises(
        QQError, match="Failed to kill job '42': qdel: Unknown Job Id 42.pbs1.qqsim"
    ):
        kill("42")
