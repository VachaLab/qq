# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import re

import pytest


@pytest.fixture
def job_dir(tmp_path):
    directory = tmp_path / "job"
    directory.mkdir()
    for name, body in (("ok.sh", "exit 0"), ("wait.sh", "qqsim-barrier wait")):
        script = directory / name
        script.write_text(f"#!/bin/bash\n{body}\n")
        script.chmod(0o755)
    return directory


def _attributes(block: str) -> dict[str, str]:
    return dict(
        line.strip().split(" = ", 1) for line in block.splitlines() if " = " in line
    )


def test_qstat_reports_a_running_job(sim, job_dir):
    sim.run(
        [
            "qsub",
            "-q",
            "cpu",
            "-N",
            "named",
            "-l",
            "ncpus=2,mem=2gb",
            "-v",
            "A=1,B=x\\,y",
            "wait.sh",
        ],
        cwd=job_dir,
    )
    sim.wait_for_barrier("wait")

    result = sim.run(["qstat", "-fxw", "1"], cwd=job_dir)

    assert result.returncode == 0
    assert result.stdout.startswith("Job Id: 1.pbs1.qqsim\n")
    attrs = _attributes(result.stdout)
    assert attrs["Job_Name"] == "named"
    assert attrs["job_state"] == "R"
    assert attrs["queue"] == "cpu"
    assert attrs["Resource_List.ncpus"] == "2"
    assert attrs["Resource_List.mem"] == "2gb"
    assert attrs["exec_host2"] == "node1.qqsim:15002/0*2"
    assert "Exit_status" not in attrs
    assert "A=1" in attrs["Variable_List"].split(",")
    sim.open_barrier("wait")


def test_qstat_escapes_commas_in_variable_list(sim, job_dir):
    sim.run(["qsub", "-q", "cpu", "-v", "PATHS='a,b'", "ok.sh"], cwd=job_dir)

    attrs = _attributes(sim.run(["qstat", "-fxw", "1"], cwd=job_dir).stdout)

    assert "PATHS=a\\,b" in attrs["Variable_List"]


def test_qstat_reports_finished_job_with_exit_status(sim, job_dir):
    sim.run(["qsub", "-q", "cpu", "ok.sh"], cwd=job_dir)
    sim.wait_for("1", "F")

    attrs = _attributes(sim.run(["qstat", "-fxw", "1.pbs1.qqsim"], cwd=job_dir).stdout)

    assert attrs["job_state"] == "F"
    assert attrs["Exit_status"] == "0"
    assert "obittime" in attrs


def test_qstat_without_history_rejects_finished_job(sim, job_dir):
    sim.run(["qsub", "-q", "cpu", "ok.sh"], cwd=job_dir)
    sim.wait_for("1", "F")

    result = sim.run(["qstat", "-fw", "1"], cwd=job_dir)

    assert result.returncode != 0
    assert "Job has finished" in result.stderr


def test_qstat_reports_errors_in_order_of_the_requested_jobs(sim, job_dir):
    sim.run(["qsub", "-q", "cpu", "ok.sh"], cwd=job_dir)
    sim.run(["qsub", "-q", "cpu", "ok.sh"], cwd=job_dir)

    # merge the streams like qq does when it lists jobs
    result = sim.run(
        ["bash", "-c", "stdbuf -oL -eL qstat -fxw 1 99 2 abc 2>&1"], cwd=job_dir
    )

    assert result.returncode != 0
    lines = [
        line
        for line in result.stdout.splitlines()
        if line.startswith(("Job Id", "qstat"))
    ]
    assert lines == [
        "Job Id: 1.pbs1.qqsim",
        "qstat: Unknown Job Id 99.pbs1.qqsim",
        "Job Id: 2.pbs1.qqsim",
        "qstat: illegally formed job identifier: abc",
    ]


def test_qstat_lists_jobs_of_a_user(sim, job_dir):
    sim.pause("start")
    sim.run(["qsub", "-q", "cpu", "ok.sh"], cwd=job_dir)
    sim.command("qsub", ["-q", "cpu", "ok.sh"], job_dir, env={"USER": "alice"})

    mine = sim.run(["qstat", "-fwtu", sim.env["USER"]], cwd=job_dir).stdout
    everyone = sim.run(["qstat", "-fwt"], cwd=job_dir).stdout

    assert re.findall(r"Job Id: (\S+)", mine) == ["1.pbs1.qqsim"]
    assert re.findall(r"Job Id: (\S+)", everyone) == ["1.pbs1.qqsim", "2.pbs1.qqsim"]


def test_qstat_lists_finished_jobs_only_with_history(sim, job_dir):
    sim.run(["qsub", "-q", "cpu", "ok.sh"], cwd=job_dir)
    sim.wait_for("1", "F")

    assert "Job Id" not in sim.run(["qstat", "-fwt"], cwd=job_dir).stdout
    assert "Job Id: 1.pbs1.qqsim" in sim.run(["qstat", "-fxwt"], cwd=job_dir).stdout


def test_qstat_lists_jobs_of_another_server(sim, job_dir):
    sim.run(["qsub", "-q", "default@pbs2.qqsim", "ok.sh"], cwd=job_dir)

    result = sim.run(["qstat", "-fxwt", "@pbs2.qqsim"], cwd=job_dir)

    assert re.findall(r"Job Id: (\S+)", result.stdout) == ["1.pbs2.qqsim"]


def test_qstat_fails_for_unreachable_server(sim, job_dir):
    sim.set_server_reachable("pbs1.qqsim", False)

    result = sim.run(["qstat", "-fxw", "1"], cwd=job_dir)

    assert result.returncode != 0
    assert result.stderr == "qstat: cannot connect to server pbs1.qqsim (errno=15010)\n"


def test_qstat_reports_held_job_with_dependency(sim, job_dir):
    sim.pause("start")
    sim.run(["qsub", "-q", "cpu", "ok.sh"], cwd=job_dir)
    sim.run(["qsub", "-q", "cpu", "-W", "depend=afterany:1", "ok.sh"], cwd=job_dir)

    attrs = _attributes(sim.run(["qstat", "-fxw", "2"], cwd=job_dir).stdout)

    assert attrs["job_state"] == "H"
    assert attrs["depend"] == "afterany:1.pbs1.qqsim@pbs1.qqsim"


def test_qstat_queues(sim, job_dir):
    sim.pause("start")
    sim.run(["qsub", "-q", "cpu", "ok.sh"], cwd=job_dir)

    result = sim.run(["qstat", "-Qfw"], cwd=job_dir)

    blocks = {
        b.splitlines()[0]: _attributes(b) for b in result.stdout.strip().split("\n\n")
    }
    assert set(blocks) == {"Queue: default", "Queue: cpu", "Queue: gpu"}
    assert blocks["Queue: default"]["queue_type"] == "Route"
    assert blocks["Queue: default"]["route_destinations"] == "cpu"
    assert blocks["Queue: cpu"]["state_count"].startswith("Transit:0 Queued:1 ")
    assert blocks["Queue: cpu"]["resources_default.walltime"] == "24:00:00"


def test_qstat_single_queue_and_unknown_queue(sim, job_dir):
    known = sim.run(["qstat", "-Qfw", "gpu@pbs1.qqsim"], cwd=job_dir)
    unknown = sim.run(["qstat", "-Qfw", "nonexistent"], cwd=job_dir)

    assert known.stdout.startswith("Queue: gpu\n")
    assert unknown.returncode != 0
    assert unknown.stderr == "qstat: Unknown queue nonexistent\n"


@pytest.mark.parametrize("argv", [["1"], ["-z", "1"]])
def test_qstat_rejects_unsupported_usage(sim, job_dir, argv):
    result = sim.run(["qstat", *argv], cwd=job_dir)

    assert result.returncode == 2


def test_pbsnodes_reports_assigned_resources(sim, job_dir):
    sim.run(
        ["qsub", "-q", "cpu", "-l", "ncpus=3,mem=4gb,scratch_local=1gb", "wait.sh"],
        cwd=job_dir,
    )
    sim.wait_for_barrier("wait")

    result = sim.run(["pbsnodes", "-a"], cwd=job_dir)

    blocks = {
        b.splitlines()[0]: _attributes(b) for b in result.stdout.strip().split("\n\n")
    }
    assert set(blocks) == {"node1", "node2", "gpu1"}
    assert blocks["node1"]["resources_assigned.ncpus"] == "3"
    assert blocks["node1"]["resources_assigned.mem"] == f"{4 * 1024**2}kb"
    assert blocks["node1"]["jobs"].startswith("1.pbs1.qqsim/")
    assert blocks["node2"]["resources_assigned.ncpus"] == "0"
    assert blocks["gpu1"]["queue"] == "gpu"
    assert blocks["gpu1"]["resources_available.cuda"] == "True"
    sim.open_barrier("wait")


@pytest.mark.parametrize(
    ("state", "reported"), [("down", "down"), ("offline", "offline")]
)
def test_pbsnodes_reports_node_state(sim, job_dir, state, reported):
    sim.set_node_state("node2", state)

    block = sim.run(["pbsnodes", "-v", "node2"], cwd=job_dir).stdout

    assert _attributes(block)["state"] == reported


def test_pbsnodes_full_node_is_job_busy(sim, job_dir):
    sim.run(["qsub", "-q", "cpu", "-l", "ncpus=8,mem=1gb", "wait.sh"], cwd=job_dir)
    sim.wait_for_barrier("wait")

    block = sim.run(["pbsnodes", "-v", "node1"], cwd=job_dir).stdout

    assert _attributes(block)["state"] == "job-busy"
    sim.open_barrier("wait")


def test_pbsnodes_other_server_and_unknown_node(sim, job_dir):
    other = sim.run(["pbsnodes", "-a", "-s", "pbs2.qqsim"], cwd=job_dir)
    unknown = sim.run(["pbsnodes", "-v", "nonexistent"], cwd=job_dir)

    assert other.stdout.startswith("m1\n")
    assert unknown.returncode != 0
    assert unknown.stderr == "pbsnodes: Unknown node nonexistent\n"
