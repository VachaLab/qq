# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from dataclasses import replace

import pytest
from qqsim import Simulator, Timing, default_pbs_cluster


@pytest.fixture
def job_dir(tmp_path):
    directory = tmp_path / "job"
    directory.mkdir()
    return directory


@pytest.fixture
def write_script(job_dir):
    def write(body: str, name: str = "job.sh"):
        script = job_dir / name
        script.write_text(f"#!/bin/bash\n{body}\n")
        script.chmod(0o755)
        return name

    return write


def test_job_runs_its_script_and_records_the_exit_status(sim, job_dir, write_script):
    script = write_script(f"echo $PBS_JOBID > {job_dir}/id.txt\nexit 7")

    sim.run(["qsub", "-q", "cpu", script], cwd=job_dir)
    job = sim.wait_for("1", "F")

    assert job.exit_status == 7
    assert (job_dir / "id.txt").read_text() == "1.pbs1.qqsim\n"


def test_job_environment_has_pbs_variables_and_qsub_variables(
    sim, job_dir, write_script
):
    script = write_script(f"env > {job_dir}/env.txt")

    sim.run(
        [
            "qsub",
            "-q",
            "cpu",
            "-l",
            "ncpus=1,mem=1gb,scratch_local=1gb",
            "-v",
            "MY_VAR=hello",
            script,
        ],
        cwd=job_dir,
    )
    job = sim.wait_for("1", "F")

    env = dict(
        line.split("=", 1)
        for line in (job_dir / "env.txt").read_text().splitlines()
        if "=" in line
    )
    assert env["MY_VAR"] == "hello"
    assert env["PBS_JOBID"] == "1.pbs1.qqsim"
    assert env["PBS_O_WORKDIR"] == str(job_dir)
    assert env["SCRATCHDIR"] == job.scratch_dir
    assert env["PATH"] == sim.env["PATH"]


def test_job_without_scratch_has_no_scratchdir(sim, job_dir, write_script):
    script = write_script(f'echo "${{SCRATCHDIR:-none}}" > {job_dir}/scratch.txt')

    sim.run(["qsub", "-q", "cpu", "-l", "ncpus=1,mem=1gb", script], cwd=job_dir)
    sim.wait_for("1", "F")

    assert (job_dir / "scratch.txt").read_text() == "none\n"


def test_joined_output_is_delivered_when_the_job_completes(sim, job_dir, write_script):
    script = write_script("echo to-stdout\necho to-stderr >&2")
    sim.pause("complete")

    sim.run(["qsub", "-q", "cpu", "-j", "eo", "-e", "result.log", script], cwd=job_dir)
    sim.wait_for("1", "E")
    assert not (job_dir / "result.log").exists()

    sim.resume("complete")
    sim.wait_for("1", "F")
    assert (job_dir / "result.log").read_text() == "to-stdout\nto-stderr\n"


def test_output_to_unknown_host_is_not_delivered(sim, job_dir, write_script):
    script = write_script("echo hi")

    sim.run(
        [
            "qsub",
            "-q",
            "cpu",
            "-j",
            "eo",
            "-e",
            f"nowhere.example:{job_dir}/out.log",
            script,
        ],
        cwd=job_dir,
    )
    sim.wait_for("1", "F")

    assert not (job_dir / "out.log").exists()


@pytest.mark.parametrize(
    ("gate", "state", "script_started"), [("start", "Q", False), ("exec", "R", False)]
)
def test_gates_hold_jobs(sim, job_dir, write_script, gate, state, script_started):
    script = write_script("exit 0")
    sim.pause(gate)

    sim.run(["qsub", "-q", "cpu", script], cwd=job_dir)
    job = sim.wait_for("1", state)

    assert job.script_started is script_started
    sim.release("1", gate)
    assert sim.wait_for("1", "F").exit_status == 0


def test_released_job_passes_a_gate_while_others_wait(sim, job_dir, write_script):
    script = write_script("exit 0")
    sim.pause("start")
    sim.run(["qsub", "-q", "cpu", script], cwd=job_dir)
    sim.run(["qsub", "-q", "cpu", script], cwd=job_dir)

    sim.release("2", "start")

    sim.wait_for("2", "F")
    assert sim.job("1").state == "Q"


def test_barrier_keeps_a_job_running(sim, job_dir, write_script):
    script = write_script(f"qqsim-barrier go\necho done > {job_dir}/done.txt")
    sim.run(["qsub", "-q", "cpu", script], cwd=job_dir)

    sim.wait_for_barrier("go")
    assert sim.job("1").state == "R"
    assert not (job_dir / "done.txt").exists()

    sim.open_barrier("go")
    sim.wait_for("1", "F")
    assert (job_dir / "done.txt").exists()


def test_job_that_does_not_fit_stays_queued(sim, job_dir, write_script):
    script = write_script("exit 0")

    sim.run(["qsub", "-q", "cpu", "-l", "ncpus=64,mem=1gb", script], cwd=job_dir)
    sim.wait_for("1", "Q")

    assert "Insufficient amount of resource" in sim.job("1").comment


def test_jobs_share_a_node_until_it_is_full(sim, job_dir, write_script):
    script = write_script("qqsim-barrier hold")
    for _ in range(3):
        sim.run(["qsub", "-q", "cpu", "-l", "ncpus=6,mem=1gb", script], cwd=job_dir)

    sim.wait_for("1", "R")
    sim.wait_for("2", "R")
    assert sorted(sim.job(i).nodes[0] for i in ("1", "2")) == ["node1", "node2"]
    assert sim.job("3").state == "Q"

    sim.open_barrier("hold")
    sim.wait_until_idle()


@pytest.mark.parametrize(
    ("first_exit", "kind", "second_runs"),
    [
        (0, "afterok", True),
        (1, "afterok", False),
        (0, "afternotok", False),
        (1, "afternotok", True),
        (1, "afterany", True),
    ],
)
def test_dependencies(sim, job_dir, write_script, first_exit, kind, second_runs):
    first = write_script(f"exit {first_exit}", "first.sh")
    second = write_script(f"touch {job_dir}/second-ran", "second.sh")

    sim.pause("start")
    sim.run(["qsub", "-q", "cpu", first], cwd=job_dir)
    sim.run(["qsub", "-q", "cpu", "-W", f"depend={kind}:1", second], cwd=job_dir)
    assert sim.job("2").state == "H"
    sim.resume("start")

    sim.wait_for("2", "F")
    assert (job_dir / "second-ran").exists() is second_runs
    if not second_runs:
        assert "dependency" in sim.job("2").comment


def test_after_dependency_is_satisfied_when_the_job_starts(sim, job_dir, write_script):
    first = write_script("qqsim-barrier first", "first.sh")
    second = write_script("exit 0", "second.sh")

    sim.run(["qsub", "-q", "cpu", first], cwd=job_dir)
    sim.run(["qsub", "-q", "cpu", "-W", "depend=after:1", second], cwd=job_dir)

    sim.wait_for("2", "F")
    assert sim.job("1").state == "R"
    sim.open_barrier("first")


def test_qdel_of_queued_job_finishes_it_without_exit_status(sim, job_dir, write_script):
    script = write_script("exit 0")
    sim.pause("start")
    sim.run(["qsub", "-q", "cpu", script], cwd=job_dir)

    result = sim.run(["qdel", "1"], cwd=job_dir)

    assert result.returncode == 0
    job = sim.wait_for("1", "F")
    assert job.exit_status is None


@pytest.mark.parametrize(
    ("argv", "exit_status"), [(["qdel"], 256 + 15), (["qdel", "-W", "force"], 256 + 9)]
)
def test_qdel_of_running_job_kills_the_script(
    sim, job_dir, write_script, argv, exit_status
):
    script = write_script("qqsim-barrier never")
    sim.run(["qsub", "-q", "cpu", script], cwd=job_dir)
    sim.wait_for_barrier("never")

    sim.run([*argv, "1"], cwd=job_dir)

    assert sim.wait_for("1", "F").exit_status == exit_status


def test_qdel_sends_sigkill_after_the_kill_delay(
    qqsim_tools, tmp_path, job_dir, write_script
):
    cluster = replace(default_pbs_cluster(), timing=Timing(kill_delay=0.2))
    script = write_script("trap '' TERM\nwhile true; do sleep 0.05; done")
    with Simulator(cluster, root=tmp_path / "sim", tools_dir=qqsim_tools) as sim:
        sim.run(["qsub", "-q", "cpu", script], cwd=job_dir)
        sim.wait_for_script("1")

        sim.run(["qdel", "1"], cwd=job_dir)

        assert sim.wait_for("1", "F").exit_status == 256 + 9


def test_script_handling_sigterm_reports_its_own_exit_code(sim, job_dir, write_script):
    script = write_script("trap 'exit 143' TERM\nqqsim-barrier never & wait")
    sim.run(["qsub", "-q", "cpu", script], cwd=job_dir)
    sim.wait_for_barrier("never")

    sim.run(["qdel", "1"], cwd=job_dir)

    assert sim.wait_for("1", "F").exit_status == 143


@pytest.mark.parametrize(
    ("job_id", "message"),
    [
        ("99", "Unknown Job Id 99.pbs1.qqsim"),
        ("abc", "illegally formed job identifier: abc"),
        ("1.nowhere.qqsim", "cannot connect to server nowhere.qqsim"),
    ],
)
def test_qdel_rejects_invalid_jobs(sim, job_dir, job_id, message):
    result = sim.run(["qdel", job_id], cwd=job_dir)

    assert result.returncode != 0
    assert message in result.stderr


def test_qdel_rejects_finished_job(sim, job_dir, write_script):
    sim.run(["qsub", "-q", "cpu", write_script("exit 0")], cwd=job_dir)
    sim.wait_for("1", "F")

    result = sim.run(["qdel", "1"], cwd=job_dir)

    assert "Job has finished 1.pbs1.qqsim" in result.stderr


def test_qdel_rejects_job_of_another_user(sim, job_dir, write_script):
    sim.pause("start")
    sim.command(
        "qsub", ["-q", "cpu", write_script("exit 0")], job_dir, env={"USER": "alice"}
    )

    result = sim.run(["qdel", "1"], cwd=job_dir)

    assert "Unauthorized Request" in result.stderr
    assert sim.job("1").owner == "alice"


def test_expired_walltime_kills_the_job(sim, job_dir, write_script):
    sim.run(["qsub", "-q", "cpu", write_script("qqsim-barrier never")], cwd=job_dir)
    sim.wait_for_barrier("never")

    sim.expire_walltime("1")

    job = sim.wait_for("1", "F")
    assert job.exit_status == -29
    assert "walltime" in job.comment


def test_node_going_down_kills_its_jobs(sim, job_dir, write_script):
    sim.run(["qsub", "-q", "cpu", write_script("qqsim-barrier never")], cwd=job_dir)
    sim.wait_for_barrier("never")

    sim.set_node_state(sim.job("1").nodes[0], "down", kill_jobs=True)

    assert sim.wait_for("1", "F").exit_status == 256 + 9


def test_jobs_are_not_started_on_unusable_nodes(sim, job_dir, write_script):
    sim.set_node_state("node1", "offline")
    sim.set_node_state("node2", "down")

    sim.run(["qsub", "-q", "cpu", write_script("exit 0")], cwd=job_dir)

    assert sim.wait_for("1", "Q").state == "Q"
    sim.set_node_state("node2", "free")
    assert sim.wait_for("1", "F").nodes == ["node2"]


def test_history_is_forgotten_after_its_duration(sim, job_dir, write_script):
    sim.run(["qsub", "-q", "cpu", write_script("exit 0")], cwd=job_dir)
    sim.wait_for("1", "F")

    sim.set_history_duration(0)

    sim.core.wait_until(
        lambda: not sim.core.all_jobs(), 5, lambda: "the job is still known"
    )
    assert "Unknown Job Id" in sim.run(["qstat", "-fxw", "1"], cwd=job_dir).stderr


def test_realistic_timing_delays_each_stage(
    qqsim_tools, tmp_path, job_dir, write_script
):
    timing = Timing(queue_delay=0.3, start_delay=0.3, end_delay=0.3)
    cluster = replace(default_pbs_cluster(), timing=timing)
    with Simulator(cluster, root=tmp_path / "sim", tools_dir=qqsim_tools) as sim:
        sim.run(["qsub", "-q", "cpu", write_script("exit 0")], cwd=job_dir)
        states = [sim.job("1").state]
        for state in ("R", "E", "F"):
            states.append(sim.wait_for("1", state, timeout=5).state)

    assert states == ["Q", "R", "E", "F"]
