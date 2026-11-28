# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from datetime import datetime, timedelta

import pytest
import yaml
from qqjob import job_in_state, submitted_id, write_script
from qqsim import default_pbs_cluster, default_slurm_cluster

from qq_lib.core.config import CFG


@pytest.fixture
def qqsim_cluster(request):
    return getattr(request, "param", None) or default_pbs_cluster()


@pytest.fixture
def four_jobs(sim, qq, tmp_path):
    """Jobs of the current user in the states finished, failed, running and queued."""
    job_in_state(sim, qq, tmp_path / "a", "finished")
    job_in_state(sim, qq, tmp_path / "b", "failed")
    job_in_state(sim, qq, tmp_path / "c", "running")
    job_in_state(sim, qq, tmp_path / "d", "queued")
    yield
    sim.open_barrier("c")


def _job_rows(result):
    """The rows of the job table: the state code, the short job ID and the other columns."""
    return {
        row[1]: row
        for row in result.rows()
        if len(row[0]) == 1 and row[1].split(".")[0].isdigit()
    }


@pytest.mark.usefixtures("four_jobs")
def test_unfinished_jobs_are_listed(qq, tmp_path):
    result = qq("jobs", cwd=tmp_path)

    assert result.exit_code == 0
    rows = _job_rows(result)
    assert sorted(rows) == ["3", "4"]
    assert rows["3"][:8] == ["R", "3", rows["3"][2], "job.sh", "cpu", "1", "0", "1"]
    assert rows["3"][-3] == "node1"
    assert rows["4"][0] == "Q"
    assert result.rows()[-1][:7] == ["Jobs", "R", "1", "Q", "1", "Σ", "2"]


@pytest.mark.usefixtures("four_jobs")
def test_all_jobs_are_listed_with_exit_codes(qq, tmp_path):
    result = qq("jobs", "--all", cwd=tmp_path)

    rows = _job_rows(result)
    assert sorted(rows) == ["1", "2", "3", "4"]
    assert (rows["1"][0], rows["1"][-1]) == ("F", "0")
    assert (rows["2"][0], rows["2"][-1]) == ("X", "3")
    assert "Exit" in result.rows()[0]


@pytest.mark.usefixtures("four_jobs")
def test_extra_information(qq, tmp_path):
    result = qq("jobs", "-e", cwd=tmp_path)

    assert f"Input directory: {tmp_path / 'c'}" in result.text
    assert f"Input directory: {tmp_path / 'd'}" in result.text


@pytest.mark.usefixtures("four_jobs")
def test_jobs_as_yaml(qq, tmp_path):
    result = qq("jobs", "--yaml", "-a", cwd=tmp_path)

    documents = list(yaml.safe_load_all(result.stdout.replace("\n\n", "\n---\n")))
    assert sorted(d["Job_Name"] for d in documents if d) == ["job.sh"] * 4


def test_jobs_of_another_user(sim, qq, tmp_path):
    job_in_state(sim, qq, tmp_path / "mine", "queued")
    sim.command(
        "qsub",
        ["-q", "cpu", "-N", "theirs", "job.sh"],
        tmp_path / "mine",
        env={"USER": "alice"},
    )

    mine = qq("jobs", cwd=tmp_path)
    theirs = qq("jobs", "-u", "alice", cwd=tmp_path)

    assert [row[3] for row in _job_rows(mine).values()] == ["job.sh"]
    assert [row[3] for row in _job_rows(theirs).values()] == ["theirs"]


def test_queued_job_shows_its_estimated_start(sim, qq, tmp_path):
    job_id = job_in_state(sim, qq, tmp_path / "job", "queued")
    sim.set_estimate(job_id, datetime.now() + timedelta(hours=3, minutes=1), ["node2"])

    result = qq("jobs", cwd=tmp_path)

    assert "node2 in 03:0" in result.text


def test_jobs_on_another_server(sim, qq, tmp_path):
    write_script(tmp_path / "job", "", "queue default", "ncpus 1")
    sim.pause("start")
    job_id = submitted_id(qq("submit", "-s", "second", "job.sh", cwd=tmp_path / "job"))
    job_in_state(sim, qq, tmp_path / "local", "queued")

    result = qq("jobs", "-s", "second", cwd=tmp_path)

    # jobs on other servers are shown with their full IDs
    assert list(_job_rows(result)) == [job_id]


@pytest.mark.usefixtures("sim")
def test_no_jobs(qq, tmp_path):
    result = qq("jobs", cwd=tmp_path)

    assert result.exit_code == 0
    assert result.logged("No jobs found.")


def test_batch_system_that_does_not_respond(sim, qq, tmp_path):
    sim.set_server_reachable("pbs1.qqsim", False)

    result = qq("jobs", cwd=tmp_path)

    assert result.exit_code == CFG.exit_codes.default
    assert any(line.startswith("ERROR") for line in result.log)


@pytest.mark.parametrize("qqsim_cluster", [default_slurm_cluster()], indirect=True)
def test_jobs_on_slurm(sim, qq, tmp_path):
    ids = []
    for name, body in (("a", "exit 2"), ("b", "qqsim-barrier b")):
        write_script(tmp_path / name, body, "queue qcpu", "account proj-1", "ncpus 2")
        ids.append(submitted_id(qq("submit", "job.sh", cwd=tmp_path / name)))
    sim.wait_for(ids[0], "F")
    sim.wait_for_barrier("b")

    result = qq("jobs", "-a", cwd=tmp_path)

    header = result.rows()[0]
    assert "%CPU" not in header
    rows = _job_rows(result)
    assert (rows["1"][0], rows["1"][-1]) == ("X", "2")
    assert (rows["2"][0], rows["2"][5]) == ("R", "2")
    sim.open_barrier("b")


@pytest.mark.parametrize(
    ("cpupercent", "mem", "cpu", "memory"),
    [
        (150, "512mb", "150", "50"),
        (70, "2gb", "70", "200"),
        # usage that is fine for CPUs, but close to the limit for memory
        (85, "973mb", "85", "95"),
    ],
)
def test_resource_usage_of_running_jobs(
    sim, qq, tmp_path, cpupercent, mem, cpu, memory
):
    job_id = job_in_state(sim, qq, tmp_path / "job", "running", "mem 1gb")
    sim.set_usage(job_id, cpupercent=cpupercent, mem=mem)

    row = _job_rows(qq("jobs", cwd=tmp_path))["1"]

    assert row[-2:] == [cpu, memory]
    sim.open_barrier("job")


def test_long_names_are_shortened(sim, qq, tmp_path):
    name = "a_job_with_a_rather_long_name.sh"
    write_script(
        tmp_path / "job",
        "qqsim-barrier job",
        "queue cpu",
        "ncpus 1",
        name=name,
    )
    qq("submit", name, cwd=tmp_path / "job")
    sim.wait_for_barrier("job")

    row = _job_rows(qq("jobs", cwd=tmp_path))["1"]

    assert f"{name[:20]}…" in row
    sim.open_barrier("job")


def test_job_killed_before_it_started_has_no_nodes(sim, qq, tmp_path):
    job_id = job_in_state(sim, qq, tmp_path / "job", "queued")
    qq("kill", "-y", cwd=tmp_path / "job")
    sim.wait_for(job_id, "F")

    row = _job_rows(qq("jobs", "--all", cwd=tmp_path))["1"]

    assert "node1" not in " ".join(row)
