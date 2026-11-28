# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import yaml
from qqjob import job_in_state


def _users_and_states(result):
    return sorted(
        (row[2], row[0])
        for row in result.rows()
        if len(row[0]) == 1 and row[1].isdigit()
    )


def test_jobs_of_all_users_are_listed(sim, qq, tmp_path):
    job_in_state(sim, qq, tmp_path / "done", "finished")
    job_in_state(sim, qq, tmp_path / "mine", "queued")
    sim.command(
        "qsub", ["-q", "cpu", "job.sh"], tmp_path / "mine", env={"USER": "alice"}
    )
    user = sim.env["USER"]

    unfinished = qq("stat", cwd=tmp_path)
    everything = qq("stat", "-a", cwd=tmp_path)

    assert unfinished.exit_code == 0
    assert _users_and_states(unfinished) == sorted([("alice", "Q"), (user, "Q")])
    assert _users_and_states(everything) == sorted(
        [("alice", "Q"), (user, "Q"), (user, "F")]
    )


def test_extra_information_and_yaml(sim, qq, tmp_path):
    job_in_state(sim, qq, tmp_path / "job", "queued")

    extra = qq("stat", "-e", cwd=tmp_path)
    as_yaml = qq("stat", "--yaml", cwd=tmp_path)

    assert f"Input directory: {tmp_path / 'job'}" in extra.text
    assert yaml.safe_load(as_yaml.stdout)["Job_Name"] == "job.sh"


def test_jobs_on_another_server(sim, qq, tmp_path):
    job_in_state(sim, qq, tmp_path / "local", "queued")

    result = qq("stat", "-s", "second", cwd=tmp_path)

    assert result.exit_code == 0
    assert result.logged("No jobs found.")


def test_batch_system_that_does_not_respond(sim, qq, tmp_path):
    sim.set_server_reachable("pbs1.qqsim", False)

    result = qq("stat", cwd=tmp_path)

    assert result.exit_code != 0
