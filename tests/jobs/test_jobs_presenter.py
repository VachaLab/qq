# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
How qq jobs presents jobs in states the simulated batch system does not produce on
its own, built from the values PBS would report for them.
"""

from typing import TYPE_CHECKING

from rich.console import Console

from qq_lib.batch.pbs import PBS, PBSJob
from qq_lib.jobs.presenter import JobsPresenter

if TYPE_CHECKING:
    from qq_lib.batch.interface import BatchJobInterface


def _render(*jobs: dict[str, str]) -> str:
    """Render the table and statistics of qq jobs for jobs with the given qstat values."""
    batch_jobs: list[BatchJobInterface] = [
        PBSJob.from_dict(
            f"{i}.pbs1.qqsim",
            {
                "Job_Name": f"job{i}.sh",
                "Job_Owner": "user@frontend.qqsim",
                "queue": "cpu",
                "Resource_List.ncpus": "4",
                "Resource_List.ngpus": "1",
                "Resource_List.nodect": "1",
                "Resource_List.walltime": "24:00:00",
                "qtime": "Thu Jan  1 10:00:00 2026",
            }
            | job,
        )
        for i, job in enumerate(jobs, start=1)
    ]
    console = Console(width=200, record=True, color_system=None)
    presenter = JobsPresenter(PBS, batch_jobs, extra=False, all=True, server=None)
    console.print(presenter.create_jobs_info_panel(console))
    return console.export_text()


def test_suspended_job_shows_no_time():
    output = _render({"job_state": "S", "stime": "Thu Jan  1 10:05:00 2026"})

    row = next(line for line in output.splitlines() if "job1.sh" in line)
    # state, ID, user, name, queue, CPUs, GPUs, nodes, and nothing else
    assert row.replace("│", " ").split() == [
        "S",
        "1",
        "user",
        "job1.sh",
        "cpu",
        "4",
        "1",
        "1",
    ]


def test_resources_of_jobs_in_an_unknown_state_are_counted_separately():
    output = _render({"job_state": "Z"}, {"job_state": "R", "exec_host": "node1/0*4"})

    assert "Unknown" in output
    stats = output[output.index("Unknown") :].split("\n")[0].split()
    assert stats[1:4] == ["4", "1", "1"]


def test_long_list_of_nodes_is_shortened():
    nodes = "+".join(f"long-node-name-{i}/0*1" for i in range(5))

    output = _render({"job_state": "R", "exec_host": nodes})

    assert "long-node-name-0 + long-node-name-1 + lo…" in output
