# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import contextlib
from datetime import datetime
from pathlib import Path

import pytest
from rich.console import Console

from qq_lib.batch.pbs import PBS, PBSJob
from qq_lib.info.informer import Informer
from qq_lib.info.presenter import Presenter
from qq_lib.properties.info import Info
from qq_lib.properties.job_type import JobType
from qq_lib.properties.resources import Resources
from qq_lib.properties.states import NaiveState


def _render(
    naive_state: NaiveState,
    batch_state: str,
    exit_code: int | None,
    node: str = "node1.qqsim",
    resources: Resources | None = None,
    comment: str | None = None,
) -> str:
    """Render the full information panel of a job whose states are given."""
    info = Info(
        batch_system=PBS,
        qq_version="0.15.0",
        username="user",
        job_id="1.pbs1.qqsim",
        job_name="job.sh",
        script_name="job.sh",
        queue="cpu",
        job_type=JobType.STANDARD,
        input_machine="frontend.qqsim",
        input_dir=Path("/data/job"),
        job_state=naive_state,
        submission_time=datetime(2026, 1, 1, 10, 0),
        stdout_file="job.out",
        stderr_file="job.err",
        resources=resources or Resources(nnodes=1, ncpus=1),
        start_time=datetime(2026, 1, 1, 10, 1),
        main_node=node,
        all_nodes=[node],
        completion_time=datetime(2026, 1, 1, 10, 2)
        if naive_state in {NaiveState.FINISHED, NaiveState.FAILED, NaiveState.KILLED}
        else None,
        job_exit_code=exit_code,
    )
    informer = Informer(info)
    batch_info = {"job_state": batch_state, "Exit_status": str(exit_code or 0)}
    if comment:
        batch_info["comment"] = comment
    informer.set_batch_info(PBSJob.from_dict(info.job_id, batch_info))
    console = Console(width=120, record=True, color_system=None)
    console.print(Presenter(informer).create_full_info_panel(console))
    return console.export_text()


# states that the simulated batch system does not produce on its own
@pytest.mark.parametrize(
    ("naive_state", "batch_state", "exit_code", "message"),
    [
        (NaiveState.QUEUED, "S", None, "Job is suspended"),
        (NaiveState.RUNNING, "S", None, "Job is suspended"),
        (NaiveState.QUEUED, "W", None, "Job is waiting"),
        (NaiveState.FINISHED, "R", 0, "Job is finishing successfully"),
        (NaiveState.FAILED, "R", 3, "Job is failing [exit code: 3]"),
        (NaiveState.KILLED, "R", None, "Job is being killed"),
    ],
)
def test_rare_states(naive_state, batch_state, exit_code, message):
    output = _render(naive_state, batch_state, exit_code)

    assert message in output


@pytest.mark.parametrize(
    ("naive_state", "exit_code", "row"),
    [
        (NaiveState.FINISHED, 0, "Finished at:"),
        (NaiveState.FAILED, 3, "Failed at:"),
        (NaiveState.KILLED, None, "Killed at:"),
    ],
)
def test_history_names_how_the_job_ended(naive_state, exit_code, row):
    # the batch system already forgot the job
    output = _render(naive_state, "F", exit_code)

    assert row in output


def test_long_node_name_is_shown_whole():
    node = "runner" + "x" * 60 + ".cloudapp.net"

    output = _render(NaiveState.RUNNING, "R", None, node)

    # the name does not fit on one line, so it is wrapped, not cut
    assert f"on'{node}'" in "".join(output.replace("│", "").split())


def test_required_node_properties_are_shown():
    output = _render(
        NaiveState.QUEUED, "Q", None, resources=Resources(ncpus=1, props="^cl_two,ssd")
    )

    assert "cl_two:  false" in output
    assert "ssd:  true" in output


def test_comment_of_the_batch_system_is_shown_for_a_waiting_job():
    output = _render(
        NaiveState.QUEUED,
        "Q",
        None,
        comment="Not Running: Insufficient amount of ncpus",
    )

    assert "Not Running: Insufficient amount of ncpus" in output


def format_dir(path: Path, cwd: Path, max_length: int = 1000) -> str:
    """Format `path` as qq info --brief does in the working directory `cwd`."""
    cwd.mkdir(parents=True, exist_ok=True)
    with contextlib.chdir(cwd):
        return Presenter._format_dir(path, max_length)


@pytest.fixture
def home(tmp_path, monkeypatch):
    """A home directory inside tmp_path."""
    home_dir = tmp_path / "home" / "alice"
    home_dir.mkdir(parents=True)
    monkeypatch.setenv("HOME", str(home_dir))
    return home_dir


@pytest.mark.usefixtures("home")
def test_format_dir_same_as_cwd(tmp_path):
    assert format_dir(tmp_path / "jobs", cwd=tmp_path / "jobs") == "."


@pytest.mark.usefixtures("home")
def test_format_dir_below_cwd_is_relative(tmp_path):
    path = tmp_path / "jobs" / "LOWER" / "2_eq"

    assert format_dir(path, cwd=tmp_path / "jobs") == "LOWER/2_eq"


@pytest.mark.usefixtures("home")
def test_format_dir_sibling_of_cwd_walks_up(tmp_path):
    path = tmp_path / "jobs" / "b"

    assert format_dir(path, cwd=tmp_path / "jobs" / "a") == "../b"


def test_format_dir_home_itself(home, tmp_path):
    cwd = tmp_path / "a" / "b" / "c" / "d" / "e"

    assert format_dir(home, cwd=cwd) == "~"


def test_format_dir_uses_home_when_shortest(home, tmp_path):
    cwd = tmp_path / "a" / "b" / "c" / "d" / "e"

    assert format_dir(home / "project", cwd=cwd) == "~/project"


@pytest.mark.usefixtures("home")
def test_format_dir_uses_absolute_when_shortest(tmp_path):
    cwd = tmp_path / "a" / "b" / "c" / "d" / "e"

    assert format_dir(Path("/x"), cwd=cwd) == "/x"


def test_format_dir_prefers_relative_over_home(home):
    assert format_dir(home / "project" / "run1", cwd=home / "project") == "run1"


@pytest.mark.usefixtures("home")
def test_format_dir_normalizes_path(tmp_path):
    path = tmp_path / "jobs" / "a" / ".." / "b" / "."

    assert format_dir(path, cwd=tmp_path / "jobs") == "b"


@pytest.mark.usefixtures("home")
def test_format_dir_relative_input_is_anchored_to_logical_cwd(tmp_path):
    assert format_dir(Path("a/b"), cwd=tmp_path / "jobs") == "a/b"


@pytest.mark.usefixtures("home")
def test_format_dir_shortens_long_path(tmp_path):
    cwd = tmp_path / "x" / "y" / "z"
    path = Path("/very/long/path/to/some/project/directory/with/runs/run3")

    assert format_dir(path, cwd=cwd, max_length=19) == "(...)/runs/run3"


@pytest.mark.usefixtures("home")
def test_format_dir_shortened_keeps_as_many_components_as_fit(tmp_path):
    cwd = tmp_path / "x" / "y" / "z"
    path = Path("/very/long/path/to/some/project/directory/with/runs/run3")

    result = format_dir(path, cwd=cwd, max_length=26)

    assert result == "(...)/with/runs/run3"
    assert len(result) <= 26


@pytest.mark.usefixtures("home")
def test_format_dir_shortened_keeps_last_component_even_if_too_long(tmp_path):
    cwd = tmp_path / "x" / "y" / "z"
    path = Path("/a/" + "b" * 50)

    assert format_dir(path, cwd=cwd, max_length=20) == f"(...)/{'b' * 50}"


@pytest.mark.usefixtures("home")
def test_format_dir_not_shortened_at_exact_length(tmp_path):
    path = tmp_path / "jobs" / "abcd"

    assert format_dir(path, cwd=tmp_path / "jobs", max_length=4) == "abcd"


def test_short_info_is_the_brief_info_and_deprecated():
    informer = Informer(
        Info(
            batch_system=PBS,
            qq_version="0.15.0",
            username="user",
            job_id="1.pbs1.qqsim",
            job_name="job.sh",
            script_name="job.sh",
            queue="cpu",
            job_type=JobType.STANDARD,
            input_machine="frontend.qqsim",
            input_dir=Path("/data/job"),
            job_state=NaiveState.FINISHED,
            submission_time=datetime(2026, 1, 1, 10, 0),
            stdout_file="job.out",
            stderr_file="job.err",
            resources=Resources(nnodes=1, ncpus=1),
            job_exit_code=0,
        )
    )
    informer.set_batch_info(
        PBSJob.from_dict("1.pbs1.qqsim", {"job_state": "F", "Exit_status": "0"})
    )
    presenter = Presenter(informer)

    with pytest.warns(DeprecationWarning, match="use get_brief_info instead"):
        short = presenter.get_short_info()  # ty: ignore[deprecated]

    assert short == presenter.get_brief_info()
