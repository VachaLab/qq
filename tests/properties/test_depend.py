# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab


import pytest
from qqsim import default_pbs_cluster, default_slurm_cluster

from qq_lib.batch.pbs import PBS
from qq_lib.batch.slurmit4i import SlurmIT4I
from qq_lib.batch.slurmlumi import SlurmLumi
from qq_lib.core.error import QQError
from qq_lib.properties.depend import Depend, DependType, filter_dependencies


@pytest.mark.parametrize(
    "input_str, expected_type",
    [
        ("after", DependType.AFTER_START),
        ("afterok", DependType.AFTER_SUCCESS),
        ("afternotok", DependType.AFTER_FAILURE),
        ("afterany", DependType.AFTER_COMPLETION),
    ],
)
def test_depend_type_from_str_valid_mappings(input_str, expected_type):
    result = DependType.from_str(input_str)
    assert result == expected_type
    assert isinstance(result, DependType)


@pytest.mark.parametrize(
    "invalid_str",
    [
        "after_fail",
        "after_ok",
        "AFTEROK",
        "after any",
        "unknown",
        "",
        " ",
        None,
        123,
        [],
        {},
    ],
)
def test_depend_type_from_str_invalid_inputs(invalid_str):
    with pytest.raises(QQError, match="Unknown dependency type"):
        DependType.from_str(invalid_str)


@pytest.mark.parametrize(
    "raw_depend, expected_type, expected_jobs",
    [
        ("after=12345", DependType.AFTER_START, ["12345"]),
        ("afterok=12345:67890", DependType.AFTER_SUCCESS, ["12345", "67890"]),
        (
            "afternotok=jobA:jobB:jobC",
            DependType.AFTER_FAILURE,
            ["jobA", "jobB", "jobC"],
        ),
        ("afterany=abcd", DependType.AFTER_COMPLETION, ["abcd"]),
    ],
)
def test_depend_init_valid_inputs(raw_depend, expected_type, expected_jobs):
    dep = Depend.from_str(raw_depend)

    assert dep.type == expected_type
    assert dep.jobs == expected_jobs
    assert isinstance(dep.jobs, list)
    assert all(isinstance(j, str) for j in dep.jobs)


@pytest.mark.parametrize(
    "raw_depend",
    [
        "after=",
        "afterok=:",
        "afternotok=::",
        "afterany=   ",
        "afterok=1234:",
        "afternotok=:1234",
    ],
)
def test_depend_init_empty_or_blank_jobs_raises(raw_depend):
    with pytest.raises(QQError, match="Missing job id"):
        Depend.from_str(raw_depend)


@pytest.mark.parametrize(
    "raw_depend",
    [
        "after",
        "=12345",
        "unknown=12345",
        "afterok",
        "",
        "=",
        "afterok=12345=6789",
    ],
)
def test_depend_init_invalid_inputs_raise(raw_depend):
    with pytest.raises(QQError, match="Could not parse dependency specification"):
        Depend.from_str(raw_depend)


@pytest.mark.parametrize(
    "raw, expected_types, expected_jobs",
    [
        (
            "after=111 afterok=222 afternotok=333\tafterany=444",
            [
                DependType.AFTER_START,
                DependType.AFTER_SUCCESS,
                DependType.AFTER_FAILURE,
                DependType.AFTER_COMPLETION,
            ],
            [["111"], ["222"], ["333"], ["444"]],
        ),
        (
            "after=1,afterok=2:6:8:11,afternotok=3,afterany=4",
            [
                DependType.AFTER_START,
                DependType.AFTER_SUCCESS,
                DependType.AFTER_FAILURE,
                DependType.AFTER_COMPLETION,
            ],
            [["1"], ["2", "6", "8", "11"], ["3"], ["4"]],
        ),
        (
            "after=1, afterok=2 afternotok=3 , afterany=4",
            [
                DependType.AFTER_START,
                DependType.AFTER_SUCCESS,
                DependType.AFTER_FAILURE,
                DependType.AFTER_COMPLETION,
            ],
            [["1"], ["2"], ["3"], ["4"]],
        ),
        (
            "after=1:2,afterok=3:4:5",
            [DependType.AFTER_START, DependType.AFTER_SUCCESS],
            [["1", "2"], ["3", "4", "5"]],
        ),
    ],
)
def test_from_depend_str_valid_inputs(raw, expected_types, expected_jobs):
    depends = Depend.multi_from_str(raw)

    assert len(depends) == len(expected_types)
    for dep, expected_type, expected_joblist in zip(
        depends, expected_types, expected_jobs
    ):
        assert isinstance(dep, Depend)
        assert dep.type == expected_type
        assert dep.jobs == expected_joblist


@pytest.mark.parametrize(
    "raw, expected_count",
    [
        ("after=1   afterok=2 , afternotok=3", 3),
        ("after=1,,,afterok=2", 2),
        (" after=123   ", 1),
        ("   after=123,   ", 1),
    ],
)
def test_from_depend_str_robust_splitting(raw, expected_count):
    depends = Depend.multi_from_str(raw)
    assert len(depends) == expected_count
    assert all(isinstance(dep, Depend) for dep in depends)


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "   ",
        ",,,",
        "   ,   ,",
    ],
)
def test_from_depend_str_empty_or_whitespace_input(raw):
    assert Depend.multi_from_str(raw) == []


@pytest.mark.parametrize(
    "raw",
    [
        "after=1 unknown=2",
        "after=1,invalid",
        "unknown=12345",
        "after=1,=",
        "afterok",
        "afterok=1234:",
    ],
)
def test_from_depend_str_invalid_entries_raise(raw):
    with pytest.raises(QQError, match="Could not parse dependency specification"):
        Depend.multi_from_str(raw)


@pytest.mark.parametrize(
    "dep_type, expected",
    [
        (DependType.AFTER_START, "after"),
        (DependType.AFTER_SUCCESS, "afterok"),
        (DependType.AFTER_FAILURE, "afternotok"),
        (DependType.AFTER_COMPLETION, "afterany"),
    ],
)
def test_dependtype_to_str_valid(dep_type, expected):
    assert dep_type.to_str() == expected


def test_depend_to_str_single_job():
    dep = Depend.from_str("after=12345")
    assert dep.to_str() == "after=12345"


def test_depend_to_str_multiple_jobs():
    dep = Depend.from_str("afterok=123:456:789")
    assert dep.to_str() == "afterok=123:456:789"


def test_depend_to_str_all_depend_types():
    data = [
        ("after=1", "after=1"),
        ("afterok=2", "afterok=2"),
        ("afternotok=3", "afternotok=3"),
        ("afterany=4:5", "afterany=4:5"),
    ]
    for raw, expected in data:
        dep = Depend.from_str(raw)
        assert dep.to_str() == expected


@pytest.fixture(params=["pbs", "slurm-it4i", "slurm-lumi"])
def qqsim_cluster(request):
    if request.param == "pbs":
        return default_pbs_cluster()
    return default_slurm_cluster(request.param)


BATCH_SYSTEMS = {"pbs": PBS, "slurm-it4i": SlurmIT4I, "slurm-lumi": SlurmLumi}


def _submit(sim, directory, body: str) -> str:
    """Submit a plain job directly to the simulated batch system and return its ID."""
    script = directory / "job.sh"
    script.write_text(f"#!/bin/bash\n{body}\n")
    script.chmod(0o755)
    if sim.cluster.kind == "pbs":
        argv = ["qsub", "-q", "cpu", "job.sh"]
    else:
        queue = "qcpu" if sim.cluster.kind == "slurm-it4i" else "small"
        argv = ["sbatch", "-A", "proj-1", "-p", queue, "job.sh"]
    response = sim.command(argv[0], argv[1:], directory)
    assert response.code == 0, response.stderr
    return response.stdout.split()[-1]


def test_dependencies_on_jobs_the_batch_system_does_not_track_are_dropped(
    sim, tmp_path
):
    running = _submit(sim, tmp_path, "qqsim-barrier running")
    finished = _submit(sim, tmp_path, "exit 0")
    sim.wait_for_barrier("running")
    sim.wait_for(finished, "F")
    # the batch system forgets finished jobs
    if sim.cluster.kind == "pbs":
        sim.set_history_duration(0)
    else:
        sim.set_min_job_age(0)
    deps = [
        Depend(DependType.AFTER_SUCCESS, [running, finished, "999999"]),
        Depend(DependType.AFTER_START, [running]),
        Depend(DependType.AFTER_COMPLETION, [finished]),
    ]

    result = filter_dependencies(BATCH_SYSTEMS[sim.cluster.kind], deps)

    assert result == [
        Depend(DependType.AFTER_SUCCESS, [running]),
        Depend(DependType.AFTER_START, [running]),
    ]
    sim.open_barrier("running")


def test_no_dependencies_are_filtered_to_none():
    assert filter_dependencies(PBS, []) == []
