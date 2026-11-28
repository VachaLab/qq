# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Finding where a job runs with Navigator and reading its files there, as the official
qq scripts do.
"""

from qqjob import work_dir

from qq_lib.batch.interface import BatchInterface
from qq_lib.core.navigator import Navigator
from qq_lib.info import Informer


def test_running_job_has_a_destination(sim, submit, job_dir):
    job_id = submit(job_dir, "echo 'step 5' >&2\nqqsim-barrier job")
    sim.wait_for_barrier("job")
    informer = Informer.from_job_id(job_id)

    navigator = Navigator.from_informer(informer)

    assert navigator.has_destination()
    assert navigator.get_work_dir() == work_dir(job_dir)
    main_node = navigator.get_main_node()
    assert main_node is not None
    assert main_node == informer.info.main_node
    # what gmx-eta does to follow the progress of a simulation
    BatchSystem = BatchInterface.from_env_var_or_guess()
    stderr = BatchSystem.read_remote_file(
        main_node, work_dir(job_dir) / informer.info.stderr_file
    )
    assert "step 5" in stderr
    sim.open_barrier("job")


def test_queued_job_gets_a_destination_once_it_starts(sim, submit, job_dir):
    sim.pause("start")
    submit(job_dir, "qqsim-barrier job")
    navigator = Navigator(job_dir / "job.qqinfo")

    assert not navigator.has_destination()
    assert navigator.get_main_node() is None
    assert navigator.get_work_dir() is None

    sim.resume("start")
    sim.wait_for_barrier("job")
    navigator.update()

    assert navigator.has_destination()
    assert navigator.get_work_dir() == work_dir(job_dir)
    sim.open_barrier("job")
