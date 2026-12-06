# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

from typing import TYPE_CHECKING, ClassVar, cast
lazy import getpass
lazy import os
lazy import shutil
lazy from pathlib import Path

from qq_lib.batch.slurmit4i import SlurmIT4I
from qq_lib.core.logger import get_logger
lazy from qq_lib.batch.slurm import Slurm
lazy from qq_lib.batch.slurmlumi.node import SlurmLumiNode
lazy from qq_lib.core.config import CFG
lazy from qq_lib.core.error import QQError
lazy from qq_lib.properties.resources import Resources

if TYPE_CHECKING:
    from qq_lib.properties.depend import Depend

logger = get_logger(__name__)


class SlurmLumi(SlurmIT4I):
    """
    Implementation of BatchInterface for Slurm on the LUMI supercomputer.
    """

    # all scratch directory types supported by SlurmLumi
    SUPPORTED_SCRATCHES: ClassVar[list[str]] = ["scratch", "flash"]

    @classmethod
    def env_name(cls) -> str:
        return "SlurmLumi"

    @classmethod
    def is_available(cls) -> bool:
        return shutil.which("lumi-allocations") is not None

    @classmethod
    def job_submit(
        cls,
        res: Resources,
        queue: str,
        script: Path,
        job_name: str,
        depend: list[Depend],
        env_vars: dict[str, str],
        account: str | None = None,
        server: str | None = None,
        remote_host: str | None = None,
    ) -> str:
        # set the 'lumi_scratch_type' env var to be able to decide in get_scratch_dir
        # whether to create a scratch directory on /scratch or on /flash
        if res.uses_scratch():
            assert res.work_dir is not None
            env_vars[CFG.env_vars.lumi_scratch_type] = res.work_dir

        return super().job_submit(
            res, queue, script, job_name, depend, env_vars, account, server, remote_host
        )

    @classmethod
    def create_work_dir_on_scratch(cls, job_id: str) -> Path:
        if not (account := os.environ.get(CFG.env_vars.slurm_job_account)):
            raise QQError(f"No account is defined for job '{job_id}'")

        # get the storage type (scratch or flash)
        if not (storage_type := os.environ.get(CFG.env_vars.lumi_scratch_type)):
            raise QQError(
                f"Environment variable '{CFG.env_vars.lumi_scratch_type}' is not defined. This is a bug, please report it"
            )

        user = getpass.getuser()

        # we attempt to create the scratch directory multiple times in different user directory;
        # if the user directory is already created but the user does not have permissions
        # to write into it, we append a number to the user's name and try creating a new directory
        last_exception = None
        for attempt in range(CFG.slurm_lumi_options.scratch_dir_attempts):
            user_component = (
                user if attempt == 0 else f"{user}{attempt + 1}"
            )  # appended number is 2 for the second attempt

            scratch = (
                Path(CFG.slurm_lumi_options.scratch_root)
                / storage_type
                / account.lower()
                / user_component
                / "qq-jobs"
                / f"job_{job_id}"
            )
            logger.debug(
                f"Creating directory '{scratch!s}' on '{storage_type}' storage."
            )

            try:
                scratch.mkdir(parents=True, exist_ok=True)
                return scratch
            except Exception as e:
                last_exception = e

        # if all attempts failed
        raise QQError(
            f"Could not create a working directory on {storage_type} for job '{job_id}' after {CFG.slurm_lumi_options.scratch_dir_attempts} attempts: {last_exception}"
        ) from last_exception

    @classmethod
    def get_nodes(cls, server: str | None = None) -> list[SlurmLumiNode]:  # ty: ignore[incompatible-method-override]
        nodes = Slurm.get_nodes(server)
        for node in nodes:
            node.__class__ = SlurmLumiNode

        return cast("list[SlurmLumiNode]", nodes)

    @classmethod
    def get_supported_work_dir_types(cls) -> list[str]:
        return cls.SUPPORTED_SCRATCHES + [
            "input_dir",
            "job_dir",  # same as input_dir
        ]

    @classmethod
    def _get_default_resources(cls) -> Resources:
        return Resources(
            nnodes=1,
            ncpus_per_node=128,
            mem_per_cpu="500mb",
            work_dir="scratch",
            walltime="1d",
        )
