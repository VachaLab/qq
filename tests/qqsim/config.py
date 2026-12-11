# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Configuration of a simulated cluster: servers, queues, nodes and timing.

A configuration is plain data. It can be built in Python or loaded from a TOML file
with the same structure (see `ClusterConfig.from_dict`).
"""

from dataclasses import dataclass, field, fields
from typing import TYPE_CHECKING, Any, Self

if TYPE_CHECKING:
    from pathlib import Path

# resources a node can have, besides boolean properties
NODE_SIZE_RESOURCES = (
    "mem",
    "gpu_mem",
    "scratch_local",
    "scratch_ssd",
    "scratch_shared",
)


@dataclass
class NodeConfig:
    """A compute node."""

    name: str
    ncpus: int = 8
    mem: str = "32gb"
    ngpus: int = 0
    gpu_mem: str | None = None
    scratch_local: str | None = "100gb"
    scratch_ssd: str | None = None
    scratch_shared: str | None = None
    # boolean node properties, reported as `resources_available.<property> = True`
    properties: list[str] = field(default_factory=list)
    # if set, only jobs from this queue can run on the node
    queue: str | None = None
    # node state: free, down, offline (PBS) or drain (Slurm)
    state: str = "free"
    comment: str | None = None
    # hardware threads per CPU core; Slurm on LUMI counts every thread as a CPU
    threads_per_core: int = 1


@dataclass
class QueueConfig:
    """A queue of a batch server."""

    name: str
    # "execution" or "route"
    kind: str = "execution"
    priority: int | None = None
    enabled: bool = True
    started: bool = True
    # default resources, reported as `resources_default.<name> = <value>`
    defaults: dict[str, str] = field(default_factory=dict)
    max_walltime: str | None = None
    max_nodes: int | None = None
    # access control lists; `None` disables the list
    acl_users: list[str] | None = None
    acl_groups: list[str] | None = None
    acl_hosts: list[str] | None = None
    # destination queues of a route queue, tried in order
    destinations: list[str] = field(default_factory=list)
    from_route_only: bool = False
    comment: str | None = None
    # Slurm: raw partition attributes overriding the generated ones (e.g. AllowAccounts)
    extra: dict[str, str] = field(default_factory=dict)


@dataclass
class ServerConfig:
    """A batch server with its queues and nodes."""

    name: str
    queues: list[QueueConfig]
    nodes: list[NodeConfig]
    default_queue: str
    # nodes are reachable as `<node>.<domain>`
    domain: str = "qqsim"


@dataclass
class Timing:
    """
    Delays (in seconds) of the simulated batch system.

    All delays are zero in the fast mode used by unit tests. The realistic mode
    makes jobs wait the way they do on a real cluster.
    """

    # minimal time a job spends queued before it can start
    queue_delay: float = 0.0
    # time between the job being marked as running and its script being started
    start_delay: float = 0.0
    # time between the script exiting and the job being completed
    end_delay: float = 0.0
    # time between SIGTERM and SIGKILL when a running job is killed
    kill_delay: float = 5.0

    @classmethod
    def fast(cls) -> Self:
        return cls()

    @classmethod
    def realistic(cls) -> Self:
        return cls(queue_delay=3.0, start_delay=2.0, end_delay=2.0, kill_delay=10.0)


# kinds of simulated clusters
KINDS = ("pbs", "slurm", "slurm-it4i", "slurm-lumi")


@dataclass
class ClusterConfig:
    """A complete simulated cluster."""

    servers: list[ServerConfig]
    # batch system: "pbs", "slurm", "slurm-it4i" (Karolina) or "slurm-lumi"
    kind: str = "pbs"
    # directories treated as shared storage (`df -l` fails for them)
    shared_roots: list[str] = field(default_factory=lambda: ["/"])
    # hosts reachable over ssh in addition to the nodes and the local machine
    extra_hosts: list[str] = field(default_factory=list)
    timing: Timing = field(default_factory=Timing.fast)
    # Slurm: accounts and QOS of users ("*" applies to every user)
    accounts: dict[str, list[str]] = field(default_factory=lambda: {"*": ["proj-1"]})
    qos: dict[str, list[str]] = field(default_factory=lambda: {"*": ["normal"]})
    # Slurm: jobs must name an account
    require_account: bool = False
    # Slurm: default memory per CPU in MB from slurm.conf (None: UNLIMITED)
    def_mem_per_cpu: int | None = None

    def __post_init__(self) -> None:
        if self.kind not in KINDS:
            raise ValueError(
                f"unknown cluster kind '{self.kind}', expected one of {KINDS}"
            )

    @property
    def is_slurm(self) -> bool:
        return self.kind.startswith("slurm")

    def accounts_of(self, user: str) -> list[str]:
        return self.accounts.get(user, self.accounts.get("*", []))

    def qos_of(self, user: str) -> list[str]:
        return self.qos.get(user, self.qos.get("*", []))

    @property
    def default_server(self) -> ServerConfig:
        return self.servers[0]

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Self:
        """
        Build a configuration from a dictionary, e.g. a parsed TOML file:

            kind = "pbs"
            shared_roots = ["/"]

            [timing]
            queue_delay = 3

            [[servers]]
            name = "pbs1.qqsim"
            default_queue = "default"

            [[servers.queues]]
            name = "default"
            max_walltime = "24:00:00"

            [[servers.nodes]]
            name = "node1"
            ncpus = 8
        """
        servers = [
            ServerConfig(
                name=s["name"],
                default_queue=s["default_queue"],
                domain=s.get("domain", "qqsim"),
                queues=[_build(QueueConfig, q) for q in s.get("queues", [])],
                nodes=[_build(NodeConfig, n) for n in s.get("nodes", [])],
            )
            for s in data["servers"]
        ]
        options = {
            k: data[k]
            for k in ("accounts", "qos", "require_account", "def_mem_per_cpu")
            if k in data
        }
        return cls(
            servers=servers,
            kind=data.get("kind", "pbs"),
            shared_roots=data.get("shared_roots", ["/"]),
            extra_hosts=data.get("extra_hosts", []),
            timing=_build(Timing, data.get("timing", {})),
            **options,
        )

    @classmethod
    def from_toml(cls, path: Path) -> Self:
        import tomllib

        with path.open("rb") as f:
            return cls.from_dict(tomllib.load(f))


def _build[T](cls: type[T], data: dict[str, Any]) -> T:
    """Construct a dataclass from a dictionary, rejecting unknown keys."""
    known = {f.name for f in fields(cls)}  # ty: ignore[invalid-argument-type]
    if unknown := set(data) - known:
        raise ValueError(f"unknown {cls.__name__} keys: {', '.join(sorted(unknown))}")
    return cls(**data)


def default_pbs_cluster() -> ClusterConfig:
    """
    A small PBS cluster used by default.

    Server `pbs1.qqsim` has CPU nodes `node1` and `node2` and a GPU node `gpu1`, a routing
    queue `default` that sends jobs to `cpu`, and a `gpu` queue limited to the GPU node.
    Server `pbs2.qqsim` is a second server with one node, for tests of `--server`.
    `frontend.qqsim` is an additional host reachable over ssh.
    """
    return ClusterConfig(
        servers=[
            ServerConfig(
                name="pbs1.qqsim",
                default_queue="default",
                queues=[
                    QueueConfig(
                        name="default",
                        kind="route",
                        destinations=["cpu"],
                        comment="Routing queue",
                    ),
                    QueueConfig(
                        name="cpu",
                        priority=50,
                        max_walltime="168:00:00",
                        defaults={"walltime": "24:00:00"},
                        from_route_only=False,
                    ),
                    QueueConfig(
                        name="gpu",
                        priority=75,
                        max_walltime="48:00:00",
                        defaults={"walltime": "24:00:00"},
                    ),
                ],
                nodes=[
                    NodeConfig(name="node1", ncpus=8, mem="32gb", scratch_ssd="50gb"),
                    NodeConfig(name="node2", ncpus=8, mem="32gb", scratch_ssd="50gb"),
                    NodeConfig(
                        name="gpu1",
                        ncpus=16,
                        mem="64gb",
                        ngpus=2,
                        gpu_mem="16gb",
                        properties=["cuda"],
                        queue="gpu",
                    ),
                ],
            ),
            ServerConfig(
                name="pbs2.qqsim",
                default_queue="default",
                queues=[
                    QueueConfig(
                        name="default",
                        max_walltime="24:00:00",
                        defaults={"walltime": "12:00:00"},
                    )
                ],
                nodes=[NodeConfig(name="m1", ncpus=4, mem="16gb")],
            ),
        ],
        extra_hosts=["frontend.qqsim"],
    )


def default_slurm_cluster(kind: str = "slurm-it4i") -> ClusterConfig:
    """
    A small Slurm cluster used by default for Slurm tests.

    For "slurm-it4i" (Karolina-like): partitions `qcpu`, `qcpu_long` and `qgpu`, 128-core
    CPU nodes `cn1` to `cn3` and a GPU node `acn1` with 8 GPUs reserved for `qgpu`. For
    "slurm-lumi": partitions `small`, `standard` and `small-g`, 128-core CPU nodes `nid001`
    to `nid003` and a GPU node `nid005`, all counting two hardware threads per core.
    The nodes are as large as the real ones because qq requests whole nodes by default.
    Jobs must name an account (`proj-1` for every user).
    """
    if kind == "slurm-lumi":
        queues = [
            QueueConfig(
                name="small",
                priority=1,
                max_walltime="72:00:00",
                max_nodes=4,
                defaults={"walltime": "01:00:00", "mem_per_cpu": "1000"},
            ),
            QueueConfig(
                name="standard",
                priority=1,
                max_walltime="48:00:00",
                defaults={"walltime": "00:15:00"},
            ),
            QueueConfig(name="small-g", priority=1, max_walltime="72:00:00"),
        ]
        nodes = [
            NodeConfig(
                name=f"nid00{i}",
                ncpus=128,
                mem="256gb",
                scratch_local=None,
                threads_per_core=2,
            )
            for i in (1, 2, 3)
        ] + [
            NodeConfig(
                name="nid005",
                ncpus=64,
                mem="512gb",
                ngpus=8,
                scratch_local=None,
                threads_per_core=2,
                queue="small-g",
                properties=["mi250"],
            ),
        ]
        name = "lumi.qqsim"
    else:
        queues = [
            QueueConfig(
                name="qcpu",
                priority=1,
                max_walltime="48:00:00",
                defaults={"walltime": "24:00:00"},
            ),
            QueueConfig(
                name="qcpu_long", priority=1, max_walltime="144:00:00", max_nodes=2
            ),
            QueueConfig(name="qgpu", priority=2, max_walltime="48:00:00"),
        ]
        nodes = [
            NodeConfig(
                name=f"cn{i}",
                ncpus=128,
                mem="256gb",
                scratch_local=None,
                properties=["amd"],
            )
            for i in (1, 2, 3)
        ] + [
            NodeConfig(
                name="acn1",
                ncpus=128,
                mem="1024gb",
                ngpus=8,
                scratch_local=None,
                queue="qgpu",
                properties=["amd", "a100"],
            ),
        ]
        name = "karolina.qqsim"
    return ClusterConfig(
        kind=kind,
        servers=[
            ServerConfig(
                name=name, queues=queues, nodes=nodes, default_queue=queues[0].name
            )
        ],
        require_account=kind != "slurm",
        def_mem_per_cpu=1000,
    )
