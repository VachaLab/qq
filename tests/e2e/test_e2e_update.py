# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Updating qq while jobs are running.

A running qq reads its files again whenever it uses a module for the first time,
from the directory it was started from. If an update replaces these files, the job
crashes. These scenarios build real qq executables with PyInstaller, install them
with the real installers into the home directory of the simulated cluster, and
update qq while a job is running. Every `qq` command, including `qq run` in the
job, is found like in a new shell of the user: through the shell configuration
written by the installer.

The executables are built from the current source code under different versions.
Like real releases, they differ in their files, so a job reading the files of
another version crashes. qq 0.15.0 is installed with the installer of qq v0.15,
which put qq into ~/.qq/qq and replaced it in place when updating.
"""

import fcntl
import getpass
import importlib.util
import os
import re
import shutil
import subprocess
import sys
import tarfile
from pathlib import Path

import pytest

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.skipif(
        shutil.which("curl") is None, reason="the installers require curl"
    ),
]

REPO = Path(__file__).resolve().parents[2]
LEGACY_LIBRARY = REPO / "tests" / "installation" / "legacy" / "lib-0.15.0.sh"
# the simulator replaces PATH while a test runs; the installers and PyInstaller need the real one
HOST_PATH = os.environ.get("PATH", os.defpath)

_spec = importlib.util.spec_from_file_location(
    "qq_installation_build", REPO / "scripts" / "installation" / "build.py"
)
assert _spec is not None and _spec.loader is not None
build = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(build)

# versions of qq that are built, with extra modules that change the layout of their files
VERSIONS = {
    "0.15.0": [],
    "0.15.1": [
        "asyncio",
        "decimal",
        "email.mime.text",
        "http.server",
        "xml.dom.minidom",
    ],
    "0.15.2": ["csv", "ftplib", "imaplib", "smtplib", "wave", "zipfile"],
}

# versions installed before the job starts (with the installer of qq v0.15 if True),
# and the version installed while the job runs
UPDATES = {
    "from-v0.15": ([("0.15.0", True)], "0.15.1"),
    "to-newer": ([("0.15.1", False)], "0.15.2"),
    "to-older": ([("0.15.1", False), ("0.15.2", False)], "0.15.1"),
    "same-version": ([("0.15.1", False)], "0.15.1"),
}


def _install_before_job(installation: Installation, update: str) -> tuple[str, str]:
    """Install the versions of an update scenario; returns the old and the new version."""
    before, new = UPDATES[update]
    for version, legacy in before:
        installation.install(version, legacy=legacy)
    return before[-1][0], new


# stand-in for `qq` on PATH: a new shell of the user finds qq through the shell
# configuration written by the installer (including the copy on the scratch)
QQ_FROM_SHELL = """#!{tools}/bash
qq="$(env -i HOME="$HOME" USER="$USER" PATH="{tools}" \\
    {tools}/bash -c '. "$HOME/.qq/env.bash" >/dev/null 2>&1; type -P qq')"
exec "$qq" "$@"
"""


def _build_release(directory: Path, version: str, extra_modules: list[str]) -> None:
    """Build qq with PyInstaller and pack it like a release."""
    source = directory / "source"
    shutil.copytree(
        REPO / "src",
        source / "src",
        ignore=shutil.ignore_patterns("__pycache__", "*.egg-info"),
    )
    (source / "src" / "qq_lib" / "_version.py").write_text(
        f'__version__ = version = "{version}"\n'
        f"__version_tuple__ = version_tuple = {tuple(map(int, version.split('.')))}\n"
        "__commit_id__ = commit_id = None\n"
    )
    spec, count = re.subn(
        r"^(\s*hiddenimports=)(.*),$",
        lambda match: f"{match[1]}{match[2]} + {extra_modules!r},",
        (REPO / "qq.spec").read_text(),
        flags=re.MULTILINE,
    )
    assert count == 1, "qq.spec changed, update this test"
    (source / "qq.spec").write_text(spec)
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "PyInstaller",
            "--noconfirm",
            "--log-level",
            "WARN",
            "--distpath",
            str(directory / "dist"),
            "--workpath",
            str(directory / "build"),
            "qq.spec",
        ],
        cwd=source,
        # without PYTHONPATH and similar settings of the user, e.g. from loaded modules,
        # which can make PyInstaller import packages built for another Python
        env={
            name: value
            for name, value in os.environ.items()
            if not name.startswith("PYTHON")
        }
        | {"PATH": HOST_PATH},
        capture_output=True,
        text=True,
        check=False,
    )

    if result.returncode != 0:
        pytest.fail(
            f"building qq {version} with PyInstaller failed:\n{result.stdout}{result.stderr}",
            pytrace=False,
        )

    bundle = directory / "dist" / "qq"
    (bundle / "VERSION").write_text(f"{version}\n")
    with tarfile.open(directory / "qq-release.tar.gz", "w:gz") as archive:
        archive.add(bundle, arcname="qq")
    shutil.rmtree(directory / "build")
    shutil.rmtree(source)


@pytest.fixture(scope="session")
def releases(tmp_path_factory) -> dict[str, Path]:
    """Directories with the releases of the built versions, shared by all test workers."""
    root = tmp_path_factory.getbasetemp()
    if os.environ.get("PYTEST_XDIST_WORKER"):
        root = root.parent
    root = root / "qq-releases"
    root.mkdir(exist_ok=True)
    with (root / ".lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        for version, extra_modules in VERSIONS.items():
            directory = root / version
            if not (directory / "qq-release.tar.gz").exists():
                shutil.rmtree(directory, ignore_errors=True)
                directory.mkdir()
                _build_release(directory, version, extra_modules)
    return {version: root / version for version in VERSIONS}


class Installation:
    """qq installed into the home directory of the simulated cluster."""

    def __init__(self, sim, tmp_path: Path, releases: dict[str, Path], shared: bool):
        self.sim = sim
        self.tmp_path = tmp_path
        self.releases = releases
        self.shared = shared
        self.scratch = tmp_path / "scratch"
        self.scratch.mkdir()

    def install(self, version: str, legacy: bool = False) -> None:
        """Install a version with its installer, like a user updating qq."""
        config = self.tmp_path / "cluster.sh"
        config.write_text(
            'QQ_CLUSTER="test"\n'
            f'QQ_MAIN_HOME="{self.sim.home}"\n'
            f'QQ_HOMES=("{self.sim.home}")\n'
            f"QQ_SHARED_BUNDLE={'true' if self.shared else 'false'}\n"
            "QQ_SSH_HOSTS=()\n"
        )
        library = LEGACY_LIBRARY if legacy else build.LIBRARY
        installer = build.build_script(config, "install", version, library)
        # the scratch directory of qq v0.15 was the copy itself
        scratch = self.scratch / "qq" if legacy else self.scratch
        result = subprocess.run(
            ["bash", "-c", installer, "qq-install.sh"],
            env={
                "HOME": str(self.sim.home),
                "USER": getpass.getuser(),
                "PATH": HOST_PATH,
                "QQ_RELEASE_BASE_URL": f"file://{self.releases[version]}",
                "QQ_SCRATCH_DIR": str(scratch),
            },
            capture_output=True,
            text=True,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
            timeout=300,
            check=False,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        tools = Path(self.sim.env["PATH"].split(os.pathsep)[1])
        launcher = self.sim.bin_dir / "qq"
        launcher.write_text(QQ_FROM_SHELL.format(tools=tools))
        launcher.chmod(0o755)

    def executable(self, version: str, legacy: bool = False) -> Path:
        """
        The qq executable a job runs with when started with this version current:
        the copy on the scratch if qq is shared, the installation in the home otherwise.
        """
        if self.shared:
            directory = (
                self.scratch / "qq"
                if legacy
                else self.scratch / ".qq" / "versions" / version
            )
        else:
            directory = (
                self.sim.home / ".qq" / "qq"
                if legacy
                else self.sim.home / ".qq" / "versions" / version
            )
        return (directory / "qq").resolve()


def log_of(directory: Path, job_id: str) -> str:
    """The qq log of the job with the given ID, found among the files of the jobs."""
    for path in directory.rglob("*.qqout"):
        text = path.read_text(errors="replace")
        if f"Initializing job '{job_id}'" in text:
            return text
    raise AssertionError(f"no log of job '{job_id}' in {directory}")


@pytest.fixture
def installation(sim, tmp_path, releases) -> Installation:
    return Installation(sim, tmp_path, releases, shared=False)


@pytest.fixture
def shared_installation(sim, tmp_path, releases) -> Installation:
    """qq shared by the home directories and copied to the scratch, like on Metacentrum."""
    return Installation(sim, tmp_path, releases, shared=True)


def crashes(directory: Path) -> list[str]:
    """Signs of a crashed qq in the files of a job."""
    found = []
    for path in directory.rglob("*"):
        if path.is_file() and path.suffix in (".out", ".err", ".qqout"):
            text = path.read_text(errors="replace")
            for sign in ("Traceback", "Failed to execute script", "zlib.error"):
                if sign in text:
                    found.append(f"{path.name}: {sign}\n{text}")
    return found


def logs(directory: Path) -> str:
    return "\n".join(
        path.read_text(errors="replace")
        for path in sorted(directory.rglob("*"))
        if path.is_file() and path.suffix in (".out", ".err", ".qqout")
    )


ENDINGS = {
    # script ending, expected state, expected exit code of the job (None: not checked)
    "success": ("exit 0", "finished", 0),
    "failure": ("exit 3", "failed", 3),
    "kill": ("exit 0", "killed", None),
}


def _job_through_update(sim, qq, script, job_dir, installation, update, ending):
    end, state, exit_code = ENDINGS[ending]
    old, new = _install_before_job(installation, update)
    script(job_dir, f"echo started\nqqsim-barrier hold\necho continued\n{end}")
    job_id = qq("submit", "job.sh", cwd=job_dir).job_id()
    sim.wait_for_barrier("hold", timeout=60)

    installation.install(new)

    assert qq("--version", cwd=job_dir).stdout.strip() == new
    if ending == "kill":
        assert qq("kill", "-y", cwd=job_dir).exit_code == 0
    else:
        sim.open_barrier("hold")
    sim.wait_until_idle(timeout=60)

    assert crashes(job_dir) == []
    assert list(qq("info", "--brief", cwd=job_dir).states().values()) == [state]
    if exit_code is not None:
        assert sim.job(job_id).returncode == exit_code
    # the job was run by the old version from start to end, from its own directory
    assert f"v{old}] Initializing" in logs(job_dir)
    before, _ = UPDATES[update]
    executable = installation.executable(old, legacy=before[-1][1])
    assert f"Running with qq from '{executable}'." in log_of(job_dir, job_id)
    if new != old:
        assert f"v{new}] Initializing" not in logs(job_dir)


@pytest.mark.parametrize("ending", list(ENDINGS))
@pytest.mark.parametrize("update", list(UPDATES))
def test_running_job_is_not_affected_by_update(
    sim, qq, script, job_dir, installation, update, ending
):
    _job_through_update(sim, qq, script, job_dir, installation, update, ending)


@pytest.mark.parametrize("cluster", ["pbs"], indirect=True)
@pytest.mark.parametrize("ending", list(ENDINGS))
@pytest.mark.parametrize("update", list(UPDATES))
def test_running_job_is_not_affected_by_update_with_qq_on_scratch(
    sim, qq, script, job_dir, shared_installation, update, ending
):
    _job_through_update(sim, qq, script, job_dir, shared_installation, update, ending)

    before, new = UPDATES[update]
    old, legacy = before[-1]
    scratch = shared_installation.scratch
    old_copy = scratch / "qq" if legacy else scratch / ".qq" / "versions" / old
    assert (old_copy / "VERSION").read_text() == f"{old}\n"
    assert (scratch / ".qq" / "versions" / new / "VERSION").read_text() == f"{new}\n"


@pytest.mark.parametrize("update", list(UPDATES))
def test_loop_job_continues_with_the_new_version(
    sim, qq, script, job_dir, installation, update
):
    old, new = _install_before_job(installation, update)
    script(
        job_dir,
        'echo "$QQ_LOOP_CURRENT" > "$QQ_ARCHIVE_NEXT.dat"\n'
        '[ "$QQ_LOOP_CURRENT" = 1 ] && qqsim-barrier hold\n'
        "exit 0",
        "job-type loop",
        "loop-end 2",
    )
    qq("submit", "job.sh", cwd=job_dir)
    sim.wait_for_barrier("hold", timeout=60)

    installation.install(new)
    sim.open_barrier("hold")
    sim.wait_until_idle(timeout=60)

    assert crashes(job_dir) == []
    jobs = sim.jobs()
    assert len(jobs) == 2
    assert [job.returncode for job in jobs] == [0, 0]
    assert set(qq("info", "--brief", cwd=job_dir).states().values()) == {"finished"}
    # the first cycle was run by the old version, the second one by the new version
    log = logs(job_dir)
    assert f"v{old}] Initializing job '{jobs[0].id}'" in log
    assert f"v{new}] Initializing job '{jobs[1].id}'" in log
    # each cycle runs from the directory of its version, never through ~/.qq/current
    before, _ = UPDATES[update]
    old_executable = installation.executable(old, legacy=before[-1][1])
    new_executable = installation.executable(new)
    assert f"Running with qq from '{old_executable}'." in log_of(job_dir, jobs[0].id)
    assert f"Running with qq from '{new_executable}'." in log_of(job_dir, jobs[1].id)
