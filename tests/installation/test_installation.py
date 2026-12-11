# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import contextlib
import importlib.util
import os
import pty
import select
import shutil
import signal
import subprocess
import tarfile
import time
from pathlib import Path

import pytest

SOURCE_DIR = Path(__file__).resolve().parents[2] / "scripts" / "installation"

_spec = importlib.util.spec_from_file_location(
    "qq_installation_build", SOURCE_DIR / "build.py"
)
assert _spec is not None and _spec.loader is not None
build = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(build)

VERSION = "1.2.3"
SCRIPT = "loop-eta"
SCRIPTS_WARNING = "The qq scripts are experimental"
CLEAN_PATH = "/usr/local/bin:/usr/bin:/bin"
START = "# >>> This block is managed by qq >>>"
END = "# <<< This block is managed by qq <<<"

pytestmark = pytest.mark.skipif(
    shutil.which("curl") is None, reason="the installers require curl"
)

needs_zsh = pytest.mark.skipif(
    shutil.which("zsh") is None, reason="zsh is not installed"
)
needs_fish = pytest.mark.skipif(
    shutil.which("fish") is None, reason="fish is not installed"
)
needs_rsync = pytest.mark.skipif(
    shutil.which("rsync") is None, reason="rsync is not installed"
)

# A stand-in for the qq executable. It prints the version from the VERSION file,
# the path given to `qq cd`, and its own location for `qq where`. Like the real one,
# it finds its files also when it is run through a link (as a qq script).
#
# `qq job LOG GO` stands in for a running qq job. Like the real qq, it finds the
# directory it was started from when it starts and reads its files from there again
# while it runs (PyInstaller reads every module the first time it is used). It waits
# until the file GO exists and then writes "ok" into LOG if its files are unchanged.
FAKE_QQ = """#!/bin/bash
here="$(cd "$(dirname "$(readlink -f "$0")")" && pwd)"
if [ -n "${_QQ_COMPLETE:-}" ]; then
    echo "# completion: ${_QQ_COMPLETE}"
    exit 0
fi
content() {
    find "$here" -type f ! -name REPLACED 2>/dev/null | sort | while IFS= read -r file; do
        printf '%s\\n' "$file"
        cat "$file"
    done | cksum
}
case "${1:-}" in
--version) cat "${here}/VERSION" ;;
cd) printf '%s\\n' "$2" ;;
where) printf '%s\\n' "$here" ;;
job)
    started="$(content)"
    printf '%s\\n' "$here" >"$2.started"
    while [ ! -e "$3" ]; do sleep 0.05; done
    if [ "$(content)" = "$started" ] && [ -x "${here}/qq" ]; then
        echo ok >"$2"
    else
        echo "files of ${here} changed" >"$2"
    fi
    ;;
*) echo "qq $*" ;;
esac
"""

LEGACY_BLOCK = """# >>> This block is managed by qq (v0.13.0) >>>
# This makes qq available for you on any computer using this directory as its HOME.
if [[ ":$PATH:" != *":{home}/qq:"* ]]; then
    export PATH="$PATH:{home}/qq"
fi
eval "$(_QQ_COMPLETE=bash_source qq)"
# <<< This block is managed by qq (v0.13.0) <<<
"""

LEGACY_PROFILE = """
# Load .bashrc for login shells
if [ -f ~/.bashrc ]; then
    . ~/.bashrc
fi
"""


def make_release(
    directory: Path, version: str = VERSION, with_scripts: bool = True
) -> str:
    """Create a fake qq release and return its base URL."""
    bundle = directory / "build" / "qq"
    (bundle / "_internal").mkdir(parents=True)
    (bundle / "_internal" / "data").write_text(f"data of qq {version}\n")
    (bundle / "VERSION").write_text(version + "\n")
    (bundle / "qq").write_text(FAKE_QQ)
    (bundle / "qq").chmod(0o755)
    if with_scripts:
        # like in the real bundle, the qq scripts are links to the qq executable
        (bundle / "scripts").mkdir()
        (bundle / "scripts" / SCRIPT).symlink_to(Path("..") / "qq")

    with tarfile.open(directory / "qq-release.tar.gz", "w:gz") as archive:
        archive.add(bundle, arcname="qq")
    return f"file://{directory}"


def make_bundle(path: Path, version: str = "0.13.0") -> None:
    """Create a fake qq installation directory."""
    (path / "_internal").mkdir(parents=True)
    (path / "_internal" / "data").write_text(f"data of qq {version}\n")
    (path / "VERSION").write_text(version + "\n")
    (path / "qq").write_text(FAKE_QQ)
    (path / "qq").chmod(0o755)


def make_scripts(
    tmp_path: Path,
    homes: list[Path],
    shared: bool = False,
    main_home: Path | None = None,
    version: str = VERSION,
    library: Path = build.LIBRARY,
) -> tuple[Path, Path]:
    """Build an installer and an uninstaller for a test cluster."""
    main = main_home or homes[0]
    config = tmp_path / "test.sh"
    config.write_text(
        'QQ_CLUSTER="test"\n'
        f'QQ_MAIN_HOME="{main}"\n'
        "QQ_HOMES=(" + " ".join(f'"{home}"' for home in homes) + ")\n"
        f"QQ_SHARED_BUNDLE={'true' if shared else 'false'}\n"
        "QQ_SSH_HOSTS=()\n"
    )
    scripts = tmp_path / f"scripts-{version}"
    scripts.mkdir(exist_ok=True)
    installer = scripts / "install.sh"
    uninstaller = scripts / "uninstall.sh"
    installer.write_text(build.build_script(config, "install", version, library))
    uninstaller.write_text(build.build_script(config, "uninstall", version, library))
    return installer, uninstaller


def run_script(
    script: Path, home: Path, url: str, *args: str, scratch: Path | None = None
) -> subprocess.CompletedProcess[str]:
    env = {
        "HOME": str(home),
        "USER": "tester",
        "PATH": os.environ["PATH"],
        "QQ_RELEASE_BASE_URL": url,
    }
    if scratch is not None:
        env["QQ_SCRATCH_DIR"] = str(scratch)
    return subprocess.run(
        ["bash", str(script), *args],
        env=env,
        capture_output=True,
        text=True,
        check=False,
        stdin=subprocess.DEVNULL,
        start_new_session=True,
        timeout=300,
    )


def run_shell(home: Path, *command: str) -> str:
    """Run a shell in a clean environment like a new session of the user."""
    result = subprocess.run(
        list(command),
        env={"HOME": str(home), "USER": "tester", "PATH": CLEAN_PATH, "TERM": "dumb"},
        capture_output=True,
        text=True,
        check=False,
        stdin=subprocess.DEVNULL,
        start_new_session=True,
        timeout=60,
    )
    return result.stdout


def run_in_terminal(
    command: list[str], env: dict[str, str], timeout: float
) -> int | None:
    """
    Run a command with a terminal as its controlling terminal.

    Returns the exit code, or None if the command did not finish in time.
    """
    pid, fd = pty.fork()
    if pid == 0:
        os.execvpe(command[0], command, env)

    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline:
            # the output has to be read, otherwise the command blocks on writing
            ready, _, _ = select.select([fd], [], [], 0.2)
            if ready:
                with contextlib.suppress(OSError):
                    os.read(fd, 4096)
            done, status = os.waitpid(pid, os.WNOHANG)
            if done:
                return os.waitstatus_to_exitcode(status)
        os.killpg(pid, signal.SIGKILL)
        os.waitpid(pid, 0)
        return None
    finally:
        os.close(fd)


def scratch_copy(scratch: Path, version: str = VERSION) -> Path:
    """The copy of a qq version in the scratch directory of a user."""
    return scratch / ".qq" / "versions" / version


def block_count(text: str) -> int:
    return text.count("# >>> This block is managed by qq")


@pytest.fixture
def home(tmp_path: Path) -> Path:
    path = tmp_path / "home"
    path.mkdir()
    return path


@pytest.fixture
def url(tmp_path: Path) -> str:
    release = tmp_path / "release"
    release.mkdir()
    return make_release(release)


def test_install_fresh_home(tmp_path, home, url):
    installer, _ = make_scripts(tmp_path, [home])

    result = run_script(installer, home, url)

    assert result.returncode == 0, result.stdout + result.stderr
    assert (
        home / ".qq" / "versions" / VERSION / "VERSION"
    ).read_text() == f"{VERSION}\n"
    assert (home / ".qq" / "current").readlink() == Path(f"versions/{VERSION}")
    assert not (home / ".qq" / "versions" / VERSION / "REPLACED").exists()
    assert not (home / ".qq" / "qq").exists()
    assert (home / ".qq" / "env.bash").is_file()
    for name in (".bashrc", ".profile"):
        content = (home / name).read_text()
        assert content.startswith(START)
        assert block_count(content) == 1
    assert not (home / ".bash_profile").exists()
    assert not (home / ".bash_login").exists()
    assert "BASH_VERSION" in (home / ".profile").read_text()
    assert not (home / ".zshrc").exists()
    assert not (home / ".zshenv").exists()
    assert not (home / ".config" / "fish").exists()
    assert "OK" in result.stdout


@pytest.mark.parametrize(
    ("command", "expected"),
    [
        (["bash", "-lc", "qq --version"], VERSION),
        (["bash", "-c", '. "$HOME/.bashrc"; qq --version'], VERSION),
        (["bash", "-ic", "qq --version"], VERSION),
        (["bash", "-ic", "type -t qq"], "function"),
        (["sh", "-lc", "echo ok"], "ok"),
    ],
)
def test_install_makes_qq_available(tmp_path, home, url, command, expected):
    installer, _ = make_scripts(tmp_path, [home])
    assert run_script(installer, home, url).returncode == 0

    assert run_shell(home, *command).strip() == expected


def test_install_qq_cd_changes_directory(tmp_path, home, url):
    installer, _ = make_scripts(tmp_path, [home])
    assert run_script(installer, home, url).returncode == 0
    target = tmp_path / "job"
    target.mkdir()

    output = run_shell(home, "bash", "-ic", f"qq cd {target} && pwd")

    assert output.strip() == str(target)


@pytest.mark.parametrize(
    "existing",
    [[".bash_profile"], [".bash_login"], [".bash_profile", ".bash_login"]],
)
def test_install_modifies_existing_bash_login_files(tmp_path, home, url, existing):
    for name in existing:
        (home / name).write_text("export LOGIN=1\n")
    installer, _ = make_scripts(tmp_path, [home])

    result = run_script(installer, home, url)

    assert result.returncode == 0, result.stdout + result.stderr
    for name in (".bash_profile", ".bash_login"):
        if name in existing:
            content = (home / name).read_text()
            assert content.startswith(START)
            assert content.endswith(f"{END}\n\nexport LOGIN=1\n")
        else:
            assert not (home / name).exists()
    # .profile is created even though bash does not read it here
    assert (home / ".profile").read_text().startswith(START)
    output = run_shell(home, "bash", "-lc", "echo $LOGIN; qq --version")
    assert output.split() == ["1", VERSION]


def test_install_keeps_profile_loaded_in_login_shells(tmp_path, home, url):
    (home / ".profile").write_text("export PROFILE=1\n")
    installer, _ = make_scripts(tmp_path, [home])

    assert run_script(installer, home, url).returncode == 0

    assert not (home / ".bash_profile").exists()
    output = run_shell(home, "bash", "-lc", "echo $PROFILE; qq --version")
    assert output.split() == ["1", VERSION]


def test_install_places_block_after_shebang(tmp_path, home, url):
    (home / ".bashrc").write_text("#!/bin/bash\nalias ll='ls -l'\n")
    installer, _ = make_scripts(tmp_path, [home])

    assert run_script(installer, home, url).returncode == 0

    lines = (home / ".bashrc").read_text().splitlines()
    assert lines[0] == "#!/bin/bash"
    assert lines[1] == START
    assert lines[-1] == "alias ll='ls -l'"


def test_install_is_idempotent(tmp_path, home, url):
    (home / ".bashrc").write_text("export A=1\n")
    (home / ".profile").write_text("export B=2\n")
    (home / ".bash_profile").write_text("export C=3\n")
    (home / ".bash_login").write_text("export D=4\n")
    installer, _ = make_scripts(tmp_path, [home])

    assert run_script(installer, home, url).returncode == 0
    first = {
        name: (home / name).read_text()
        for name in (".bashrc", ".bash_profile", ".bash_login", ".profile")
    }
    assert run_script(installer, home, url).returncode == 0
    second = {
        name: (home / name).read_text()
        for name in (".bashrc", ".bash_profile", ".bash_login", ".profile")
    }

    assert first == second


def test_install_works_with_early_return_in_bashrc(tmp_path, home, url):
    (home / ".bashrc").write_text("case $- in\n    *i*) ;;\n    *) return ;;\nesac\n")
    installer, _ = make_scripts(tmp_path, [home])

    result = run_script(installer, home, url)

    assert result.returncode == 0, result.stdout + result.stderr
    output = run_shell(home, "bash", "-c", '. "$HOME/.bashrc"; qq --version')
    assert output.strip() == VERSION


def test_install_keeps_symlinked_bashrc(tmp_path, home, url):
    real = tmp_path / "dotfiles" / "bashrc"
    real.parent.mkdir()
    real.write_text("export A=1\n")
    (home / ".bashrc").symlink_to(real)
    installer, _ = make_scripts(tmp_path, [home])

    assert run_script(installer, home, url).returncode == 0

    assert (home / ".bashrc").is_symlink()
    assert real.read_text().startswith(START)


def test_install_migrates_legacy_installation(tmp_path, home, url):
    make_bundle(home / "qq")
    (home / ".bashrc").write_text(
        "export A=1\n\n" + LEGACY_BLOCK.replace("{home}", str(home)) + "\n"
    )
    (home / ".profile").write_text(LEGACY_PROFILE)
    installer, _ = make_scripts(tmp_path, [home])

    result = run_script(installer, home, url)

    assert result.returncode == 0, result.stdout + result.stderr
    bashrc = (home / ".bashrc").read_text()
    assert "v0.13.0" not in bashrc
    assert block_count(bashrc) == 1
    assert bashrc.startswith(START)
    assert bashrc.endswith(f"{END}\n\nexport A=1\n")
    assert (home / ".profile").read_text().endswith(LEGACY_PROFILE)
    # jobs may still be running with the old installation
    assert (home / "qq" / "VERSION").read_text() == "0.13.0\n"
    assert (home / "qq" / "REPLACED").is_file()


def test_install_keeps_unrelated_qq_directory(tmp_path, home, url):
    (home / "qq").mkdir()
    (home / "qq" / "notes.txt").write_text("my own data\n")
    installer, _ = make_scripts(tmp_path, [home])

    result = run_script(installer, home, url)

    assert result.returncode == 0
    assert (home / "qq" / "notes.txt").is_file()
    assert "does not look like a qq installation" in result.stdout


def test_install_fails_on_incomplete_block(tmp_path, home, url):
    (home / ".bashrc").write_text(f"{START}\nexport A=1\n")
    installer, _ = make_scripts(tmp_path, [home])

    result = run_script(installer, home, url)

    assert result.returncode == 1
    assert "incomplete qq block" in result.stderr
    assert (home / ".bashrc").read_text() == f"{START}\nexport A=1\n"


def test_install_detects_qq_not_available(tmp_path, home, url):
    # PATH is reset after the qq block, so qq disappears in non-login shells
    (home / ".bashrc").write_text("export PATH=/usr/bin:/bin\n")
    make_bundle(home / "qq")
    installer, _ = make_scripts(tmp_path, [home])

    result = run_script(installer, home, url)

    assert result.returncode == 1
    assert "FAIL" in result.stdout
    # the old installation is kept if the new one does not work
    assert (home / "qq").is_dir()
    assert not (home / "qq" / "REPLACED").exists()


def test_install_version_mismatch_changes_nothing(tmp_path, home):
    release = tmp_path / "release"
    release.mkdir()
    url = make_release(release, version="9.9.9")
    installer, _ = make_scripts(tmp_path, [home])

    result = run_script(installer, home, url)

    assert result.returncode == 1
    assert "contains qq 9.9.9" in result.stderr
    assert list(home.iterdir()) == []


def test_install_missing_release_fails(tmp_path, home):
    installer, _ = make_scripts(tmp_path, [home])

    result = run_script(installer, home, f"file://{tmp_path}/nothing")

    assert result.returncode == 1
    assert "Could not download qq" in result.stderr
    assert list(home.iterdir()) == []


def test_install_skips_missing_home(tmp_path, home, url):
    missing = tmp_path / "missing"
    installer, _ = make_scripts(tmp_path, [home, missing])

    result = run_script(installer, home, url)

    assert result.returncode == 0
    assert f"Skipping {missing}" in result.stdout
    assert not missing.exists()
    assert (home / ".qq" / "current").is_dir()


def test_install_multiple_homes_separate_bundles(tmp_path, home, url):
    other = tmp_path / "storage"
    other.mkdir()
    installer, _ = make_scripts(tmp_path, [home, other, home])

    result = run_script(installer, home, url)

    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout.count(f"Setting up {home}...") == 1
    for path in (home, other):
        assert (path / ".qq" / "versions" / VERSION).is_dir()
        assert str(path / ".qq" / "current") in (path / ".qq" / "env.bash").read_text()
        assert run_shell(path, "bash", "-lc", "qq --version").strip() == VERSION
        assert run_shell(path, "bash", "-lc", "qq where").strip() == str(
            path / ".qq" / "versions" / VERSION
        )


def test_install_updates_bundle(tmp_path, home, url):
    installer, _ = make_scripts(tmp_path, [home])
    assert run_script(installer, home, url).returncode == 0
    new_release = tmp_path / "release-new"
    new_release.mkdir()
    new_url = make_release(new_release, version="1.2.4")
    new_installer, _ = make_scripts(tmp_path, [home], version="1.2.4")

    result = run_script(new_installer, home, new_url)

    assert result.returncode == 0, result.stdout + result.stderr
    assert (home / ".qq" / "current" / "VERSION").read_text() == "1.2.4\n"
    assert sorted(path.name for path in (home / ".qq").iterdir()) == [
        "current",
        "env.bash",
        "versions",
    ]
    # the previous version is kept for jobs that are still running with it
    assert sorted(path.name for path in (home / ".qq" / "versions").iterdir()) == [
        VERSION,
        "1.2.4",
    ]
    assert (home / ".qq" / "versions" / VERSION / "REPLACED").is_file()
    assert "1.2.4" in (home / ".qq" / "env.bash").read_text()
    assert run_shell(home, "bash", "-lc", "qq --version").strip() == "1.2.4"


def test_install_shared_bundle(tmp_path, url):
    main = tmp_path / "main"
    other = tmp_path / "other"
    main.mkdir()
    other.mkdir()
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    installer, uninstaller = make_scripts(
        tmp_path, [other], shared=True, main_home=main
    )

    result = run_script(installer, main, url, scratch=scratch)

    assert result.returncode == 0, result.stdout + result.stderr
    assert (main / ".qq" / "versions" / VERSION).is_dir()
    assert not (other / ".qq" / "versions").exists()
    assert not (other / ".qq" / "current").exists()
    assert str(main / ".qq" / "current") in (other / ".qq" / "env.bash").read_text()
    assert run_shell(other, "bash", "-lc", "qq where").strip() == str(
        scratch_copy(scratch)
    )

    result = run_script(uninstaller, main, url, scratch=scratch)

    assert result.returncode == 0, result.stdout + result.stderr
    assert not (scratch / ".qq").exists()
    assert not (main / ".qq").exists()
    assert not (other / ".qq").exists()


@needs_fish
def test_install_shared_bundle_fish(tmp_path, url):
    main = tmp_path / "main"
    other = tmp_path / "other"
    main.mkdir()
    other.mkdir()
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    installer, _ = make_scripts(tmp_path, [other], shared=True, main_home=main)

    result = run_script(installer, main, url, "--fish", scratch=scratch)

    assert result.returncode == 0, result.stdout + result.stderr
    assert run_shell(other, "fish", "-c", "qq where").strip() == str(
        scratch_copy(scratch)
    )


@needs_fish
def test_install_shared_bundle_fish_without_scratch(tmp_path, url):
    main = tmp_path / "main"
    main.mkdir()
    scratch = tmp_path / "scratch"
    installer, _ = make_scripts(tmp_path, [main], shared=True, main_home=main)

    result = run_script(installer, main, url, "--fish", scratch=scratch)

    assert result.returncode == 0, result.stdout + result.stderr
    assert run_shell(main, "fish", "-c", "qq where").strip() == str(
        main / ".qq" / "versions" / VERSION
    )


@needs_zsh
def test_install_shared_bundle_zsh(tmp_path, url):
    main = tmp_path / "main"
    other = tmp_path / "other"
    main.mkdir()
    other.mkdir()
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    installer, _ = make_scripts(tmp_path, [other], shared=True, main_home=main)

    result = run_script(installer, main, url, "--zsh", scratch=scratch)

    assert result.returncode == 0, result.stdout + result.stderr
    # non-interactive shells use qq directly, interactive shells the scratch copy
    bundle = str(main / ".qq" / "versions" / VERSION)
    assert run_shell(other, "zsh", "-c", "qq where").strip() == bundle
    assert run_shell(other, "zsh", "-ic", "qq where").strip() == str(
        scratch_copy(scratch)
    )


def test_install_shared_bundle_without_scratch(tmp_path, url):
    main = tmp_path / "main"
    main.mkdir()
    scratch = tmp_path / "scratch"
    installer, _ = make_scripts(tmp_path, [main], shared=True, main_home=main)

    result = run_script(installer, main, url, scratch=scratch)

    assert result.returncode == 0, result.stdout + result.stderr
    assert run_shell(main, "bash", "-lc", "qq where").strip() == str(
        main / ".qq" / "versions" / VERSION
    )


def test_install_shared_bundle_uses_scratch_of_user(tmp_path, url):
    main = tmp_path / "main"
    main.mkdir()
    installer, _ = make_scripts(tmp_path, [main], shared=True, main_home=main)

    result = run_script(installer, main, url)

    assert result.returncode == 0, result.stdout + result.stderr
    copy = f"/scratch/${{USER}}/.qq/versions/{VERSION}"
    assert f'"{copy}"' in (main / ".qq" / "env.bash").read_text()
    if shutil.which("fish") is not None:
        assert run_script(installer, main, url, "--fish").returncode == 0
        fish_conf = (main / ".config" / "fish" / "conf.d" / "qq.fish").read_text()
        assert f'"/scratch/$USER/.qq/versions/{VERSION}"' in fish_conf
        assert "${USER}" not in fish_conf


def test_install_shared_bundle_missing_main_home(tmp_path, home, url):
    installer, _ = make_scripts(
        tmp_path, [home], shared=True, main_home=tmp_path / "missing"
    )

    result = run_script(installer, home, url)

    assert result.returncode == 1
    assert "main home directory" in result.stderr
    assert list(home.iterdir()) == []


@needs_zsh
def test_install_zsh(tmp_path, home, url):
    (home / ".zshrc").write_text("autoload -Uz compinit\ncompinit\n")
    # the block in .zshenv must come after the user's own PATH settings
    (home / ".zshenv").write_text("export PATH=/usr/bin:/bin\n")
    target = tmp_path / "job"
    target.mkdir()
    installer, _ = make_scripts(tmp_path, [home])

    result = run_script(installer, home, url, "--zsh")

    assert result.returncode == 0, result.stdout + result.stderr
    assert "zsh (non-interactive)" in result.stdout
    zshrc = (home / ".zshrc").read_text()
    assert zshrc.startswith("autoload -Uz compinit\ncompinit\n\n")
    assert zshrc.endswith(f"{END}\n")
    zshenv = (home / ".zshenv").read_text()
    assert zshenv.startswith("export PATH=/usr/bin:/bin\n\n")
    assert zshenv.endswith(f"{END}\n")
    assert (home / ".qq" / "path.zsh").is_file()
    assert run_shell(home, "zsh", "-c", "qq --version").strip() == VERSION
    # non-interactive shells get qq, but not the shell function
    assert run_shell(home, "zsh", "-c", "whence -w qq").strip() == "qq: command"
    assert run_shell(home, "zsh", "-ic", f"qq cd {target} && pwd").strip() == str(
        target
    )


@needs_fish
def test_install_fish(tmp_path, home, url):
    target = tmp_path / "job"
    target.mkdir()
    installer, _ = make_scripts(tmp_path, [home])

    result = run_script(installer, home, url, "--fish")

    assert result.returncode == 0, result.stdout + result.stderr
    assert (home / ".config" / "fish" / "conf.d" / "qq.fish").is_file()
    assert run_shell(home, "fish", "-c", "qq --version").strip() == VERSION
    assert run_shell(home, "fish", "-c", f"qq cd {target}; and pwd").strip() == str(
        target
    )
    assert run_shell(home, "fish", "-c", "qq cd --help").strip() == "--help"


@pytest.mark.parametrize("args", [["--bash"], ["--zsh", "extra"], ["-x"]])
def test_install_rejects_unknown_options(tmp_path, home, url, args):
    installer, _ = make_scripts(tmp_path, [home])

    result = run_script(installer, home, url, *args)

    assert result.returncode == 1
    assert "Unknown option" in result.stderr
    assert list(home.iterdir()) == []


def test_uninstall_rejects_shell_options(tmp_path, home, url):
    _, uninstaller = make_scripts(tmp_path, [home])

    result = run_script(uninstaller, home, url, "--zsh")

    assert result.returncode == 1
    assert "Unknown option" in result.stderr


@pytest.mark.parametrize("help_option", ["-h", "--help"])
def test_scripts_print_help(tmp_path, home, url, help_option):
    installer, uninstaller = make_scripts(tmp_path, [home])

    assert "--zsh" in run_script(installer, home, url, help_option).stdout
    assert "--include-scripts" in run_script(installer, home, url, help_option).stdout
    assert "Removes qq" in run_script(uninstaller, home, url, help_option).stdout
    assert list(home.iterdir()) == []


@pytest.mark.parametrize(
    "files",
    [
        {},
        {".bashrc": "#!/bin/bash\n\nexport A=1\n", ".profile": "export B=2\n"},
        {
            ".bashrc": "\n\nexport A=1\n\n",
            ".bash_profile": ". ~/.bashrc\n",
            ".zshrc": "x=1\n",
            ".zshenv": "\nexport Y=2\n",
        },
        {".bash_profile": "", ".bash_login": "\n"},
    ],
)
def test_uninstall_restores_original_files(tmp_path, home, url, files):
    for name, content in files.items():
        (home / name).write_text(content)
    flags = [arg for arg in ("--zsh", "--fish") if shutil.which(arg[2:])]
    installer, uninstaller = make_scripts(tmp_path, [home])
    assert run_script(installer, home, url, *flags).returncode == 0

    result = run_script(uninstaller, home, url)

    assert result.returncode == 0, result.stdout + result.stderr
    for name in (
        ".bashrc",
        ".bash_profile",
        ".bash_login",
        ".profile",
        ".zshenv",
        ".zshrc",
    ):
        if name in files:
            assert (home / name).read_text() == files[name]
        else:
            assert not (home / name).exists()
    assert not (home / ".qq").exists()
    assert not (home / ".config" / "fish" / "conf.d" / "qq.fish").exists()


def test_uninstall_removes_legacy_installation(tmp_path, home, url):
    make_bundle(home / "qq")
    (home / ".bashrc").write_text(
        "export A=1\n\n" + LEGACY_BLOCK.replace("{home}", str(home)) + "\n"
    )
    (home / ".profile").write_text(LEGACY_PROFILE)
    (home / ".bash_profile").write_text(LEGACY_PROFILE + "export B=2\n")
    _, uninstaller = make_scripts(tmp_path, [home])

    result = run_script(uninstaller, home, url)

    assert result.returncode == 0, result.stdout + result.stderr
    assert (home / ".bashrc").read_text() == "export A=1\n"
    assert not (home / ".profile").exists()
    assert (home / ".bash_profile").read_text() == LEGACY_PROFILE + "export B=2\n"
    assert not (home / "qq").exists()


def test_uninstall_without_installation(tmp_path, home, url):
    (home / ".bashrc").write_text("export A=1\n")
    _, uninstaller = make_scripts(tmp_path, [home])

    result = run_script(uninstaller, home, url)

    assert result.returncode == 0, result.stdout + result.stderr
    assert (home / ".bashrc").read_text() == "export A=1\n"


@pytest.mark.parametrize(
    ("cluster", "action", "expected"),
    [
        ("generic", "install", "qq-install.sh"),
        ("generic", "uninstall", "qq-uninstall.sh"),
        ("metacentrum", "install", "qq-metacentrum-install.sh"),
        ("karolina", "uninstall", "qq-karolina-uninstall.sh"),
    ],
)
def test_build_script_name(cluster, action, expected):
    assert build.script_name(cluster, action) == expected


@pytest.mark.parametrize("version", ["", "v1.2.3", "1.2.3; rm -rf ~", "1.2.3\n"])
def test_build_script_rejects_invalid_version(version):
    with pytest.raises(ValueError, match="invalid qq version"):
        build.build_script(SOURCE_DIR / "clusters" / "generic.sh", "install", version)


def test_build_all(tmp_path):
    written = build.build_all(tmp_path, "0.14.0.dev2")

    names = sorted(path.name for path in written)
    clusters = sorted(path.stem for path in (SOURCE_DIR / "clusters").glob("*.sh"))
    assert len(names) == 2 * len(clusters)
    assert "qq-install.sh" in names
    assert "qq-metacentrum-uninstall.sh" in names
    for path in written:
        content = path.read_text()
        assert content.startswith("#!/usr/bin/env bash\n")
        assert 'QQ_VERSION="0.14.0.dev2"' in content
        assert os.access(path, os.X_OK)


def test_built_scripts_pass_shellcheck(tmp_path):
    shellcheck = shutil.which("shellcheck")
    assert shellcheck is not None, "shellcheck is missing, run 'uv sync --all-groups'"
    written = build.build_all(tmp_path, VERSION)

    result = subprocess.run(
        [shellcheck, "--severity=style", *map(str, written)],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stdout


def test_install_from_terminal_does_not_hang(tmp_path, home, url):
    installer, _ = make_scripts(tmp_path, [home])
    env = {
        "HOME": str(home),
        "USER": "tester",
        "PATH": os.environ["PATH"],
        "QQ_RELEASE_BASE_URL": url,
    }
    flags = [arg for arg in ("--zsh", "--fish") if shutil.which(arg[2:])]

    exit_code = run_in_terminal(["bash", str(installer), *flags], env, timeout=60)

    assert exit_code == 0


def test_install_without_scripts_does_not_make_them_available(tmp_path, home, url):
    installer, _ = make_scripts(tmp_path, [home])

    result = run_script(installer, home, url)

    assert result.returncode == 0, result.stdout + result.stderr
    assert (home / ".qq" / "current" / "scripts" / SCRIPT).is_symlink()
    assert (
        run_shell(home, "bash", "-lc", f"command -v {SCRIPT} || echo no").strip()
        == "no"
    )
    assert SCRIPTS_WARNING not in result.stdout


@pytest.mark.parametrize(
    "command",
    [
        ["bash", "-lc", f"{SCRIPT} --version"],
        ["bash", "-c", f'. "$HOME/.bashrc"; {SCRIPT} --version'],
        ["bash", "-ic", f"{SCRIPT} --version"],
    ],
)
def test_install_with_scripts_makes_them_available(tmp_path, home, url, command):
    installer, _ = make_scripts(tmp_path, [home])

    result = run_script(installer, home, url, "--include-scripts")

    assert result.returncode == 0, result.stdout + result.stderr
    assert "qq scripts" in result.stdout
    # the scripts are run by the qq executable
    assert run_shell(home, *command).strip() == VERSION
    assert run_shell(home, "bash", "-lc", "qq --version").strip() == VERSION


def test_install_with_scripts_warns_that_they_are_experimental(tmp_path, home, url):
    installer, _ = make_scripts(tmp_path, [home])

    result = run_script(installer, home, url, "--include-scripts")

    assert result.returncode == 0, result.stdout + result.stderr
    assert SCRIPTS_WARNING in result.stdout
    # the warning comes after the summary, so that it is not missed
    assert result.stdout.index(SCRIPTS_WARNING) > result.stdout.index("Summary")


def test_install_without_scripts_removes_them_from_path(tmp_path, home, url):
    installer, _ = make_scripts(tmp_path, [home])
    assert run_script(installer, home, url, "--include-scripts").returncode == 0

    result = run_script(installer, home, url)

    assert result.returncode == 0, result.stdout + result.stderr
    assert (
        run_shell(home, "bash", "-lc", f"command -v {SCRIPT} || echo no").strip()
        == "no"
    )
    assert run_shell(home, "bash", "-lc", "qq --version").strip() == VERSION


def test_uninstall_removes_scripts(tmp_path, home, url):
    installer, uninstaller = make_scripts(tmp_path, [home])
    assert run_script(installer, home, url, "--include-scripts").returncode == 0

    result = run_script(uninstaller, home, url)

    assert result.returncode == 0, result.stdout + result.stderr
    assert not (home / ".qq").exists()
    assert (
        run_shell(home, "bash", "-lc", f"command -v {SCRIPT} || echo no").strip()
        == "no"
    )


def test_install_with_scripts_from_release_without_them(tmp_path, home):
    release = tmp_path / "release"
    release.mkdir()
    url = make_release(release, with_scripts=False)
    installer, _ = make_scripts(tmp_path, [home])

    result = run_script(installer, home, url, "--include-scripts")

    assert result.returncode == 1
    assert "does not contain the qq scripts" in result.stderr
    assert list(home.iterdir()) == []


def test_install_shared_bundle_with_scripts(tmp_path, url):
    main = tmp_path / "main"
    other = tmp_path / "other"
    main.mkdir()
    other.mkdir()
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    installer, _ = make_scripts(tmp_path, [other], shared=True, main_home=main)

    result = run_script(installer, main, url, "--include-scripts", scratch=scratch)

    assert result.returncode == 0, result.stdout + result.stderr
    # the scripts are used from the copy on the scratch, like qq itself
    copy = scratch_copy(scratch)
    assert run_shell(other, "bash", "-lc", f"command -v {SCRIPT}").strip() == str(
        copy / "scripts" / SCRIPT
    )
    assert run_shell(other, "bash", "-lc", f"{SCRIPT} where").strip() == str(copy)


@needs_zsh
def test_install_zsh_with_scripts(tmp_path, home, url):
    installer, _ = make_scripts(tmp_path, [home])

    result = run_script(installer, home, url, "--zsh", "--include-scripts")

    assert result.returncode == 0, result.stdout + result.stderr
    assert run_shell(home, "zsh", "-c", f"{SCRIPT} --version").strip() == VERSION
    assert run_shell(home, "zsh", "-ic", f"{SCRIPT} --version").strip() == VERSION


@needs_fish
def test_install_fish_with_scripts(tmp_path, home, url):
    installer, _ = make_scripts(tmp_path, [home])

    result = run_script(installer, home, url, "--fish", "--include-scripts")

    assert result.returncode == 0, result.stdout + result.stderr
    assert run_shell(home, "fish", "-c", f"{SCRIPT} --version").strip() == VERSION


# ---------------------------------------------------------------------------
# Updating qq while jobs are running
#
# Updating qq must never break a job that is running. A running qq reads its files
# again while it runs, from the directory it was started from, so the installer must
# never change, move or remove the files of a version a job may still be using.
# The fake `qq job` (see FAKE_QQ) checks exactly that.
# ---------------------------------------------------------------------------

LEGACY_LIBRARY = Path(__file__).resolve().parent / "legacy" / "lib-0.15.0.sh"
# a replaced version of qq is kept for this long
KEEP_DAYS = 35


def make_legacy_scripts(
    tmp_path: Path,
    homes: list[Path],
    shared: bool = False,
    main_home: Path | None = None,
    version: str = "0.15.0",
) -> tuple[Path, Path]:
    """Build an installer and an uninstaller of qq v0.15, which used ~/.qq/qq."""
    directory = tmp_path / "legacy-installer"
    directory.mkdir(exist_ok=True)
    return make_scripts(directory, homes, shared, main_home, version, LEGACY_LIBRARY)


def install(
    tmp_path: Path,
    home: Path,
    version: str,
    *args: str,
    legacy: bool = False,
    homes: list[Path] | None = None,
    shared: bool = False,
    scratch: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    """
    Install a version of qq like a user would, with the installer of qq v0.15 if `legacy`.
    With `shared`, `home` is the main home directory and `homes` the other ones.
    """
    builder = make_legacy_scripts if legacy else make_scripts
    installer, _ = builder(
        tmp_path,
        homes or [home],
        shared=shared,
        main_home=home if shared else None,
        version=version,
    )
    directory = tmp_path / f"release-{version}"
    if directory.exists():
        url = f"file://{directory}"
    else:
        directory.mkdir()
        url = make_release(directory, version=version)
    result = run_script(installer, home, url, *args, scratch=scratch)
    assert result.returncode == 0, result.stdout + result.stderr
    return result


def clean_env(home: Path) -> dict[str, str]:
    return {"HOME": str(home), "USER": "tester", "PATH": CLEAN_PATH, "TERM": "dumb"}


class RunningJob:
    """
    A qq job running on a machine (see `qq job` in FAKE_QQ). It is started by running
    `qq` in a new shell in `home`, or directly by the path `qq` if `shell` is None.
    """

    def __init__(
        self,
        tmp_path: Path,
        home: Path,
        shell: str | None = "bash -lc",
        qq: str = "qq",
        name: str = "job",
    ):
        self.log = tmp_path / f"{name}.log"
        self.go = tmp_path / f"{name}.go"
        if shell is None:
            argv = [qq, "job", str(self.log), str(self.go)]
        else:
            argv = [*shell.split(), f"{qq} job {self.log} {self.go}"]
        self.process = subprocess.Popen(
            argv,
            env=clean_env(home),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            start_new_session=True,
        )
        started = Path(f"{self.log}.started")
        deadline = time.monotonic() + 30
        while not started.exists():
            assert self.process.poll() is None, self.process.communicate()[0]
            assert time.monotonic() < deadline, "the job did not start"
            time.sleep(0.05)
        # the directory of the version of qq the job runs with
        self.directory = Path(started.read_text().strip())

    def finish(self) -> str:
        """Let the job continue and return whether its files stayed unchanged."""
        self.go.touch()
        self.process.wait(timeout=30)
        return self.log.read_text().strip()


def age(path: Path, days: float) -> None:
    """Make a file look as if it was last modified `days` days ago."""
    then = time.time() - days * 24 * 3600
    os.utime(path, (then, then), follow_symlinks=False)


def content(directory: Path) -> dict[str, bytes]:
    """The files of a qq installation, without the REPLACED marker."""
    return {
        str(path.relative_to(directory)): path.read_bytes()
        for path in sorted(directory.rglob("*"))
        if path.is_file() and not path.is_symlink() and path.name != "REPLACED"
    }


def version_dirs(home: Path) -> list[str]:
    return sorted(path.name for path in (home / ".qq" / "versions").iterdir())


def qq_version(home: Path, shell: str = "bash -lc") -> str:
    return run_shell(home, *shell.split(), "qq --version").strip()


@pytest.mark.parametrize("qq", ["qq", SCRIPT])
def test_update_does_not_affect_running_jobs(tmp_path, home, qq):
    install(tmp_path, home, "1.0.0", "--include-scripts")
    old = home / ".qq" / "versions" / "1.0.0"
    before = content(old)
    job = RunningJob(tmp_path, home, qq=qq)
    assert job.directory == old

    install(tmp_path, home, "2.0.0", "--include-scripts")

    assert job.finish() == "ok"
    assert content(old) == before
    assert (old / "REPLACED").is_file()
    assert qq_version(home) == "2.0.0"
    assert (home / ".qq" / "current").readlink() == Path("versions/2.0.0")


def test_update_does_not_affect_jobs_started_from_any_shell(tmp_path, home):
    shells = ["bash -lc", "bash -ic", "bash -c"]
    flags = []
    if shutil.which("zsh"):
        shells += ["zsh -c", "zsh -ic"]
        flags.append("--zsh")
    if shutil.which("fish"):
        shells += ["fish -c"]
        flags.append("--fish")
    install(tmp_path, home, "1.0.0", *flags)
    jobs = []
    for number, shell in enumerate(shells):
        # plain `bash -c` reads no startup file, so it runs qq by its path on PATH
        qq = str(home / ".qq" / "current" / "qq") if shell == "bash -c" else "qq"
        jobs.append(RunningJob(tmp_path, home, shell, qq=qq, name=f"job{number}"))

    install(tmp_path, home, "2.0.0", *flags)

    for shell, job in zip(shells, jobs, strict=True):
        assert job.directory == home / ".qq" / "versions" / "1.0.0", shell
        assert job.finish() == "ok", shell


@pytest.mark.parametrize("include_scripts", [False, True])
def test_update_from_v015_does_not_affect_running_jobs(tmp_path, home, include_scripts):
    flags = ["--include-scripts"] if include_scripts else []
    install(tmp_path, home, "0.15.0", *flags, legacy=True)
    legacy = home / ".qq" / "qq"
    before = content(legacy)
    job = RunningJob(tmp_path, home)
    assert job.directory == legacy

    install(tmp_path, home, "0.15.1", *flags)

    assert job.finish() == "ok"
    # the installation of qq v0.15 is kept until no job can be using it
    assert content(legacy) == before
    assert (legacy / "REPLACED").is_file()
    assert version_dirs(home) == ["0.15.1"]
    assert qq_version(home) == "0.15.1"
    assert str(legacy) not in (home / ".qq" / "env.bash").read_text()
    if include_scripts:
        assert run_shell(home, "bash", "-lc", f"{SCRIPT} where").strip() == str(
            home / ".qq" / "versions" / "0.15.1"
        )


def test_update_from_before_v014_does_not_affect_running_jobs(tmp_path, home):
    make_bundle(home / "qq")
    (home / ".bashrc").write_text(LEGACY_BLOCK.replace("{home}", str(home)))
    (home / ".profile").write_text(LEGACY_PROFILE)
    before = content(home / "qq")
    job = RunningJob(tmp_path, home)
    assert job.directory == home / "qq"

    install(tmp_path, home, "1.0.0")

    assert job.finish() == "ok"
    assert content(home / "qq") == before
    assert (home / "qq" / "REPLACED").is_file()
    assert qq_version(home) == "1.0.0"


def test_reinstalling_the_same_version_changes_nothing(tmp_path, home):
    install(tmp_path, home, "1.0.0")
    current = home / ".qq" / "versions" / "1.0.0"
    inode = (current / "_internal" / "data").stat().st_ino
    job = RunningJob(tmp_path, home)

    result = install(tmp_path, home, "1.0.0")

    assert "qq 1.0.0 is already installed" in result.stdout
    assert job.finish() == "ok"
    assert (current / "_internal" / "data").stat().st_ino == inode
    assert not (current / "REPLACED").exists()
    assert version_dirs(home) == ["1.0.0"]


def test_downgrade_uses_the_kept_version_again(tmp_path, home):
    install(tmp_path, home, "1.0.0")
    install(tmp_path, home, "2.0.0")
    old = home / ".qq" / "versions" / "1.0.0"
    new = home / ".qq" / "versions" / "2.0.0"
    inode = (old / "_internal" / "data").stat().st_ino
    job = RunningJob(tmp_path, home)
    assert job.directory == new

    result = install(tmp_path, home, "1.0.0")

    assert "qq 1.0.0 is already installed" in result.stdout
    assert job.finish() == "ok"
    # the kept version is used as it is, not copied again
    assert (old / "_internal" / "data").stat().st_ino == inode
    assert not (old / "REPLACED").exists()
    assert (new / "REPLACED").is_file()
    assert qq_version(home) == "1.0.0"

    # and back again
    job = RunningJob(tmp_path, home, name="second")
    assert job.directory == old
    install(tmp_path, home, "2.0.0")

    assert job.finish() == "ok"
    assert not (new / "REPLACED").exists()
    assert (old / "REPLACED").is_file()
    assert qq_version(home) == "2.0.0"


@pytest.mark.parametrize(
    ("days", "removed"),
    [(1, False), (KEEP_DAYS - 0.1, False), (KEEP_DAYS + 0.1, True), (100, True)],
)
@pytest.mark.parametrize("next_version", ["3.0.0", "2.0.0"])
def test_replaced_version_is_removed_after_the_waiting_period(
    tmp_path, home, days, removed, next_version
):
    install(tmp_path, home, "1.0.0")
    install(tmp_path, home, "2.0.0")
    old = home / ".qq" / "versions" / "1.0.0"
    age(old / "REPLACED", days)

    result = install(tmp_path, home, next_version)

    assert old.exists() is not removed
    assert ("Removed qq 1.0.0" in result.stdout) is removed
    assert qq_version(home) == next_version
    # nothing is left behind by the removal
    assert not list((home / ".qq" / "versions").glob(".*"))


@pytest.mark.parametrize(
    ("days", "removed"), [(KEEP_DAYS - 0.1, False), (KEEP_DAYS + 0.1, True)]
)
def test_installation_of_v015_is_removed_after_the_waiting_period(
    tmp_path, home, days, removed
):
    install(tmp_path, home, "0.15.0", legacy=True)
    install(tmp_path, home, "0.15.1")
    age(home / ".qq" / "qq" / "REPLACED", days)

    install(tmp_path, home, "0.15.2")

    assert (home / ".qq" / "qq").exists() is not removed
    assert not list((home / ".qq").glob(".delete-*"))


@pytest.mark.parametrize(
    ("days", "removed"), [(KEEP_DAYS - 0.1, False), (KEEP_DAYS + 0.1, True)]
)
def test_installation_from_before_v014_is_removed_after_the_waiting_period(
    tmp_path, home, days, removed
):
    make_bundle(home / "qq")
    (home / ".bashrc").write_text(LEGACY_BLOCK.replace("{home}", str(home)))
    install(tmp_path, home, "1.0.0")
    age(home / "qq" / "REPLACED", days)

    install(tmp_path, home, "2.0.0")

    assert (home / "qq").exists() is not removed
    assert not list(home.glob(".delete-*"))


def test_current_version_is_never_removed(tmp_path, home):
    install(tmp_path, home, "1.0.0")
    install(tmp_path, home, "2.0.0")
    old = home / ".qq" / "versions" / "1.0.0"
    age(old / "REPLACED", 100)

    # going back to a version replaced long ago uses it again instead of removing it
    install(tmp_path, home, "1.0.0")

    assert qq_version(home) == "1.0.0"
    assert not (old / "REPLACED").exists()

    # a current version is never removed, even if it is marked as replaced
    (old / "REPLACED").write_text("by mistake\n")
    age(old / "REPLACED", 100)
    install(tmp_path, home, "1.0.0")

    assert qq_version(home) == "1.0.0"
    assert not (old / "REPLACED").exists()


def test_versions_not_marked_as_replaced_are_marked_and_kept(tmp_path, home):
    install(tmp_path, home, "1.0.0")
    # e.g. left behind by an installation interrupted after switching the version
    make_bundle(home / ".qq" / "versions" / "0.9.0", version="0.9.0")

    install(tmp_path, home, "2.0.0")

    marker = home / ".qq" / "versions" / "0.9.0" / "REPLACED"
    assert marker.is_file()
    assert time.time() - marker.stat().st_mtime < 3600
    assert version_dirs(home) == ["0.9.0", "1.0.0", "2.0.0"]


def test_old_versions_are_kept_if_the_installation_fails(tmp_path, home):
    install(tmp_path, home, "1.0.0")
    install(tmp_path, home, "2.0.0")
    age(home / ".qq" / "versions" / "1.0.0" / "REPLACED", 100)
    # qq disappears in non-login shells, so the check of the installation fails
    (home / ".bashrc").write_text("export PATH=/usr/bin:/bin\n")
    installer, _ = make_scripts(tmp_path, [home], version="3.0.0")
    directory = tmp_path / "release-3.0.0"
    directory.mkdir()

    result = run_script(installer, home, make_release(directory, version="3.0.0"))

    assert result.returncode == 1
    assert version_dirs(home) == ["1.0.0", "2.0.0", "3.0.0"]


def test_marking_is_renewed_when_qq_v015_was_made_current_again(tmp_path, home):
    install(tmp_path, home, "0.15.0", legacy=True)
    install(tmp_path, home, "0.15.1")
    legacy = home / ".qq" / "qq"
    age(legacy / "REPLACED", 100)
    # the installer of qq v0.15 makes ~/.qq/qq the current version again
    install(tmp_path, home, "0.15.0", legacy=True)
    assert qq_version(home) == "0.15.0"
    job = RunningJob(tmp_path, home)
    assert job.directory == legacy

    install(tmp_path, home, "0.15.2")

    assert job.finish() == "ok"
    assert legacy.is_dir()
    assert time.time() - (legacy / "REPLACED").stat().st_mtime < 3600
    assert (home / ".qq" / "versions" / "0.15.1" / "REPLACED").is_file()
    assert qq_version(home) == "0.15.2"


def test_leftovers_of_interrupted_installations_are_removed(tmp_path, home):
    install(tmp_path, home, "1.0.0")
    qq_dir = home / ".qq"
    versions = qq_dir / "versions"
    for name, days in ((".new-2.0.0-111", 2), (".new-2.0.0-222", 0)):
        make_bundle(versions / name, version="2.0.0")
        age(versions / name, days)
    (versions / ".delete-0.9.0-333").mkdir()
    (qq_dir / ".delete-qq-444").mkdir()
    (home / ".delete-qq-555").mkdir()
    (qq_dir / ".current-666").symlink_to("versions/1.0.0")
    age(qq_dir / ".current-666", 2)
    # an incomplete version directory cannot be in use and is replaced
    (versions / "2.0.0").mkdir()
    (versions / "2.0.0" / "VERSION").write_text("2.0.0\n")

    install(tmp_path, home, "2.0.0")

    assert (versions / "2.0.0" / "qq").is_file()
    assert qq_version(home) == "2.0.0"
    # an interrupted copy is removed after a day; a recent one may still be in progress
    assert sorted(path.name for path in versions.glob(".*")) == [".new-2.0.0-222"]
    assert not (qq_dir / ".delete-qq-444").exists()
    assert not (home / ".delete-qq-555").exists()
    assert not (qq_dir / ".current-666").is_symlink()


def test_update_does_not_affect_running_jobs_in_any_home(tmp_path, home):
    other = tmp_path / "storage"
    other.mkdir()
    install(tmp_path, home, "1.0.0", homes=[home, other])
    jobs = [RunningJob(tmp_path, path, name=path.name) for path in (home, other)]

    install(tmp_path, home, "2.0.0", homes=[home, other])

    for path, job in zip((home, other), jobs, strict=True):
        assert job.directory == path / ".qq" / "versions" / "1.0.0"
        assert job.finish() == "ok"
        assert qq_version(path) == "2.0.0"


@pytest.fixture
def main(tmp_path: Path) -> Path:
    """The home directory holding the shared qq."""
    path = tmp_path / "main"
    path.mkdir()
    return path


@pytest.fixture
def scratch(tmp_path: Path) -> Path:
    path = tmp_path / "scratch"
    path.mkdir()
    return path


def test_shared_update_does_not_affect_running_jobs(tmp_path, main, home, scratch):
    install(tmp_path, main, "1.0.0", shared=True, homes=[home], scratch=scratch)
    copy = scratch_copy(scratch, "1.0.0")
    before = content(copy)
    on_scratch = RunningJob(tmp_path, home, name="scratch")
    # e.g. a shell for which the copy could not be made
    in_home = RunningJob(
        tmp_path, home, shell=None, qq=str(main / ".qq" / "current" / "qq"), name="home"
    )
    assert on_scratch.directory == copy
    assert in_home.directory == main / ".qq" / "versions" / "1.0.0"

    install(tmp_path, main, "2.0.0", shared=True, homes=[home], scratch=scratch)
    # new jobs start on the machine
    for path in (home, main, home):
        assert qq_version(path) == "2.0.0"

    assert on_scratch.finish() == "ok"
    assert in_home.finish() == "ok"
    assert content(copy) == before
    assert run_shell(home, "bash", "-lc", "qq where").strip() == str(
        scratch_copy(scratch, "2.0.0")
    )
    assert (scratch / ".qq" / "versions" / ".current").read_text() == "2.0.0\n"


@needs_rsync
def test_shared_update_from_v015_does_not_affect_running_jobs(
    tmp_path, main, home, scratch
):
    # qq v0.15 copied itself to /scratch/$USER/qq in every new shell
    legacy_copy = scratch / "qq"
    install(
        tmp_path,
        main,
        "0.15.0",
        legacy=True,
        shared=True,
        homes=[home],
        scratch=legacy_copy,
    )
    job = RunningJob(tmp_path, home)
    assert job.directory == legacy_copy
    before = content(legacy_copy)

    install(tmp_path, main, "0.15.1", shared=True, homes=[home], scratch=scratch)
    # new jobs start on the machine
    for path in (home, main, home):
        assert qq_version(path) == "0.15.1"

    assert job.finish() == "ok"
    assert content(legacy_copy) == before
    assert (main / ".qq" / "qq" / "REPLACED").is_file()
    assert run_shell(home, "bash", "-lc", "qq where").strip() == str(
        scratch_copy(scratch, "0.15.1")
    )


SHELLS = {
    "bash": ([], "bash -lc"),
    "zsh": (["--zsh"], "zsh -ic"),
    "fish": (["--fish"], "fish -c"),
}


@pytest.mark.parametrize("shell", list(SHELLS))
@pytest.mark.parametrize(
    ("days", "removed"),
    [(1, False), (KEEP_DAYS - 0.1, False), (KEEP_DAYS + 0.1, True)],
)
def test_scratch_copies_are_removed_after_the_waiting_period(
    tmp_path, main, home, scratch, shell, days, removed
):
    if shutil.which(shell) is None:
        pytest.skip(f"{shell} is not installed")
    flags, command = SHELLS[shell]
    install(tmp_path, main, "1.0.0", *flags, shared=True, homes=[home], scratch=scratch)
    assert qq_version(home, command) == "1.0.0"
    install(tmp_path, main, "2.0.0", *flags, shared=True, homes=[home], scratch=scratch)
    assert qq_version(home, command) == "2.0.0"
    copies = scratch / ".qq" / "versions"
    # the copy made by qq v0.15 and an interrupted copy
    make_bundle(scratch / "qq", version="0.15.0")
    make_bundle(copies / ".new-1.0.0-host-123", version="1.0.0")
    age(copies / ".new-1.0.0-host-123", 2)
    age(copies / ".current", days)

    assert qq_version(home, command) == "2.0.0"

    assert scratch_copy(scratch, "1.0.0").exists() is not removed
    assert (scratch / "qq").exists() is not removed
    assert (copies / ".new-1.0.0-host-123").exists() is not removed
    assert scratch_copy(scratch, "2.0.0").is_dir()
    assert (copies / ".current").read_text() == "2.0.0\n"


def test_downgrade_keeps_the_scratch_copy_of_the_newer_version(
    tmp_path, main, home, scratch
):
    install(tmp_path, main, "1.0.0", shared=True, homes=[home], scratch=scratch)
    install(tmp_path, main, "2.0.0", shared=True, homes=[home], scratch=scratch)
    assert qq_version(home) == "2.0.0"
    copies = scratch / ".qq" / "versions"
    # the copy of 1.0.0 was made long ago
    age(scratch_copy(scratch, "1.0.0"), 100)
    age(copies / ".current", 1)
    job = RunningJob(tmp_path, home)
    assert job.directory == scratch_copy(scratch, "2.0.0")

    install(tmp_path, main, "1.0.0", shared=True, homes=[home], scratch=scratch)
    for _ in range(3):
        assert qq_version(home) == "1.0.0"

    assert job.finish() == "ok"
    assert scratch_copy(scratch, "2.0.0").is_dir()
    assert (copies / ".current").read_text() == "1.0.0\n"
    assert time.time() - (copies / ".current").stat().st_mtime < 3600


def test_concurrent_shells_make_one_complete_scratch_copy(
    tmp_path, main, home, scratch
):
    install(tmp_path, main, "1.0.0", shared=True, homes=[home], scratch=scratch)
    shutil.rmtree(scratch / ".qq")

    shells = [
        subprocess.Popen(
            ["bash", "-lc", "qq where"],
            env=clean_env(home),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            start_new_session=True,
        )
        for _ in range(12)
    ]
    outputs = {shell.communicate(timeout=60)[0].strip() for shell in shells}

    copy = scratch_copy(scratch, "1.0.0")
    assert outputs == {str(copy)}
    assert content(copy) == content(main / ".qq" / "versions" / "1.0.0")
    assert sorted(path.name for path in (scratch / ".qq" / "versions").iterdir()) == [
        ".current",
        "1.0.0",
    ]


def test_uninstall_removes_all_versions(tmp_path, main, home, scratch):
    install(tmp_path, main, "1.0.0", shared=True, homes=[home], scratch=scratch)
    assert qq_version(home) == "1.0.0"
    install(tmp_path, main, "2.0.0", shared=True, homes=[home], scratch=scratch)
    assert qq_version(home) == "2.0.0"
    make_bundle(main / ".qq" / "qq", version="0.15.0")
    make_bundle(scratch / "qq", version="0.15.0")
    _, uninstaller = make_scripts(tmp_path, [home], shared=True, main_home=main)

    result = run_script(uninstaller, main, "file:///unused", scratch=scratch)

    assert result.returncode == 0, result.stdout + result.stderr
    assert "Jobs that are still running with qq will fail" in result.stdout
    assert not (main / ".qq").exists()
    assert not (home / ".qq").exists()
    assert not (scratch / ".qq").exists()
    assert not (scratch / "qq").exists()
