## Pyinstaller run

```bash
uv run pyinstaller qq.spec
```

## qq scripts

The official qq scripts live in `src/qq_scripts`, one module with a `main` function per script, listed in `qq_scripts.SCRIPTS`. They are not separate programs: the `scripts` directory of the bundle contains links to the qq executable named after the scripts, and `src/main.py` runs the script matching the name it was called with. The installer puts this directory on PATH only with `--include-scripts`. In a development environment, run a script with `uv run python -m qq_scripts.<module>`.

## Installation scripts

The installers and uninstallers are generated from `scripts/installation`. `lib.sh` contains the shared logic and each file in `clusters/` configures one cluster. To build the scripts for a release, run

```
uv run python scripts/installation/build.py <version> --output dist/installation
```

where `<version>` is the release tag without the leading `v`. The release workflow does this automatically. The scripts are tested in `tests/installation`, which requires `curl`, `rsync`, and optionally `zsh` and `fish`.

## Tests

qq has three kinds of tests. None of them use a real batch system. They all run qq against `qqsim`, a simulated batch system in `tests/qqsim/`. It provides fake `qsub`, `qstat`, `sbatch`, `squeue` and the other batch commands for PBS and for the IT4I and LUMI flavors of Slurm, and it runs the submitted jobs on the local machine. The tests replace `PATH` and the environment with their own, so they can safely be run on a cluster frontend or inside a job.

The default suite contains the unit and component tests (one directory per qq module, e.g. `tests/submit`, `tests/run`, `tests/batch`) and the tests of the Python API (`tests/api`). The component tests run qq's commands in-process against the simulator. The API tests use `qq_lib` the way a user's script would. Run the default suite as:

```
uv run pytest -n auto
```

The workflow tests in `tests/e2e` are user scenarios. Each scenario runs qq only as separate command-line processes, on PBS, on IT4I and on LUMI. They take a few minutes, so they are marked `e2e` and are not part of the default run or pre-commit. Run them as:

```
uv run pytest -m e2e -n auto
```

CI runs the default suite in `.github/workflows/tests.yml` and the workflow tests in `.github/workflows/e2e.yml`. Pre-commit runs only the default suite.

You can also try qq by hand against the simulator. This opens a shell with the fake batch commands and `qq` on `PATH`:

```
uv run python tests/qqsim shell --kind pbs
```

Use `--kind slurm-it4i` or `--kind slurm-lumi` for Slurm, and add `--realistic` for jobs that take time to start and finish, as on a real cluster. Inside the shell, `qqsim --help` lists the commands for controlling the simulator. With them you can hold jobs, take a node down or make a command fail.
