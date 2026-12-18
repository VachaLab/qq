## Version 0.15.2

### Bug fixes

- A remote job submission that timed out no longer keeps running and submits the job later. This could make a loop or continuous job submit its next cycle more than once.

## Version 0.15.1

- qq is now installed into `~/.qq/versions/<version>` and used through the link `~/.qq/current` instead of the directory `~/.qq/qq`. If you run qq or the qq scripts using their full path (e.g. in a cron job), use `~/.qq/current` instead. `~/.qq/qq` is removed by a later update of qq, at the earliest 35 days after updating to this version.

### Bug fixes

- Fixed a regression in qq v0.15.0 that could crash running jobs when qq was updated. Each version of qq is now installed into its own directory and removed 35 days after it was replaced.

## Version 0.15.0

- **BREAKING CHANGE:** As announced in qq v0.14, archive formats now MUST be printf-style patterns.
- Glob patterns in `--include`, `--exclude`, and `--ignore` are now expanded every time they are used instead of once at submission.
- Jobs can now be given a custom name at submission using `-n`/`--name` or the `name` qq directive.
- The official qq scripts are now shipped with qq and can be installed using `--include-scripts`.
- Scratch root on Karolina and LUMI is now configurable.
- qq commands start slightly faster.
- When submitting multiple scripts, `qq submit` now checks that each script is in its own directory, that no directory is inside another one, and that no script is given more than once. If any of these rules is broken, no job is submitted.

### Bug fixes

- Jobs can now be submitted from directories containing a comma in their path.
- Jobs not requesting CPUs are now properly rejected at submission.
- Requesting zero nodes on PBS prints a clearer error.
- Fixed `qq kill --force` potentially not killing the job on Slurm.
- Allow submission of jobs from directories containing spaces on Slurm.
- Properly parse `(null)` in Slurm `NodeList` and `AvailableFeatures`.
- When the number of jobs cannot be collected for a Slurm partition, an error is raised instead of reporting 0 jobs.
- Values of qq directives on longer lose leading zeros.
- `qq info` now wraps a node name that is too long to fit on one line instead of cutting it off.
- `qq sync` can now fetch files in inner directories.
- When the Slurm configuration cannot be read, qq's default resources are used properly.
- Fixed the warning about an odd number of allocated CPU threads on LUMI, which showed the number of CPU cores instead.
- A qq directive with a non-numeric value for a numeric option (e.g. `# qq ncpus eight`) is now rejected at submission with a clear error.
- The QOS of a user on Slurm is now cached after the first lookup, so checking the availability of partitions no longer calls `sacctmgr` every time.
- A loop or continuous job is no longer continued if its name differs from the name of the previous job.
- Jobs no longer fail when an excluded or ignored path points outside the input directory.
- The standard output and error files of a job are now always transferred back, even if they match an ignored path.
- `SubmitterFactory` and `Submitter` in `qq_lib` now accept a script path relative to the current directory.
- The warning about a qq directive specified multiple times in a script is no longer printed if the option is overridden on the command line.
- `qq sync --archive` and `qq respawn` no longer retry failed file operations.
- On IT4I and LUMI, a failure to move files into the archive is now reported as a regular error instead of an unexpected one.

### Internal changes

- New test suite including a simulated batch server.

---

## Version 0.14.0

- **BREAKING CHANGE:** `qq killall` has been removed. Use `qq kill --all` instead.
- **DEPRECATION:** Archive formats that are not printf-style patterns are deprecated and will not be supported in qq v0.15. Submitting a loop job with such an archive format now shows a warning.
- qq now uses, and `qq_lib` requires, Python 3.15.

### New features

- Added the `-r`/`--recursive` option to `qq clear`, `qq go`, `qq info`, `qq kill`, `qq respawn`, `qq sync`, and `qq wipe`. With this option, the command also searches all subdirectories of the directories given with `-d`, or of the current directory if neither `-d` nor a job ID is given.
    - Subdirectories of a directory containing a qq job are not searched. Nesting qq jobs is not recommended, and skipping such subdirectories prevents reading archived info files of loop jobs.
- `qq respawn` can now continue a loop job with the next cycle if the archive already contains files for it (for example, when only the submission of the next cycle failed). The user is asked whether to continue or to rerun the failed cycle. Use `--force-continue` or `--force-rerun` to choose without being asked.
- Added the `--archive` option to `qq sync`. For failed or killed loop jobs, it copies files matching the archive format to the archive and fetches the remaining files to the input directory, as qq does after a successfully finished cycle.
- qq now warns if a qq directive is specified multiple times in a script. The last value is used.
- `qq run` now logs a warning if the job was submitted using a newer version of qq.
- `qq info`, `qq jobs`, `qq stat`, `qq queues`, and `qq nodes` now show a spinner during long operations.

### Installation

- **BREAKING CHANGE:** qq is now installed into `~/.qq/qq` instead of `~/qq`. The installers remove the old installation.
- The installation scripts have been rewritten. qq is now loaded in login, non-interactive, and interactive bash shells, and the installers check this in every home directory before finishing.
- qq can optionally be set up for zsh (`--zsh`) and fish (`--fish`).
- Added uninstallation scripts, which remove qq and all changes made by the installers.

### Changes

- Tweaked the output format of `qq info -b`.
- Job resubmission no longer hangs when the input directory is unavailable. It now fails after a 120-second timeout.
- `.out` and `.err` files are now treated as qq runtime files only if a `.qqinfo` or `.qqout` file with the same stem exists in the same directory, so output files of other programs are no longer deleted. A `.out` or `.err` file left behind after its `.qqinfo` and `.qqout` files were removed is no longer recognized and has to be deleted manually.
- `.out` and `.err` files matching the archive format are now archived unless they are qq runtime files. Previously, all such files were excluded from the archive.

### Bug fixes

- Fixed resolving files excluded from copying to the input directory.
- Fixed filtering of old dependencies on Slurm.
- qq no longer clears files or deletes working directories when the batch system is unreachable.
- Fixed handling of a stale `$PWD`.
- Fixed identification of the loop cycle number when the file stem contains another number.
- Information about the availability of compute nodes and queues is now more reliable.
- Fixed `qq info` failing with a "This is a bug" error for an unknown Slurm job ID.
- Sizes specified in bytes are now properly converted to kB.
- Fixed a crash caused by `MaxTime=UNLIMITED` in Slurm partition properties.
- Working directories on Karolina and LUMI are now properly normalized.
- Fixed an unexpected line in the `qstat` error output causing bulk job lookups to fail.
- Fixed handling of jobs whose info file could not be written at submission.
- An `.init` file is no longer created for a failed loop job, even if the archive mode includes the failed state.
- `loop-start 0` is now rejected instead of being silently replaced with 1.
- Numeric size or walltime directives now raise an error instead of being silently ignored.
- Fixed multi-job commands aborting unexpectedly.
- Fixed a crash when a recursive search for qq jobs encounters an unreadable directory.
- `qq clear` no longer silently ignores errors when removing files.
- Improved conversion of Slurm job states to qq states.
- Submitting to servers unknown to AMS no longer raises an error.
- Fixed handling of paths containing spaces or quotes.
- The SIGTERM handler now finishes the cleanup even if the info file cannot be updated.
- A job is no longer considered synchronized if `qq run` itself failed.
- Negative durations are now shown as 0.
- `qq go` no longer reads the info file remotely from the submission machine.
- Empty items in file lists can no longer be interpreted as the input directory.
- Made error handling in multi-job operations more robust.
- Ctrl+C should now be more responsive during multi-job operations.
- `qq nodes` no longer crashes if no nodes are available.
- `qq submit` now properly warns about setting `work-size-per-node` when the working directory does not support it.
- Fix non-functional config options.

### Internal changes

- **BREAKING CHANGE (Python API):** `Repeater` has been removed.
- Removed unnecessary type information from function and method docstrings.

---

## Version 0.13.1

- Submission directories that cannot be accessed directly from the compute nodes are now handled more reliably. This also makes it possible to submit jobs from a local symbolic link that points to a shared directory.
- The result of guessing a batch system is now cached.
- Bug fix: Loop and continuous jobs can be now resubmitted even when the submitted script is not available from the compute node.

## Version 0.13.0

### New environment variables for loop jobs

- Loop jobs now expose three additional environment variables:
    - `QQ_LOOP_NEXT`, which specifies the index of the next loop cycle.
    - `QQ_ARCHIVE_CURRENT` and `QQ_ARCHIVE_NEXT`, which specify strings expected in files archived by qq for the current and the next loop cycles, respectively. If the archive format is not a printf pattern, the values of these variables are empty strings.

### `--include` and `--exclude` revisited

- Glob patterns are now supported in `--include` and `--exclude` options.
- If you explicitly include a file in the working directory using the `--include` submission option, it will no longer be archived even if it matches the archive pattern.
- If you explicitly exclude a file from the working directory using the `--exclude` submission option, it will no longer be fetched from the archive, even if it matches the archive pattern for this loop job cycle.

### `--ignore` option

- As a complement to `--include` and `--exclude`, `--ignore` allows you to specify files that should be completely ignored by qq's transfer operations. Ignored files will never be copied to the working directory; if they are created in the working directory, they will never be transferred to the input directory. If the job is a loop job, ignored files will also never be archived nor fetched from the archive.

### Bug fixes and other changes

- Directories can now be properly archived.
- qq commands operating on multiple job IDs no longer fail on the first occurrence of a job that does not exist. They report an error and continue processing the remaining jobs.
- The archive directory created in the working directory is no longer merged with the actual archive directory in the input directory.
- The number of free GPUs is no longer relevant for determining node state in `qq nodes`. Nodes with exhausted CPUs will always be marked as busy even if they have free GPUs.
- Clarified in `qq submit -h` that files and directories that the job creates in the working directory **are** copied back to the input directory **even if they are excluded** from being copied to the working directory.
- Error messages reformatted to be easier to compose.

---

## Version 0.12.3

- More robust installation script for Metacentrum.

## Version 0.12.2

- Fixed build for IT4Innovation's Karolina.

## Version 0.12.1

- Fixed a bug where `qq clear` would report incorrect number of files excluded from clearing.
- Fixed a regression where top-level array jobs were shown in the output of `qq jobs` and `qq stat`.

## Version 0.12.0

### Job collections

- **BREAKING CHANGE**: The `-s` option of `qq info` now corresponds to the `--server` option, not to the `--short` flag, for consistency with other commands. Use `--brief`/`-b` or the legacy long variant `--short` instead to get a brief summary of the job.
- The `qq killall` command has been deprecated in favor of `qq kill --all`, which has very similar behavior. It can still be used but will be completely removed in a future version of qq.
- `qq info`, `qq kill`, `qq sync`, `qq respawn`, `qq wipe`, and `qq go` can now accept one or more directories and operate on jobs within them. Job resolution is parallelized and therefore much faster than calling these commands individually. Some of these commands also accept the `--all` flag to operate on all unfinished jobs on the given batch server.
- `qq submit` now supports submitting multiple scripts at once. Submission is parallelized and therefore much faster than submitting scripts one by one.
- `qq clear` can now clear runtime files from multiple directories at once.
- _For more information about job collections, read [the manual](https://vachalab.github.io/qq-manual/job_collections.html)._

### Other changes

- If a loop job does not create any archive files for the next cycle, `qq` creates an empty `.init` file fulfilling the loop job's requirements.
- If a loop job-specific or continuous job-specific option is used either on the command line or inside the submitted script, a warning is printed to inform the user that the option will be ignored.

---

## Version 0.11

### qq respawn

- Failed or killed jobs can now be easily "respawned" using `qq respawn`. When respawning a job, qq will remove the working directory of the failed job, clear all runtime files, and resubmit the job with the same parameters as before.

### Specifying multiple job IDs

- `qq info`, `qq kill`, `qq sync`, `qq respawn`, `qq wipe`, and `qq go` now accept multiple job IDs as arguments.
- All of these commands now also internally resolve the jobs in parallel, making them much faster when dealing with a large number of jobs.

### Clearing runtime files in a specified directory

- `qq clear` now supports clearing runtime files in a directory other than the current one via the `-d`/`--dir` flag.

### Better support for non-bash interpreters

- Interpreters now support additional command-line arguments.

### Resubmitting with fallback hosts

- Resubmission of loop and continuous jobs now supports multiple fallback hosts. Previously, jobs were resubmitted from a single machine (the input machine or the working node, depending on the batch system). A list of hosts can now be specified via `--resubmit-from` or in the config file; they are tried in order until one succeeds, making resubmission more resilient to individual machine failures. See [the manual](https://vachalab.github.io/qq-manual/resubmit_hosts.html) for more information.

### Other changes

- Updated the installation scripts to more clearly report issues that occurred during the install.

### Internal changes

- qq now uses Python 3.13 for better generics support.
- Fixed type errors in qq scripts.
- Refactored BatchMeta.
- Jobs can now be submitted from a remote machine (only via Python API).
- Submitting jobs using `Submitter.submit` is now thread-safe.
- When reading a configuration file fails, an exception is no longer raised; instead, an error is reported and a default configuration is used.
- `CFG` is now a frozen dataclass.
- Default archive directory and archive format are now configurable.
- Changed the internal representation of the interpreter specified to execute the script.

---

## Version 0.10.1

- The minimal width of the job status info panel was slightly increased to better accomodate long node names.
- **Bug fix:** None is no longer displayed in the subtitle of the panel when using `qq nodes`.

## Version 0.10.0

### New features

- Added support for submitting jobs to different batch servers on Metacentrum-family clusters. See [the manual](https://vachalab.github.io/qq-manual/servers.html) for more information.
- Added support for specifying a custom interpreter when submitting a job (e.g. Python, Julia). See [the manual](https://vachalab.github.io/qq-manual/interpreters.html) for more information.

### Python API changes

- **Breaking Python API change:** Renamed methods from camelCase to snake_case.

### Small changes and bug fixes

- Paths are now resolved to absolute paths without following symlinks, ensuring compatibility across machines with different mount points (e.g. Robox and Sokar).
- Improved hostname resolution to allow accessing worker nodes of the Sokar cluster from machines outside the `ncbr.muni.cz` domain.
- Fixed log lines in `qqout` files being truncated.
- Single-node qq jobs should no longer fail on Metacentrum when a batch server is temporarily unreachable during job initialization.
- On LUMI, `qq nodes` now shows the physical number of CPU cores available on each node, not the number of threads.
- qq no longer includes completed array tasks within uncompleted array jobs in the output of `qq jobs` and `qq stat`, unless the `-a`/`--all` option is used.
- **Bug fix:** Fixed incorrect conversion of default walltime of Slurm partitions.

---

## Version 0.9.0

- Added `continuous` jobs: a light-weight alternative to loop jobs. Continuous jobs automatically submit their continuation but do not track their cycle nor do they perform archival operations. See [the manual](https://vachalab.github.io/qq-manual/job_types/continuous_job.html) for more information.

---

## Version 0.8.0

- Added the `--transfer-mode` and `--archive-mode` options, which allow automatically transferring (and archiving, respectively) files from the working directory for other jobs than those successfully finished. See [the manual](https://vachalab.github.io/qq-manual/transfer_modes.html) for more information.
- As a consequence of the above change, the behavior of `qq go`, `qq sync`, and `qq wipe` has been slightly adjusted.
- **Breaking change:** In `qq submit`, list options (e.g., `--include`, `--exclude`, `--depend`, `--props`) are now sourced exclusively from either the command line or the submitted script, if specified. Values from both sources are no longer merged. The previous behavior was inconsistent and could cause confusion and bugs, such as duplicated resources in loop jobs.
- **Bug fix:** Fixed an issue where autocomplete for the script name in `qq submit` did not work if a previous option's value contained `=`.
- **Bug fix:** Fixed parsing of `qq` directives in submitted scripts containing numeric values.

---

## Version 0.7.2

- **Bug fix:** Updated installation scripts so that installation works even for nodes opening login shell.

## Version 0.7.1

- **Bug fix:** Fixed script name autocomplete so it works after options and with `--option=value` syntax.
- Updated installation scripts to use the updated link to the repository.

## Version 0.7.0

- Added passive support for array jobs. In the output of `qq jobs` and `qq stat`, individual sub-jobs are displayed for all array jobs.
- Added autocomplete for script name in `qq submit` and `qq shebang`.
- Some rewordings.

---

## Version 0.6.2

- The operation for obtaining the list of working nodes at job start is now retried potentially decreasing the number of failures on unstable systems (like Metacentrum).

## Version 0.6.1

- `qq cd -h` now properly prints help.

## Version 0.6.0

### Support for per-node resources

- Number of CPU cores, number of GPUs, the amount of memory and the amount of storage can be now requested per-node using the submission options `ncpus-per-node`, `ngpus-per-node`, `mem-per-node`, and `work-size-per-node`. Per-node properties override per-cpu properties (`mem-per-cpu`, `work-size-per-cpu`) but are overriden by "total" properties (`ncpus`, `ngpus`, `mem`, `work-size`).

### Changes in Gromacs run scripts

- The scripts now by default try to allocate the maximum possible number of MPI ranks.
- Numbers of MPI ranks are now specified per node (in `*_md` scripts) or per client (in `*_re` scripts).

### Bug fixes and minor improvements

- The available types of working directories for the current environment are now shown in the output of `qq submit -h`.
- Fixed a regression from v0.5: missing size property in `qq nodes` is now correctly intepreted as zero size.
- When a job is killed, runtime files are copied to the input directory only after the executed process finishes.
- Changed the way working directories on Karolina and LUMI are created allowing their complete removal.
- Collection of Slurm jobs (which is complicated by Slurm's architecture) is now performed in parallel and is consequently much faster.

### Internal changes

- `Wiper.delete` method has been renamed to `Wiper.wipe`.
- `Killer.terminate` method has been renamed to `Killer.kill`.
- `SubmitterFactory` no longer requires a list of supported parameters and instead loads it itself.
- Added getter methods to `Submitter`.
- `Submitter` no longer requires to provide the "command line". Command line is no longer written into qq info files.

---

## Version 0.5.1

- If no info file is detected when running `qq go`, `qq info`, `qq kill`, `qq sync`, and `qq wipe`, an error message is printed. (This fixes a regression in v0.5.0.)

## Version 0.5.0

### Support for LUMI

- qq is now fully compatible with the **LUMI** supercomputer.

### Handling of failed and killed jobs

- The `.err` and `.out` runtime files are now copied from the working directory to the input directory even when a job fails or is killed.
  This makes it easier to inspect what went wrong while keeping the input directory in a consistent state — all other files remain in the working directory.

### New command: `qq wipe`

- Added the `qq wipe` command for safely deleting the working directories of failed or killed jobs.

### Slurm step information

- `qq info` now displays the status of individual Slurm job steps when multiple steps exist and the information is available from the batch system.

### Updates to `qq nodes`

- The _Comment_ column is now hidden when no queues include a comment.
- Added a new _Max Nodes_ column showing the maximum number of nodes that can be requested in each queue. This column is hidden if no queue has a set maximal number of nodes.

### New option: `--include` in `qq submit`

- You can now use the `--include` option to specify additional files or directories outside the job's input directory. These will be copied into the working directory upon submission.

### Bug fixes and minor improvements

- Added support for the `-h` flag as a shorthand for `--help`.
- Added shell autocomplete for qq commands.
- Fixed incorrect naming of loop jobs when the job script had a file extension.
- Made it possible to submit qq jobs from directories other than the current working directory.
- `get_info_files_from_job_id_or_dir` now properly catches `PermissionError` when reading restricted info files.
- Retrieving job lists from Slurm is now significantly faster (still limited by Slurm performance).
- Fixed an issue preventing jobs from using multiple MPI ranks on some PBS clusters.
- Improved the dynamic output of `qq jobs`: unused columns are now hidden.
- Operations on job IDs are now faster.
- Job comments are now shown in the output of `qq jobs -e` and `qq stat -e` (if available).
- `qq sync` now correctly synchronizes contents of selected directories when using the `-f` option.

### Internal changes

- Most methods in `BatchJobInterface`, `BatchQueueInterface`, and `BatchNodeInterface` now have optional return values.

---

## Version 0.4.0

### Support for Slurm

- qq can now be used on IT4Innovations clusters with the Slurm batch scheduler.
- A new `qq submit` option, `--account`, has been added to allow submitting jobs on IT4I.

### qq shebang

- Introduced a new command, `qq shebang`, which makes it easier to add the required `qq run` shebang line to your scripts.

### qq jobs/stat flag --extra

- Added a flag `-e`/`--extra` for `qq jobs` and `qq stat`, which makes qq print additional information about each job. Currently, the input machine and input directory are printed (if available), but the list may be expanded in the future.

### More qq environment variables

- The environment variables `QQ_NCPUS` (number of allocated CPU cores), `QQ_NGPUS` (number of allocated GPU cores), `QQ_NNODES` (number of allocated nodes), and `QQ_WALLTIME` (walltime in hours) are now exported to the job environment.

### Bug fixes and other small changes

- When `scratch_shm` or `input_dir` is requested, both `work-size` and `work-size-per-cpu` properties are now properly removed from the list of resources and are no longer displayed in the output of `qq info`.
- Fixed occasional SSH authentication failures by explicitly enabling GSSAPI authentication.
- Fixed current cycle identification in loop jobs. Only a partial match in archived files is now required to consider them.
- Jobs obtained using `qq jobs` and `qq stat` are now always sorted by job ID.
- The number of queued jobs shown in the output of `qq queues` now always includes both queued and held jobs. The column title was changed to 'QH' to reflect this.

### Internal changes

- Refactored the loading of the YAML Dumper and SafeLoader.
- Removed the 'QQ' prefix from all custom class names (excluding errors).

---

## Version 0.3.0

- Added support for manually disabling automatic resubmission in loop jobs by returning the value of the `QQ_NO_RESUBMIT` environment variable from within the job script.

---

## Version 0.2.1

### Bug fixes

- Fixed a bug that prevented files from being rsynced when the user’s group differed between the computing node and the filesystem containing the input directory.

### Internal changes

- Renamed PBSJobInfo to PBSJob.
- Set up GitHub Actions to take care of releases.
