# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
Glob patterns in the file selections `exclude`, `include` and `ignore`.

Patterns are stored at submission and expanded every time they are used, so they
match the files existing at that moment: files created after the submission,
files created by earlier cycles of a loop job, and files created by the job itself.
The only exception are included files, which are those copied to the working
directory when the job starts.
"""

import pytest
from qqjob import info

pytestmark = pytest.mark.e2e


def _names(directory) -> set[str]:
    return {p.name for p in directory.iterdir()} if directory.exists() else set()


def _listing(path) -> set[str]:
    return set(path.read_text().split())


def _touch(directory, *names, content="input\n"):
    for name in names:
        path = directory / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)


def _run(sim, qq, job_dir, *options):
    """Submit job.sh with the options, wait for it to complete and return its state."""
    submitted = qq("submit", "job.sh", *options, cwd=job_dir)
    assert submitted.exit_code == 0, submitted
    sim.wait_for(submitted.job_id(), "F")
    return qq("info", "--brief", cwd=job_dir).states()


def test_excluded_pattern(sim, qq, script, job_dir):
    _touch(job_dir, "a.trr", "b.trr", ".hidden.trr", "keep.txt", "sub/c.trr")
    script(job_dir, "ls -A > listing.txt\necho new > a.trr")

    states = _run(sim, qq, job_dir, "--exclude", "*.trr")

    assert list(states.values()) == ["finished"]
    listing = _listing(job_dir / "listing.txt")
    assert "keep.txt" in listing
    # a glob matches hidden files too, but only in its own directory
    assert not {"a.trr", "b.trr", ".hidden.trr"} & listing
    assert "sub" in listing
    # excluded files created by the job are copied back
    assert (job_dir / "a.trr").read_text() == "new\n"
    assert (job_dir / "b.trr").read_text() == "input\n"


def test_recursive_excluded_pattern(sim, qq, script, job_dir):
    _touch(job_dir, "a.trr", "sub/b.trr", "sub/deep/c.trr", "sub/deep/keep.txt")
    script(job_dir, "find . -type f | sort > listing.txt")

    _run(sim, qq, job_dir, "--exclude", "**/*.trr")

    listing = _listing(job_dir / "listing.txt")
    assert "./sub/deep/keep.txt" in listing
    assert not {"./a.trr", "./sub/b.trr", "./sub/deep/c.trr"} & listing


def test_pattern_with_a_trailing_slash_matches_only_directories(
    sim, qq, script, job_dir
):
    _touch(job_dir, "frames1/a.xtc", "frames2/b.xtc", "frames.txt")
    script(job_dir, "ls > listing.txt")

    _run(sim, qq, job_dir, "--exclude", "frames*/")

    listing = _listing(job_dir / "listing.txt")
    assert "frames.txt" in listing
    assert not {"frames1", "frames2"} & listing


def test_absolute_pattern(sim, qq, script, job_dir):
    _touch(job_dir, "a.trr", "keep.txt")
    script(job_dir, "ls > listing.txt")

    _run(sim, qq, job_dir, "--exclude", f"{job_dir}/*.trr")

    assert _listing(job_dir / "listing.txt") >= {"keep.txt"}
    assert "a.trr" not in _listing(job_dir / "listing.txt")


def test_files_created_after_submission_are_matched(sim, qq, script, job_dir, tmp_path):
    _touch(job_dir, "keep.txt")
    _touch(tmp_path / "shared", "first.itp")
    script(job_dir, "ls > listing.txt")
    sim.pause("start")
    job_id = qq(
        "submit",
        "job.sh",
        "--exclude",
        "*.trr",
        "--ignore",
        "*.tmp",
        "--include",
        "../shared/*.itp",
        cwd=job_dir,
    ).job_id()

    # files appear between the submission and the start of the job
    _touch(job_dir, "late.trr", "late.tmp")
    _touch(tmp_path / "shared", "late.itp")
    sim.resume("start")
    sim.wait_for(job_id, "F")

    listing = _listing(job_dir / "listing.txt")
    assert {"keep.txt", "first.itp", "late.itp"} <= listing
    assert not {"late.trr", "late.tmp"} & listing


def test_patterns_matching_nothing(sim, qq, script, job_dir):
    _touch(job_dir, "keep.txt")
    script(job_dir, "ls > listing.txt")

    states = _run(
        sim,
        qq,
        job_dir,
        "--exclude",
        "*.trr",
        "--ignore",
        "nothing/**/*.tmp",
        "--include",
        "../nothing/*.itp",
    )

    assert list(states.values()) == ["finished"]
    assert "keep.txt" in _listing(job_dir / "listing.txt")


def test_plain_paths_that_do_not_exist(sim, qq, script, job_dir):
    _touch(job_dir, "keep.txt")
    script(job_dir, "ls > listing.txt\necho new > later.txt")

    states = _run(sim, qq, job_dir, "--exclude", "missing.txt", "--ignore", "later.txt")

    assert list(states.values()) == ["finished"]
    # an ignored path matches the file once the job creates it
    assert "later.txt" not in _names(job_dir)


def test_brace_expansion_is_not_supported(sim, qq, script, job_dir):
    _touch(job_dir, "a.xtc", "b.trr")
    script(job_dir, "ls > listing.txt")

    _run(sim, qq, job_dir, "--exclude", "*.{xtc,trr}")

    # glob patterns have no braces, so the pattern matches nothing
    assert {"a.xtc", "b.trr"} <= _listing(job_dir / "listing.txt")


def test_file_names_with_special_characters(sim, qq, script, job_dir):
    _touch(
        job_dir,
        "with space.trr",
        "x$(touch injected).trr",
        "-rf.trr",
        "quote'.trr",
        "keep.txt",
    )
    script(job_dir, "ls -A > listing.txt")

    _run(sim, qq, job_dir, "--exclude", "*.trr")

    listing = (job_dir / "listing.txt").read_text().splitlines()
    assert listing.count("keep.txt") == 1
    assert not [name for name in listing if name.endswith(".trr")]
    assert "injected" not in _names(job_dir)


def test_ignored_pattern_matches_files_created_by_the_job(sim, qq, script, job_dir):
    _touch(job_dir, "old.tmp", "keep.txt")
    script(
        job_dir,
        "ls > listing.txt\n"
        "echo new > old.tmp\n"
        "echo new > top.tmp\n"
        "mkdir -p sub/deep && echo new > sub/deep/nested.tmp && echo new > sub/result.txt\n"
        "mkdir scratch_a && echo new > scratch_a/x.dat",
    )

    _run(sim, qq, job_dir, "--ignore", "**/*.tmp,scratch*/")

    assert "old.tmp" not in _listing(job_dir / "listing.txt")
    # the original is left alone, nothing created by the job is copied back
    assert (job_dir / "old.tmp").read_text() == "input\n"
    assert "top.tmp" not in _names(job_dir)
    assert not (job_dir / "sub" / "deep" / "nested.tmp").exists()
    assert (job_dir / "sub" / "result.txt").read_text() == "new\n"
    assert "scratch_a" not in _names(job_dir)


@pytest.mark.parametrize("mode", ["failure", "always"])
def test_ignored_pattern_in_a_failed_job(sim, qq, script, job_dir, mode):
    script(job_dir, "echo new > out.tmp\necho new > out.txt\nexit 1")

    states = _run(sim, qq, job_dir, "--ignore", "*.tmp", "--transfer-mode", mode)

    assert list(states.values()) == ["failed"]
    assert "out.txt" in _names(job_dir)
    assert "out.tmp" not in _names(job_dir)


@pytest.mark.parametrize(
    ("ignored", "code"),
    [("*.out,*.err", 0), ("job.out,job.err", 0), ("*.out,*.err", 1)],
    ids=["patterns", "plain paths", "failed"],
)
def test_ignored_pattern_does_not_hide_runtime_files(
    sim, qq, script, job_dir, ignored, code
):
    script(
        job_dir,
        f"echo output\necho error >&2\nexit {code}",
    )

    _run(sim, qq, job_dir, "--ignore", ignored, "--transfer-mode", "always")

    # the standard output and error of the job are qq runtime files, not results of the job
    assert (job_dir / "job.out").read_text() == "output\n"
    assert (job_dir / "job.err").read_text() == "error\n"


def test_ignored_pattern_does_not_hide_runtime_files_of_a_loop_job(
    sim, qq, script, job_dir
):
    script(
        job_dir,
        'echo "output $QQ_LOOP_CURRENT"\necho next > "$QQ_ARCHIVE_NEXT.dat"',
        "job-type loop",
        "loop-end 2",
    )

    qq("submit", "job.sh", "--ignore", "*.out", cwd=job_dir)
    sim.wait_until_idle()

    # the runtime files of the first cycle are archived by the second cycle
    assert (job_dir / "storage" / "job0001.out").read_text() == "output 1\n"
    assert (job_dir / "job+0002.out").read_text() == "output 2\n"


def test_included_pattern(sim, qq, script, job_dir, tmp_path):
    shared = tmp_path / "shared"
    _touch(shared, "a.itp", "b.itp", "notes.txt", content="shared\n")
    script(job_dir, "ls > listing.txt\necho changed > a.itp")

    _run(sim, qq, job_dir, "--include", "../shared/*.itp")

    listing = _listing(job_dir / "listing.txt")
    assert {"a.itp", "b.itp"} <= listing
    assert "notes.txt" not in listing
    # included files are not copied back
    assert not {"a.itp", "b.itp"} & _names(job_dir)
    assert (shared / "a.itp").read_text() == "shared\n"


def test_included_files_are_those_copied_at_the_start(
    sim, qq, script, job_dir, tmp_path
):
    shared = tmp_path / "shared"
    _touch(shared, "first.itp", content="shared\n")
    script(
        job_dir,
        "qqsim-barrier started\n"
        "ls > listing.txt\n"
        "echo mine > late.itp\n"
        "echo changed > first.itp",
    )
    job_id = qq(
        "submit", "job.sh", "--include", "../shared/*.itp", cwd=job_dir
    ).job_id()
    sim.wait_for_barrier("started")

    # a file matching the pattern appears while the job is running
    _touch(shared, "late.itp", content="shared\n")
    sim.open_barrier("started")
    sim.wait_for(job_id, "F")

    assert "late.itp" not in _listing(job_dir / "listing.txt")
    # the job's own file with the same name was never included, so it is copied back
    assert (job_dir / "late.itp").read_text() == "mine\n"
    assert "first.itp" not in _names(job_dir)


def test_included_pattern_inside_the_input_directory(sim, qq, script, job_dir):
    _touch(job_dir, "params/a.mdp", "params/b.mdp")
    script(job_dir, "ls > listing.txt\necho changed > a.mdp")

    _run(sim, qq, job_dir, "--include", "params/*.mdp")

    # included files are placed into the root of the working directory
    assert {"a.mdp", "b.mdp", "params"} <= _listing(job_dir / "listing.txt")
    assert "a.mdp" not in _names(job_dir)
    assert (job_dir / "params" / "a.mdp").read_text() == "input\n"


def test_included_file_that_is_also_excluded(sim, qq, script, job_dir):
    _touch(job_dir, "a.trr", "b.trr")
    script(job_dir, "ls > listing.txt")

    _run(sim, qq, job_dir, "--exclude", "*.trr", "--include", "a.trr")

    listing = _listing(job_dir / "listing.txt")
    assert "a.trr" in listing
    assert "b.trr" not in listing


def test_ignored_pattern_outside_the_input_directory(
    sim, qq, script, job_dir, tmp_path
):
    _touch(tmp_path / "elsewhere", "x.tmp")
    _touch(job_dir, "keep.txt")
    script(job_dir, "echo new > x.tmp\necho new > y.tmp")

    states = _run(sim, qq, job_dir, "--ignore", "../elsewhere/*.tmp")

    assert list(states.values()) == ["finished"]
    # paths outside the input directory are matched by name in the working directory
    assert "x.tmp" not in _names(job_dir)
    assert (job_dir / "y.tmp").read_text() == "new\n"


def test_excluded_pattern_outside_the_input_directory(
    sim, qq, script, job_dir, tmp_path
):
    _touch(tmp_path / "elsewhere", "x.trr")
    _touch(job_dir, "keep.txt")
    script(job_dir, "ls > listing.txt")

    states = _run(sim, qq, job_dir, "--exclude", "../elsewhere/*.trr")

    # a file outside the input directory is never copied, so there is nothing to exclude
    assert list(states.values()) == ["finished"]
    assert "keep.txt" in _listing(job_dir / "listing.txt")


def test_selections_from_qq_directives(sim, qq, script, job_dir):
    _touch(job_dir, "a.trr", "keep.txt")
    script(
        job_dir,
        "ls > listing.txt\necho new > b.tmp",
        "exclude *.trr",
        "ignore *.tmp",
    )

    _run(sim, qq, job_dir)

    assert "a.trr" not in _listing(job_dir / "listing.txt")
    assert "b.tmp" not in _names(job_dir)


def test_patterns_are_shown_unexpanded_in_the_info_file(sim, qq, script, job_dir):
    _touch(job_dir, "a.trr", "b.trr")
    script(job_dir)

    _run(sim, qq, job_dir, "--exclude", "*.trr,../shared/./x/../*.itp")

    assert [str(p) for p in info(job_dir).info.excluded_files] == [
        f"{job_dir}/*.trr",
        f"{job_dir.parent}/shared/*.itp",
    ]


# every cycle records what it got, leaves a large file behind in the input directory
# and writes the files for the archive
LOOP = """\
ls -A > "listing$QQ_LOOP_CURRENT.txt"
echo "$QQ_LOOP_CURRENT" > "traj$QQ_LOOP_CURRENT.trr"
echo "$QQ_LOOP_CURRENT" > "$QQ_ARCHIVE_NEXT.dat"
echo "$QQ_LOOP_CURRENT" > "scratch$QQ_LOOP_CURRENT.tmp"
"""


def test_loop_job_matches_files_of_earlier_cycles(sim, qq, script, job_dir):
    script(job_dir, LOOP, "job-type loop", "loop-end 3")

    qq("submit", "job.sh", "--exclude", "*.trr", "--ignore", "*.tmp", cwd=job_dir)
    sim.wait_until_idle()

    for cycle in (2, 3):
        listing = _listing(job_dir / f"listing{cycle}.txt")
        assert not {f"traj{c}.trr" for c in range(1, cycle)} & listing
        assert f"job{cycle:04d}.dat" in listing
    # excluded files created by the job are copied back, ignored ones are not
    assert {"traj1.trr", "traj2.trr", "traj3.trr"} <= _names(job_dir)
    assert not [name for name in _names(job_dir) if name.endswith(".tmp")]
    assert not [name for name in _names(job_dir / "storage") if name.endswith(".tmp")]


def test_loop_job_includes_files_added_between_cycles(
    sim, qq, script, job_dir, tmp_path
):
    shared = tmp_path / "shared"
    _touch(shared, "a.itp")
    script(
        job_dir,
        f'ls > "listing$QQ_LOOP_CURRENT.txt"\n'
        f'[ "$QQ_LOOP_CURRENT" = 1 ] && touch {shared}/b.itp\n'
        'echo next > "$QQ_ARCHIVE_NEXT.dat"',
        "job-type loop",
        "loop-end 2",
    )

    qq("submit", "job.sh", "--include", "../shared/*.itp", cwd=job_dir)
    sim.wait_until_idle()

    assert "b.itp" not in _listing(job_dir / "listing1.txt")
    assert {"a.itp", "b.itp"} <= _listing(job_dir / "listing2.txt")
    assert not {"a.itp", "b.itp"} & _names(job_dir)


def test_loop_job_patterns_pointing_into_the_archive(sim, qq, script, job_dir):
    script(
        job_dir,
        'ls > "listing$QQ_LOOP_CURRENT.txt"\n'
        'echo "$QQ_LOOP_CURRENT" > "$QQ_ARCHIVE_NEXT.dat"\n'
        'echo "$QQ_LOOP_CURRENT" > "$QQ_ARCHIVE_NEXT.big"\n'
        'echo "$QQ_LOOP_CURRENT" > "$QQ_ARCHIVE_NEXT.log"',
        "job-type loop",
        "loop-end 3",
    )

    qq(
        "submit",
        "job.sh",
        "--exclude",
        "storage/*.big",
        "--ignore",
        "storage/*.log",
        cwd=job_dir,
    )
    sim.wait_until_idle()

    storage = job_dir / "storage"
    for cycle in (2, 3):
        listing = _listing(job_dir / f"listing{cycle}.txt")
        assert f"job{cycle:04d}.dat" in listing
        # files archived by earlier cycles are matched as well
        assert f"job{cycle:04d}.big" not in listing
    # excluded files are still archived, ignored ones are not
    assert {"job0002.big", "job0003.big", "job0004.big"} <= _names(storage)
    assert not [name for name in _names(storage) if name.endswith(".log")]
    # an ignored path in the archive does not stop the transfer to the input directory
    assert {"job0002.log", "job0003.log", "job0004.log"} <= _names(job_dir)


def test_extended_loop_job_matches_files_created_since(sim, qq, script, job_dir):
    script(job_dir, LOOP, "job-type loop", "loop-end 1")
    qq("submit", "job.sh", "--exclude", "*.trr", cwd=job_dir)
    sim.wait_until_idle()
    _touch(job_dir, "added.trr")

    qq("submit", "job.sh", "--exclude", "*.trr", "--loop-end", "2", cwd=job_dir)
    sim.wait_until_idle()

    assert not {"traj1.trr", "added.trr"} & _listing(job_dir / "listing2.txt")


def test_loop_job_running_in_the_input_directory(sim, qq, script, job_dir):
    script(
        job_dir,
        'echo "$QQ_LOOP_CURRENT" > "$QQ_ARCHIVE_NEXT.dat"\n'
        'echo "$QQ_LOOP_CURRENT" > "$QQ_ARCHIVE_NEXT.tmp"',
        "job-type loop",
        "loop-end 2",
        "work-dir input_dir",
    )

    qq("submit", "job.sh", "--ignore", "*.tmp", cwd=job_dir)
    sim.wait_until_idle()

    # ignored files are not archived even without a separate working directory
    storage = _names(job_dir / "storage")
    assert {"job0002.dat", "job0003.dat"} <= storage
    assert not [name for name in storage if name.endswith(".tmp")]
    assert {"job0002.tmp", "job0003.tmp"} <= _names(job_dir)


def test_syncing_a_failed_cycle_to_the_archive(sim, qq, script, job_dir):
    script(
        job_dir,
        'echo "$QQ_LOOP_CURRENT" > "$QQ_ARCHIVE_NEXT.dat"\n'
        'echo "$QQ_LOOP_CURRENT" > "$QQ_ARCHIVE_NEXT.log"\n'
        "exit 1",
        "job-type loop",
        "loop-end 2",
    )
    qq("submit", "job.sh", "--ignore", "storage/*.log", cwd=job_dir)
    sim.wait_until_idle()

    synced = qq("sync", "--archive", cwd=job_dir)

    assert synced.exit_code == 0, synced
    storage = _names(job_dir / "storage")
    assert "job0002.dat" in storage
    assert "job0002.log" not in storage


def test_continuous_job_matches_files_of_earlier_runs(sim, qq, script, job_dir):
    script(
        job_dir,
        # the excluded files are not copied, so the runs are counted in a file
        "n=$(( $(cat runs.txt 2>/dev/null | wc -l) + 1 ))\n"
        'echo "run $n" >> runs.txt\n'
        'ls > "listing$n.txt"\n'
        'echo "$n" > "run$n.trr"\n'
        '[ "$n" = 3 ] && exit "$QQ_NO_RESUBMIT"\n'
        "exit 0",
        "job-type continuous",
    )

    qq("submit", "job.sh", "--exclude", "*.trr", cwd=job_dir)
    sim.wait_until_idle()

    assert len(sim.jobs()) == 3
    assert not {"run1.trr", "run2.trr"} & _listing(job_dir / "listing3.txt")
    assert {"run1.trr", "run2.trr", "run3.trr"} <= _names(job_dir)


def test_respawned_job_matches_files_created_since(sim, qq, script, job_dir):
    script(job_dir, "ls > listing.txt\n[ -f fixed ] || exit 1")
    _touch(job_dir, "fixed.tmp")
    qq("submit", "job.sh", "--exclude", "*.trr", "--ignore", "*.tmp", cwd=job_dir)
    sim.wait_until_idle()
    # the user fixes the problem and adds a large file before respawning
    _touch(job_dir, "fixed", "added.trr")

    respawned = qq("respawn", cwd=job_dir)
    sim.wait_for(respawned.job_id(), "F")

    assert list(qq("info", "--brief", cwd=job_dir).states().values()) == ["finished"]
    listing = _listing(job_dir / "listing.txt")
    assert "fixed" in listing
    assert not {"added.trr", "fixed.tmp"} & listing
