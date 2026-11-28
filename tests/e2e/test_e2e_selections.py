# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

"""
The file selections `exclude`, `include` and `ignore`, following the summary table of
the manual: what is copied between the input directory, the working directory and
the archive of a loop job.
"""

import pytest

pytestmark = pytest.mark.e2e


def _names(directory) -> set[str]:
    return {p.name for p in directory.iterdir()}


# the job records what it got and then writes to every selected file
STANDARD = """\
ls > listing.txt
echo new > excluded.txt
echo new > ignored.txt
echo new > shared.txt
"""


@pytest.mark.parametrize(
    ("mode", "code"), [("success", 0), ("always", 3)], ids=["succeeded", "failed"]
)
def test_selections_of_a_standard_job(sim, qq, script, tmp_path, mode, code):
    job_dir = tmp_path / "job"
    job_dir.mkdir()
    for name in ("normal.txt", "excluded.txt", "ignored.txt"):
        (job_dir / name).write_text("input\n")
    (tmp_path / "shared").mkdir()
    (tmp_path / "shared" / "shared.txt").write_text("shared\n")
    script(job_dir, STANDARD + f"exit {code}")

    job_id = qq(
        "submit",
        "job.sh",
        "--transfer-mode",
        mode,
        "--exclude",
        "excluded.txt",
        "--ignore",
        "ignored.txt",
        "--include",
        "../shared/shared.txt",
        cwd=job_dir,
    ).job_id()
    sim.wait_for(job_id, "F")

    listing = set((job_dir / "listing.txt").read_text().split())
    # input -> working
    assert {"normal.txt", "shared.txt"} <= listing
    assert not {"excluded.txt", "ignored.txt"} & listing
    # working -> input
    assert (job_dir / "excluded.txt").read_text() == "new\n"
    assert (job_dir / "ignored.txt").read_text() == "input\n"
    assert "shared.txt" not in _names(job_dir)
    assert (tmp_path / "shared" / "shared.txt").read_text() == "shared\n"


# every cycle records what it got and then writes to every selected file
LOOP = """\
ls > "listing$QQ_LOOP_CURRENT.txt"
echo new > "$QQ_ARCHIVE_NEXT.dat"
echo new > "$QQ_ARCHIVE_CURRENT.excl"
echo new > "$QQ_ARCHIVE_CURRENT.ign"
echo new > shared.init
"""


def test_selections_and_the_archive_of_a_loop_job(sim, qq, script, job_dir):
    storage = job_dir / "storage"
    storage.mkdir(parents=True)
    for name in ("job0001.dat", "job0001.excl", "job0001.ign", "shared.init"):
        (storage / name).write_text("archive\n")
    script(job_dir, LOOP, "job-type loop", "loop-end 2")

    qq(
        "submit",
        "job.sh",
        "--exclude",
        "storage/job0001.excl",
        "--ignore",
        "storage/job0001.ign",
        "--include",
        "storage/shared.init",
        cwd=job_dir,
    )
    sim.wait_until_idle()

    first = set((job_dir / "listing1.txt").read_text().split())
    second = set((job_dir / "listing2.txt").read_text().split())
    # archive -> working: the current cycle, not what is excluded or ignored,
    # and what is included in every cycle
    assert {"job0001.dat", "shared.init"} <= first
    assert not {"job0001.excl", "job0001.ign"} & first
    assert {"job0002.dat", "shared.init"} <= second
    # working -> archive: what matches the format, also if it is excluded,
    # but not what is included or ignored
    assert (storage / "job0002.dat").read_text() == "new\n"
    assert (storage / "job0001.excl").read_text() == "new\n"
    assert (storage / "job0001.ign").read_text() == "archive\n"
    assert (storage / "shared.init").read_text() == "archive\n"
    # working -> input: not the included file
    # (the ignored path is the one in the archive, so it does not stop this transfer)
    assert "shared.init" not in _names(job_dir)
