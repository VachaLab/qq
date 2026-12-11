# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab

import pytest
from qqjob import SHEBANG, info, submitted_id

from qq_lib.properties.states import NaiveState


def test_shebang_is_printed(qq, tmp_path):
    result = qq("shebang", cwd=tmp_path)

    assert result.exit_code == 0
    assert result.stdout == f"{SHEBANG}\n"


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        ("#!/bin/bash\necho hi\n", f"{SHEBANG}\necho hi\n"),
        ("#!/usr/bin/env infinity-env\nx=1", f"{SHEBANG}\nx=1\n"),
        # without a shebang, one is added and separated by an empty line
        ("echo hi\n", f"{SHEBANG}\n\necho hi\n"),
        ("", f"{SHEBANG}\n\n"),
    ],
)
def test_shebang_is_added_to_a_script(qq, tmp_path, content, expected):
    script = tmp_path / "job.sh"
    script.write_text(content)

    result = qq("shebang", "job.sh", cwd=tmp_path)

    assert result.exit_code == 0
    assert result.stdout == ""
    assert script.read_text() == expected


def test_missing_script(qq, tmp_path):
    result = qq("shebang", "job.sh", cwd=tmp_path)

    assert result.exit_code == 2
    assert "File 'job.sh' does not exist" in result.stderr


def test_script_with_the_shebang_can_be_submitted(sim, qq, tmp_path):
    script = tmp_path / "job.sh"
    script.write_text(
        "#!/bin/bash\n# qq queue cpu\n# qq ncpus 1\necho done > done.txt\n"
    )
    qq("shebang", "job.sh", cwd=tmp_path)

    job_id = submitted_id(qq("submit", "job.sh", cwd=tmp_path))
    sim.wait_for(job_id, "F")

    assert info(tmp_path).info.job_state == NaiveState.FINISHED
    assert (tmp_path / "done.txt").read_text() == "done\n"
