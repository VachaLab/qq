# Released under MIT License.
# Copyright (c) 2025-2026 Ladislav Bartos and Robert Vacha Lab


from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
import yaml

from qq_lib.batch.interface.interface import _BatchMeta
from qq_lib.batch.pbs import PBS
from qq_lib.batch.slurmit4i import SlurmIT4I
from qq_lib.core.error import QQError
from qq_lib.properties.info import CFG, Info
from qq_lib.properties.interpreter import Interpreter
from qq_lib.properties.job_type import JobType
from qq_lib.properties.path_pattern import PathPattern
from qq_lib.properties.resources import Resources
from qq_lib.properties.resubmit_host import ExplicitHost, InputHost
from qq_lib.properties.states import NaiveState


@pytest.fixture(autouse=True)
def register():
    _BatchMeta._registry[PBS.env_name()] = PBS


@pytest.fixture
def sample_resources():
    return Resources(ncpus=8, work_dir="scratch_local")


@pytest.fixture
def sample_info(sample_resources):
    return Info(
        batch_system=PBS,
        qq_version="0.1.0",
        username="fake_user",
        job_id="12345.fake.server.com",
        job_name="script.sh+025",
        queue="default",
        script_name="script.sh",
        job_type=JobType.STANDARD,
        input_machine="fake.machine.com",
        input_dir=Path("/shared/storage/"),
        job_state=NaiveState.RUNNING,
        submission_time=datetime.strptime(
            "2025-09-21 12:00:00", CFG.date_formats.standard
        ),
        stdout_file="stdout.log",
        stderr_file="stderr.log",
        resources=sample_resources,
        excluded_files=[PathPattern("/shared/storage/ignore.txt")],
        work_dir=Path("/scratch/job_12345.fake.server.com"),
        account="fake-account",
        resubmit_from=[InputHost(), ExplicitHost("node01.fake.server.com")],
        interpreter=Interpreter(executable="python", arguments=["-u"]),
    )


def test_to_dict_skips_none(sample_info):
    result = sample_info._to_dict()
    assert "start_time" not in result
    assert "completion_time" not in result
    assert "job_exit_code" not in result
    assert "depend" not in result

    assert result["job_id"] == "12345.fake.server.com"
    assert result["resources"]["ncpus"] == 8
    assert result["work_dir"] == "/scratch/job_12345.fake.server.com"
    assert result["input_dir"] == "/shared/storage"
    assert result["submission_time"] == "2025-09-21 12:00:00"
    assert result["interpreter"] == {"executable": "python", "arguments": ["-u"]}


def test_to_dict_contains_all_non_none_fields(sample_info):
    result = sample_info._to_dict()
    expected_fields = {
        "batch_system",
        "qq_version",
        "username",
        "job_id",
        "job_name",
        "script_name",
        "job_type",
        "input_machine",
        "input_dir",
        "job_state",
        "submission_time",
        "stdout_file",
        "stderr_file",
        "resources",
        "excluded_files",
        "account",
        "transfer_mode",
        "resubmit_from",
        "interpreter",
    }
    assert expected_fields.issubset(result.keys())


def test_to_yaml_returns_string(sample_info):
    yaml_str = sample_info._to_yaml()
    assert isinstance(yaml_str, str)


def test_to_yaml_contains_fields(sample_info):
    yaml_str = sample_info._to_yaml()
    data: dict[str, Any] = yaml.safe_load(yaml_str)

    assert data["batch_system"] == "PBS"
    assert data["job_id"] == "12345.fake.server.com"
    assert data["job_name"] == "script.sh+025"
    assert data["resources"]["ncpus"] == 8
    assert data["account"] == "fake-account"
    assert data["transfer_mode"] == ["success"]
    assert data["resubmit_from"] == ["input", "node01.fake.server.com"]


def test_to_yaml_with_slurm_contains_fields(sample_info):
    sample_info.batch_system = SlurmIT4I
    yaml_str = sample_info._to_yaml()
    data: dict[str, Any] = yaml.safe_load(yaml_str)

    assert data["batch_system"] == "SlurmIT4I"
    assert data["job_id"] == "12345.fake.server.com"
    assert data["job_name"] == "script.sh+025"
    assert data["resources"]["ncpus"] == 8
    assert data["account"] == "fake-account"
    assert data["transfer_mode"] == ["success"]
    assert data["resubmit_from"] == ["input", "node01.fake.server.com"]


def test_to_yaml_skips_none_fields(sample_info):
    yaml_str = sample_info._to_yaml()
    data: dict[str, Any] = yaml.safe_load(yaml_str)

    assert "start_time" not in data
    assert "completion_time" not in data
    assert "job_exit_code" not in data
    assert "depend" not in data


def test_export_to_file_creates_file(sample_info, tmp_path):
    file_path = tmp_path / "qqinfo.yaml"
    sample_info.to_file(file_path)

    assert file_path.exists()
    assert file_path.is_file()


def test_export_to_file_contains_yaml(sample_info, tmp_path):
    file_path = tmp_path / "qqinfo.yaml"
    sample_info.to_file(file_path)

    content = file_path.read_text()

    assert content.startswith("# qq job info file")

    data: dict[str, str] = yaml.safe_load(content)

    assert data["job_id"] == sample_info.job_id
    assert data["job_name"] == sample_info.job_name
    assert data["batch_system"] == str(sample_info.batch_system)
    assert data["job_state"] == str(sample_info.job_state)

    resources_dict = sample_info.resources.to_dict()
    assert data["resources"] == resources_dict

    assert data["excluded_files"] == [str(p) for p in sample_info.excluded_files]


def test_export_to_file_skips_none_fields(sample_info, tmp_path):
    file_path = tmp_path / "qqinfo.yaml"
    sample_info.to_file(file_path)

    content = file_path.read_text()
    data = yaml.safe_load(content)

    assert "start_time" not in data
    assert "completion_time" not in data
    assert "main_node" not in data
    assert "job_exit_code" not in data


def test_export_to_file_invalid_path(sample_info):
    invalid_file = Path("/this/path/does/not/exist/qqinfo.yaml")

    with pytest.raises(QQError, match="Cannot create or write to file"):
        sample_info.to_file(invalid_file)


def test_from_dict_roundtrip(sample_info):
    # convert to dict and back
    data = sample_info._to_dict()
    reconstructed = Info._from_dict(data)

    # basic fields
    for field_name in [
        "batch_system",
        "qq_version",
        "username",
        "job_id",
        "job_name",
        "script_name",
        "job_type",
        "input_machine",
        "input_dir",
        "job_state",
        "submission_time",
        "stdout_file",
        "stderr_file",
        "transfer_mode",
        "resubmit_from",
        "interpreter",
    ]:
        assert getattr(reconstructed, field_name) == getattr(sample_info, field_name)
        assert type(getattr(reconstructed, field_name)) is type(
            getattr(sample_info, field_name)
        )

    # resources
    assert isinstance(reconstructed.resources, Resources)
    assert reconstructed.resources.ncpus == sample_info.resources.ncpus
    assert reconstructed.resources.work_dir == sample_info.resources.work_dir

    # optional fields
    for optional_field in [
        "start_time",
        "main_node",
        "completion_time",
        "job_exit_code",
    ]:
        value = object.__getattribute__(reconstructed, optional_field)
        assert value is None

    assert reconstructed.work_dir == sample_info.work_dir

    # excluded files
    assert reconstructed.excluded_files == sample_info.excluded_files


def test_from_dict_multiple_excluded_files(sample_info):
    sample_info.excluded_files.append(PathPattern("/shared/storage/excluded2.txt"))
    sample_info.excluded_files.append(PathPattern("/shared/storage/*.trr"))

    # convert to dict and back
    data = sample_info._to_dict()
    reconstructed = Info._from_dict(data)

    assert reconstructed.excluded_files == sample_info.excluded_files


def test_from_dict_empty_excluded(sample_info):
    data = sample_info._to_dict()
    data["excluded_files"] = []

    reconstructed = Info._from_dict(data)
    assert len(reconstructed.excluded_files) == 0


def test_load_from_file(tmp_path, sample_info):
    file_path = tmp_path / "qqinfo.yaml"

    sample_info.to_file(file_path)

    loaded_info = Info.from_file(file_path)

    assert loaded_info.job_id == sample_info.job_id
    assert loaded_info.job_name == sample_info.job_name
    assert loaded_info.resources.ncpus == sample_info.resources.ncpus


def test_load_from_file_missing(tmp_path):
    missing_file = tmp_path / "nonexistent.yaml"
    with pytest.raises(QQError, match="does not exist"):
        Info.from_file(missing_file)


def test_from_file_invalid_yaml(tmp_path):
    file = tmp_path / "bad.yaml"
    file.write_text("key: : value")

    with pytest.raises(QQError, match=r"Failed to parse YAML"):
        Info.from_file(file)


def test_from_file_is_directory(tmp_path):
    with pytest.raises(QQError, match=r"Expected a file but path is a directory"):
        Info.from_file(tmp_path)


def test_from_file_missing_required_field(tmp_path):
    file = tmp_path / "missing_field.yaml"
    data = {
        "batch_system": "PBS",
        "qq_version": "0.1.0",
        # "job_id" is missing
        "job_name": "script.sh+025",
        "script_name": "script.sh",
        "job_type": "standard",
        "input_machine": "fake.machine.com",
        "input_dir": "/shared/storage/",
        "job_state": "running",
        "submission_time": "2025-09-21 12:00:00",
        "stdout_file": "stdout.log",
        "stderr_file": "stderr.log",
        "resources": {"ncpus": 8, "work_dir": "scratch_local"},
        "start_time": "2025-02-21 12:30:00",
    }
    file.write_text(yaml.dump(data))

    with pytest.raises(QQError, match=r"Invalid qq info file"):
        Info.from_file(file)


def test_from_file_without_permission(tmp_path, sample_info):
    file = tmp_path / "job.qqinfo"
    sample_info.to_file(file)
    file.chmod(0)

    try:
        with pytest.raises(QQError, match="No permission to read file"):
            Info.from_file(file)
    finally:
        file.chmod(0o644)


def test_from_file_that_is_not_text(tmp_path):
    file = tmp_path / "job.qqinfo"
    file.write_bytes(b"\xff\xfe\x00binary")

    with pytest.raises(QQError, match="not valid UTF-8"):
        Info.from_file(file)


def test_from_file_with_an_interpreter_written_by_older_qq(tmp_path, sample_info):
    file = tmp_path / "job.qqinfo"
    sample_info.to_file(file)
    data = yaml.safe_load(file.read_text())
    # older versions of qq stored the interpreter as a plain string
    data["interpreter"] = "python3 -u"
    file.write_text(yaml.safe_dump(data))

    assert Info.from_file(file).interpreter == Interpreter.from_str("python3 -u")


def test_remote_file_that_cannot_be_parsed(sim, tmp_path):
    _ = sim
    file = tmp_path / "job.qqinfo"
    file.write_text("key: : value")

    with pytest.raises(QQError, match="Could not parse the qq info file"):
        Info.from_file(file, host="frontend.qqsim")


@pytest.mark.parametrize(
    ("custom_name", "base_name"), [(None, "script.sh"), ("equil", "equil")]
)
def test_custom_name_is_kept_in_the_file(tmp_path, sample_info, custom_name, base_name):
    sample_info.custom_name = custom_name
    file = tmp_path / "job.qqinfo"
    sample_info.to_file(file)

    loaded = Info.from_file(file)

    assert loaded.custom_name == custom_name
    assert loaded.base_name == base_name
    assert ("custom_name" in yaml.safe_load(file.read_text())) == bool(custom_name)


def test_custom_name_that_looks_like_a_number_stays_a_string(tmp_path, sample_info):
    sample_info.custom_name = "007"
    file = tmp_path / "job.qqinfo"
    sample_info.to_file(file)

    assert Info.from_file(file).custom_name == "007"
