"""Tests for scanning the extraction cache for records made by an excluded IP address."""

import collections.abc
import errno
import os
import pathlib
import secrets
import typing

import click.testing
import pytest

import s3_log_extraction
from s3_log_extraction.ip_utils import find_excluded_ip_records, remove_excluded_ip_records
from s3_log_extraction.utils import write_text_to_file

# Every address below is drawn from the documentation ranges (TEST-NET-1, TEST-NET-2, TEST-NET-3, and 2001:db8::/32)
_ACTOR_IP = "198.51.100.0"
_SECOND_ACTOR_IP = "2001:db8::1"
_OTHER_IP = "192.0.2.0"
_ANOTHER_IP = "203.0.113.0"


def _write_object_key(*, object_key_directory: pathlib.Path, ips: list[str], use_encryption: bool = False) -> None:
    """Write the line-aligned per-request files of one object key, with one request per address."""
    object_key_directory.mkdir(parents=True, exist_ok=True)
    for file_name in ("timestamps.txt", "bytes_sent.txt", "download.txt"):
        (object_key_directory / file_name).write_text("".join("1\n" for _ in ips))
    write_text_to_file(
        file_path=object_key_directory / "ips.txt", text="".join(f"{ip}\n" for ip in ips), use_encryption=use_encryption
    )


def _write_cache(*, cache_directory: pathlib.Path, use_encryption: bool = False) -> None:
    """Write an extraction cache in which two object keys hold records of the actors and two do not."""
    extraction_directory = cache_directory / "extraction"
    _write_object_key(
        object_key_directory=extraction_directory / "ds000001" / "sub-01" / "data.nii.gz",
        ips=[_OTHER_IP, _ACTOR_IP, _ACTOR_IP, _SECOND_ACTOR_IP],
        use_encryption=use_encryption,
    )
    _write_object_key(
        object_key_directory=extraction_directory / "ds000001" / "participants.tsv",
        ips=[_ANOTHER_IP, _OTHER_IP],
        use_encryption=use_encryption,
    )
    _write_object_key(
        object_key_directory=extraction_directory / "ds000002" / "dataset_description.json",
        ips=[_ACTOR_IP],
        use_encryption=use_encryption,
    )
    _write_object_key(
        object_key_directory=extraction_directory / "ds000002" / "empty.txt", ips=[], use_encryption=use_encryption
    )


@pytest.mark.ai_generated
@pytest.mark.parametrize("workers", [1, 2])
@pytest.mark.parametrize(
    ("excluded_ips", "expected_records", "expected_object_key_count"),
    [
        (
            [_ACTOR_IP, _SECOND_ACTOR_IP],
            {
                "ds000001/sub-01/data.nii.gz": {_ACTOR_IP: 2, _SECOND_ACTOR_IP: 1},
                "ds000002/dataset_description.json": {_ACTOR_IP: 1},
            },
            4,
        ),
        ([_SECOND_ACTOR_IP], {"ds000001/sub-01/data.nii.gz": {_SECOND_ACTOR_IP: 1}}, 4),
        # An address with no record in the cache still scans every object key, while no address at all scans none
        (["198.51.100.1"], {}, 4),
        ([], {}, 0),
    ],
)
def test_find_excluded_ip_records(
    tmp_path: pathlib.Path,
    workers: int,
    excluded_ips: list[str],
    expected_records: dict[str, dict[str, int]],
    expected_object_key_count: int,
) -> None:
    """Each object key with records of an excluded address is reported with its count per address, sorted by key."""
    _write_cache(cache_directory=tmp_path)

    scan = find_excluded_ip_records(
        cache_directory=tmp_path, excluded_ips=excluded_ips, use_encryption=False, workers=workers
    )

    assert scan.records == expected_records
    assert list(scan.records) == sorted(expected_records)
    assert scan.object_key_count == expected_object_key_count


@pytest.mark.ai_generated
@pytest.mark.parametrize("workers", [1, 2])
def test_find_excluded_ip_records_across_many_batches(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path, workers: int
) -> None:
    """A cache spanning more batches than are kept in flight is scanned in full, as a large real cache would be."""
    monkeypatch.setattr("s3_log_extraction.ip_utils._excluded_ip_records._BATCH_SIZE", 1)
    _write_cache(cache_directory=tmp_path)

    scan = find_excluded_ip_records(
        cache_directory=tmp_path, excluded_ips=[_ACTOR_IP], use_encryption=False, workers=workers
    )

    assert scan.records == {
        "ds000001/sub-01/data.nii.gz": {_ACTOR_IP: 2},
        "ds000002/dataset_description.json": {_ACTOR_IP: 1},
    }
    assert scan.object_key_count == 4


@pytest.mark.ai_generated
def test_find_excluded_ip_records_decrypts_the_cache(monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path) -> None:
    """The ``ips.txt`` files of an encrypted cache are decrypted before they are scanned."""
    monkeypatch.setenv("S3_LOG_EXTRACTION_PASSWORD", secrets.token_urlsafe(32))
    _write_cache(cache_directory=tmp_path, use_encryption=True)

    scan = find_excluded_ip_records(cache_directory=tmp_path, excluded_ips=[_ACTOR_IP], workers=1)

    assert scan.records == {
        "ds000001/sub-01/data.nii.gz": {_ACTOR_IP: 2},
        "ds000002/dataset_description.json": {_ACTOR_IP: 1},
    }


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("file_name", "expected_records"),
    [
        ("excluded_ips.txt", {"ds000001/sub-01/data.nii.gz": {_SECOND_ACTOR_IP: 1}}),
        ("excluded_ips_extraction.txt", {"ds000001/sub-01/data.nii.gz": {_SECOND_ACTOR_IP: 1}}),
        # The records of an address excluded from the summaries only are meant to be in the cache
        ("excluded_ips_summary.txt", {}),
    ],
)
def test_find_excluded_ip_records_defaults_to_the_configured_addresses(
    excluded_ips_file_path: pathlib.Path,
    tmp_path: pathlib.Path,
    file_name: str,
    expected_records: dict[str, dict[str, int]],
) -> None:
    """Without explicit addresses, those excluded from extraction are looked for."""
    (excluded_ips_file_path.parent / file_name).write_text(f"{_SECOND_ACTOR_IP}  # Reviewed\n")
    _write_cache(cache_directory=tmp_path)

    scan = find_excluded_ip_records(cache_directory=tmp_path, use_encryption=False, workers=1)

    assert scan.records == expected_records


@pytest.mark.ai_generated
def test_find_excluded_ip_records_requires_an_extraction_directory(tmp_path: pathlib.Path) -> None:
    """A cache without an extraction directory is refused rather than reported as clean."""
    with pytest.raises(FileNotFoundError, match="No extraction directory"):
        find_excluded_ip_records(cache_directory=tmp_path, excluded_ips=[_ACTOR_IP], use_encryption=False, workers=1)


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("object_key", "file_name", "file_content", "expected_message"),
    [
        # A missing file is refused whether or not the object key holds a record of an excluded address
        ("ds000001/participants.tsv", "download.txt", None, "incomplete: download.txt not found"),
        ("ds000001/sub-01/data.nii.gz", "ips.txt", None, "incomplete: ips.txt not found"),
        # A misaligned object key holding a record of an excluded address is refused
        ("ds000001/sub-01/data.nii.gz", "bytes_sent.txt", "1\n", "not line-aligned"),
    ],
)
def test_find_excluded_ip_records_rejects_a_corrupted_cache(
    tmp_path: pathlib.Path, object_key: str, file_name: str, file_content: str | None, expected_message: str
) -> None:
    """Object keys whose files are missing or misaligned are refused rather than silently skipped."""
    _write_cache(cache_directory=tmp_path)
    file_path = tmp_path / "extraction" / object_key / file_name
    if file_content is None:
        file_path.unlink()
    else:
        file_path.write_text(file_content)

    with pytest.raises(RuntimeError, match=expected_message):
        find_excluded_ip_records(cache_directory=tmp_path, excluded_ips=[_ACTOR_IP], use_encryption=False, workers=1)


@pytest.mark.ai_generated
@pytest.mark.parametrize("workers", [1, 2])
@pytest.mark.parametrize("cache_function", [find_excluded_ip_records, remove_excluded_ip_records])
def test_unreadable_directory_is_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path, cache_function: typing.Callable, workers: int
) -> None:
    """A directory of the cache that cannot be listed raises its error rather than being skipped unscanned."""
    _write_cache(cache_directory=tmp_path)
    unreadable_directory = tmp_path / "extraction" / "ds000002"
    original_scandir = os.scandir

    def scandir(path: str = ".") -> collections.abc.Iterator[os.DirEntry[str]]:
        if pathlib.Path(path) == unreadable_directory:
            raise PermissionError(errno.EACCES, "Permission denied", str(path))
        return original_scandir(path)

    # File permissions cannot deny a directory to the root user that some test environments run as, so the
    # listing that `os.walk` makes through `os.scandir` is failed instead
    monkeypatch.setattr(os, "scandir", scandir)

    with pytest.raises(PermissionError, match="Permission denied"):
        cache_function(cache_directory=tmp_path, excluded_ips=[_ACTOR_IP], use_encryption=False, workers=workers)


@pytest.mark.ai_generated
@pytest.mark.parametrize("file_name", ["excluded_ips.txt", "excluded_ips_extraction.txt"])
def test_cli_validate_excluded_fails_on_found_records(
    excluded_ips_file_path: pathlib.Path, tmp_path: pathlib.Path, file_name: str
) -> None:
    """Found records are listed per object key and fail the command, without printing the addresses."""
    (excluded_ips_file_path.parent / file_name).write_text(f"{_ACTOR_IP}\n198.51.100.1\n{_SECOND_ACTOR_IP}\n")
    _write_cache(cache_directory=tmp_path)

    result = click.testing.CliRunner().invoke(
        s3_log_extraction.s3logextraction_cli,
        [
            "validate",
            "excluded",
            "--cache",
            str(tmp_path),
            "--encryption",
            "false",
            "--workers",
            "1",
        ],
    )

    assert result.exit_code == 1
    assert "Scanned 4 object keys of the extraction cache." in result.output
    assert "ds000001/sub-01/data.nii.gz: 3 records" in result.output
    assert "ds000002/dataset_description.json: 1 records" in result.output
    assert "Found 4 records of 2 excluded IP addresses across 2 object keys" in result.output
    assert _ACTOR_IP not in result.output
    assert _SECOND_ACTOR_IP not in result.output


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("content_per_file", "expected_output"),
    [
        (
            {"excluded_ips.txt": "198.51.100.1\n"},
            "Scanned 4 object keys of the extraction cache.\nNo records of the 1 excluded IP addresses were found.",
        ),
        ({}, "No IP address is excluded from extraction"),
        # An address excluded from the summaries only has records in the cache, which is not a finding
        ({"excluded_ips_summary.txt": f"{_ACTOR_IP}\n"}, "No IP address is excluded from extraction"),
        # The command does not act on the summary file, so a mistake in it does not matter here
        ({"excluded_ips_summary.txt": "not-an-address\n"}, "No IP address is excluded from extraction"),
        (
            {"excluded_ips.txt": "198.51.100.1\n", "excluded_ips_summary.txt": f"{_ACTOR_IP}\n"},
            "Scanned 4 object keys of the extraction cache.\nNo records of the 1 excluded IP addresses were found.",
        ),
    ],
)
def test_cli_validate_excluded_passes_without_found_records(
    excluded_ips_file_path: pathlib.Path,
    tmp_path: pathlib.Path,
    content_per_file: dict[str, str],
    expected_output: str,
) -> None:
    """A cache without records of an address excluded from extraction, or no such address, passes with a short note."""
    for file_name, content in content_per_file.items():
        (excluded_ips_file_path.parent / file_name).write_text(content)
    _write_cache(cache_directory=tmp_path)

    result = click.testing.CliRunner().invoke(
        s3_log_extraction.s3logextraction_cli,
        ["validate", "excluded", "--cache", str(tmp_path), "--encryption", "false", "--workers", "1"],
    )

    assert result.exit_code == 0, result.output
    assert expected_output in result.output
    assert _ACTOR_IP not in result.output
