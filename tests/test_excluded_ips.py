"""Tests for excluding individually reviewed requesters from every summary."""

import io
import json
import pathlib
import traceback
import typing

import click.testing
import pandas
import pytest
from conftest import read_extracted_ips

import s3_log_extraction
from s3_log_extraction.config import get_excluded_ips
from s3_log_extraction.ip_utils import MappingRegionResolver, is_excluded_ip

# Every address below is drawn from the documentation ranges (TEST-NET-1, TEST-NET-2, and 2001:db8::/32)
_ACTOR_IP = "198.51.100.0"
_OTHER_IPS = [f"192.0.2.{index}" for index in range(10)]
_STREAMING = 0
_DOWNLOAD = 1
_EXAMPLE_LOGS_DIRECTORY = pathlib.Path(__file__).parent / "example_logs"
_EXAMPLE_LOG_IPS = frozenset(
    {"192.0.2.0", "192.0.2.1", "192.0.2.2", "198.51.100.0", "198.51.100.1", "203.0.113.0", "203.0.113.1"}
)


def _write_asset(*, asset_directory: pathlib.Path, requests: list[tuple[str, int, str]]) -> None:
    """Write the line-aligned plaintext per-request files of one asset from ``(timestamp, download, ip)`` triplets."""
    asset_directory.mkdir(parents=True, exist_ok=True)
    (asset_directory / "timestamps.txt").write_text("\n".join(timestamp for timestamp, _, _ in requests) + "\n")
    (asset_directory / "download.txt").write_text("\n".join(str(download) for _, download, _ in requests) + "\n")
    (asset_directory / "bytes_sent.txt").write_text("\n".join(["1"] * len(requests)) + "\n")
    (asset_directory / "ips.txt").write_text("\n".join(ip for _, _, ip in requests) + "\n")


@pytest.mark.ai_generated
@pytest.mark.parametrize("file_content", [None, "", "\n\n# A comment and nothing else\n"])
def test_excluded_ips_are_empty_without_any_listed_address(
    excluded_ips_file_path: pathlib.Path, file_content: str | None
) -> None:
    """An absent file, an empty file, and a file of only comments all exclude nothing."""
    if file_content is not None:
        excluded_ips_file_path.write_text(file_content)

    assert get_excluded_ips() == frozenset()


@pytest.mark.ai_generated
def test_excluded_ips_are_read_from_the_file(excluded_ips_file_path: pathlib.Path) -> None:
    """Comments and blank lines are skipped, and each address is read in canonical form."""
    excluded_ips_file_path.write_text(
        "# Reviewed mirror\n"
        "\n"
        "  198.51.100.0  \n"
        "2001:DB8::0001  # Same actor, second address\n"
        "198.51.100.0\n"
    )

    assert get_excluded_ips() == frozenset({"198.51.100.0", "2001:db8::1"})


@pytest.mark.ai_generated
@pytest.mark.parametrize("invalid_entry", ["198.51.100.0/24", "not-an-address", "192.0.2.0 198.51.100.0"])
def test_excluded_ips_reject_anything_but_single_addresses(
    excluded_ips_file_path: pathlib.Path, invalid_entry: str
) -> None:
    """A network or a malformed line is refused, naming the line, rather than silently matching nothing."""
    excluded_ips_file_path.write_text(f"192.0.2.0\n{invalid_entry}\n")

    with pytest.raises(ValueError, match="Line 2 of"):
        get_excluded_ips()


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("content_per_file", "expected_global_ips", "expected_extraction_ips", "expected_summary_ips"),
    [
        pytest.param({}, set(), set(), set(), id="no_file"),
        pytest.param(
            {"excluded_ips.txt": "192.0.2.0  # Reviewed\n"},
            {"192.0.2.0"},
            {"192.0.2.0"},
            {"192.0.2.0"},
            id="only_the_global_file",
        ),
        pytest.param(
            {"excluded_ips_extraction.txt": "# Health checks\n\n192.0.2.1\n"},
            set(),
            {"192.0.2.1"},
            set(),
            id="only_the_extraction_file",
        ),
        pytest.param(
            {"excluded_ips_summary.txt": "2001:DB8::0001  # Under review\n"},
            set(),
            set(),
            {"2001:db8::1"},
            id="only_the_summary_file",
        ),
        # An address listed in the global file as well as in the file of a stage is redundant, not an error
        pytest.param(
            {
                "excluded_ips.txt": "192.0.2.0\n198.51.100.0\n",
                "excluded_ips_extraction.txt": "192.0.2.1\n192.0.2.0\n",
                "excluded_ips_summary.txt": "192.0.2.2\n198.51.100.0\n",
            },
            {"192.0.2.0", "198.51.100.0"},
            {"192.0.2.0", "198.51.100.0", "192.0.2.1"},
            {"192.0.2.0", "198.51.100.0", "192.0.2.2"},
            id="all_files_with_an_overlap",
        ),
    ],
)
def test_excluded_ips_per_stage(
    excluded_ips_file_path: pathlib.Path,
    content_per_file: dict[str, str],
    expected_global_ips: set[str],
    expected_extraction_ips: set[str],
    expected_summary_ips: set[str],
) -> None:
    """Each stage combines the global file with its own, and no stage at all reads the global file only."""
    for file_name, content in content_per_file.items():
        (excluded_ips_file_path.parent / file_name).write_text(content)

    assert get_excluded_ips() == expected_global_ips
    assert get_excluded_ips("extraction") == expected_extraction_ips
    assert get_excluded_ips("summary") == expected_summary_ips


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("file_name", "stage"),
    [
        ("excluded_ips.txt", None),
        ("excluded_ips.txt", "extraction"),
        ("excluded_ips.txt", "summary"),
        ("excluded_ips_extraction.txt", "extraction"),
        ("excluded_ips_summary.txt", "summary"),
    ],
)
def test_malformed_line_is_reported_without_its_content(
    excluded_ips_file_path: pathlib.Path, file_name: str, stage: typing.Literal["extraction", "summary"] | None
) -> None:
    """The error names the file and the line, while no address on that line reaches the message or the traceback."""
    for valid_file_name in ("excluded_ips.txt", "excluded_ips_extraction.txt", "excluded_ips_summary.txt"):
        (excluded_ips_file_path.parent / valid_file_name).write_text("203.0.113.0\n")
    malformed_file_path = excluded_ips_file_path.parent / file_name
    malformed_file_path.write_text("203.0.113.0\n# Two on one line\n192.0.2.0 198.51.100.0\n")

    with pytest.raises(ValueError, match="is not a single valid IP address") as exception_info:
        get_excluded_ips(stage)

    assert f"Line 3 of '{malformed_file_path}'" in str(exception_info.value)
    printed_traceback = "".join(traceback.format_exception(exception_info.value))
    for ip in ("192.0.2.0", "198.51.100.0"):
        assert ip not in printed_traceback


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("malformed_file_name", "stage"),
    [
        ("excluded_ips_summary.txt", "extraction"),
        ("excluded_ips_extraction.txt", "summary"),
        ("excluded_ips_extraction.txt", None),
        ("excluded_ips_summary.txt", None),
    ],
)
def test_malformed_line_in_the_file_of_another_stage_is_not_read(
    excluded_ips_file_path: pathlib.Path,
    malformed_file_name: str,
    stage: typing.Literal["extraction", "summary"] | None,
) -> None:
    """A mistake in the file of one stage does not stop the other stage."""
    excluded_ips_file_path.write_text("192.0.2.0\n")
    (excluded_ips_file_path.parent / malformed_file_name).write_text("not-an-address\n")

    assert get_excluded_ips(stage) == {"192.0.2.0"}


@pytest.mark.ai_generated
@pytest.mark.parametrize("stage", ["summaries", "Extraction", "global", ""])
def test_excluded_ips_reject_an_unknown_stage(excluded_ips_file_path: pathlib.Path, stage: str) -> None:
    """A misspelled stage is refused rather than silently excluding less than was asked for."""
    excluded_ips_file_path.write_text("192.0.2.0\n")

    with pytest.raises(ValueError, match="The stage must be 'extraction', 'summary', or `None`"):
        get_excluded_ips(stage)  # type: ignore[arg-type]


@pytest.mark.ai_generated
@pytest.mark.parametrize("workers", [1, 2])
@pytest.mark.parametrize(
    ("file_content", "excluded_ips", "expected_dropped_ips"),
    [
        # Nothing listed, so nothing is dropped
        (None, None, frozenset()),
        # The listed addresses are dropped by default
        ("192.0.2.1  # Reviewed mirror\n", None, frozenset({"192.0.2.1"})),
        # An explicit argument replaces the file
        ("192.0.2.1\n", ["198.51.100.0"], frozenset({"198.51.100.0"})),
        ("192.0.2.1\n", [], frozenset()),
    ],
)
def test_extraction_drops_excluded_ips(
    excluded_ips_file_path: pathlib.Path,
    tmp_path: pathlib.Path,
    workers: int,
    file_content: str | None,
    excluded_ips: list[str] | None,
    expected_dropped_ips: frozenset[str],
) -> None:
    """Requests from an excluded address never enter the extraction cache, while every other request does."""
    if file_content is not None:
        excluded_ips_file_path.write_text(file_content)
    cache_directory = tmp_path / "cache"
    cache_directory.mkdir()

    extractor = s3_log_extraction.extractors.S3LogAccessExtractor(
        cache_directory=cache_directory, use_encryption=False, excluded_ips=excluded_ips
    )
    extractor.extract_directory(directory=_EXAMPLE_LOGS_DIRECTORY, workers=workers)

    extracted_ips = frozenset(read_extracted_ips(cache_directory / "extraction", use_encryption=False))
    assert extracted_ips == _EXAMPLE_LOG_IPS - expected_dropped_ips


@pytest.mark.ai_generated
@pytest.mark.parametrize("workers", [1, 2])
def test_extraction_applies_the_extraction_set(
    excluded_ips_file_path: pathlib.Path, tmp_path: pathlib.Path, workers: int
) -> None:
    """Extraction drops the addresses of the global and extraction files, and keeps one listed only for summaries."""
    excluded_ips_file_path.write_text("192.0.2.0\n")
    excluded_ips_file_path.with_name("excluded_ips_extraction.txt").write_text("192.0.2.1\n")
    excluded_ips_file_path.with_name("excluded_ips_summary.txt").write_text("192.0.2.0\n198.51.100.0\n")
    cache_directory = tmp_path / "cache"
    cache_directory.mkdir()

    extractor = s3_log_extraction.extractors.S3LogAccessExtractor(cache_directory=cache_directory, use_encryption=False)
    extractor.extract_directory(directory=_EXAMPLE_LOGS_DIRECTORY, workers=workers)

    extracted_ips = frozenset(read_extracted_ips(cache_directory / "extraction", use_encryption=False))
    assert extracted_ips == _EXAMPLE_LOG_IPS - {"192.0.2.0", "192.0.2.1"}


@pytest.mark.ai_generated
def test_cli_extract_drops_the_listed_ips(excluded_ips_file_path: pathlib.Path, tmp_path: pathlib.Path) -> None:
    """The ``extract`` command drops the addresses listed in the files, its only source of excluded addresses."""
    excluded_ips_file_path.write_text("192.0.2.1\n")
    excluded_ips_file_path.with_name("excluded_ips_extraction.txt").write_text("198.51.100.0  # Reviewed mirror\n")
    cache_directory = tmp_path / "cache"
    cache_directory.mkdir()

    result = click.testing.CliRunner().invoke(
        s3_log_extraction.s3logextraction_cli,
        [
            "extract",
            str(_EXAMPLE_LOGS_DIRECTORY),
            "--cache",
            str(cache_directory),
            "--workers",
            "1",
            "--encryption",
            "false",
        ],
    )

    assert result.exit_code == 0, result.output
    extracted_ips = frozenset(read_extracted_ips(cache_directory / "extraction", use_encryption=False))
    assert extracted_ips == _EXAMPLE_LOG_IPS - {"192.0.2.1", "198.51.100.0"}


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("ip", "excluded_ips", "expected"),
    [
        # An exact listed address is excluded
        ("198.51.100.0", frozenset({"198.51.100.0"}), True),
        # A neighboring address in the same network is NOT excluded
        ("198.51.100.1", frozenset({"198.51.100.0"}), False),
        # An empty list excludes nothing
        ("198.51.100.0", frozenset(), False),
    ],
)
def test_is_excluded_ip(ip: str, excluded_ips: frozenset[str], expected: bool) -> None:
    """Only exact listed addresses are excluded."""
    assert is_excluded_ip(ip=ip, excluded_ips=excluded_ips) == expected


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("file_content", "excluded_ips", "expected_is_actor_excluded"),
    [
        # No file, so every published number is as it was
        (None, None, False),
        # A file emptied of addresses, so every published number is as it was
        ("# Nothing excluded at the moment\n", None, False),
        # An explicit empty argument overrides the file
        (f"{_ACTOR_IP}\n", (), False),
        # The listed addresses are applied by default
        (f"{_ACTOR_IP}\n", None, True),
        # An explicit argument is applied with no file
        (None, [_ACTOR_IP], True),
    ],
)
def test_summaries_exclude_listed_requesters_from_every_summary(
    excluded_ips_file_path: pathlib.Path,
    tmp_path: pathlib.Path,
    file_content: str | None,
    excluded_ips: list[str] | tuple[()] | None,
    expected_is_actor_excluded: bool,
) -> None:
    """
    An excluded address leaves every summary: bytes sent, requests, downloads, views, and requester counts.

    The actor carries a plain geographic label, as the reviewed actor does, so no label-based exclusion
    already removes it.
    """
    extraction_directory = tmp_path / "extraction" / "ds001"
    _write_asset(
        asset_directory=extraction_directory / "first.nwb",
        requests=[
            *[("250101000000", _STREAMING, ip) for ip in _OTHER_IPS],
            ("250101000000", _STREAMING, _ACTOR_IP),
            ("250102000000", _STREAMING, _ACTOR_IP),
            ("250103000000", _STREAMING, _ACTOR_IP),
        ],
    )
    _write_asset(
        asset_directory=extraction_directory / "second.nwb",
        requests=[
            ("250101000000", _STREAMING, _ACTOR_IP),
            ("250102000000", _STREAMING, _ACTOR_IP),
            ("250103000000", _DOWNLOAD, _ACTOR_IP),
        ],
    )
    region_resolver = MappingRegionResolver(
        {_ACTOR_IP: "USA/NH"} | {ip: f"USA/Subdivision {index % 5}" for index, ip in enumerate(_OTHER_IPS)}
    )
    if file_content is not None:
        excluded_ips_file_path.write_text(file_content)

    s3_log_extraction.summarize.generate_summaries(
        cache_directory=tmp_path,
        use_encryption=False,
        region_disclosure_threshold=1,
        region_resolver=region_resolver,
        excluded_ips=excluded_ips,
    )

    summary_directory = tmp_path / "summaries"
    expected_number_of_views = 10 if expected_is_actor_excluded else 15
    expected_number_of_requests = 10 if expected_is_actor_excluded else 16
    expected_number_of_downloads = 0 if expected_is_actor_excluded else 1
    expected_number_of_requesters = "10" if expected_is_actor_excluded else "11"
    for summary_file_name in ("by_asset.tsv", "by_day.tsv", "by_region.tsv"):
        summary = pandas.read_table(filepath_or_buffer=summary_directory / "ds001" / summary_file_name)
        assert int(summary["number_of_views"].sum()) == expected_number_of_views, summary_file_name
        assert int(summary["bytes_sent"].sum()) == expected_number_of_requests, summary_file_name
        assert int(summary["number_of_requests"].sum()) == expected_number_of_requests, summary_file_name
        assert int(summary["number_of_downloads"].sum()) == expected_number_of_downloads, summary_file_name
    by_region = pandas.read_table(filepath_or_buffer=summary_directory / "ds001" / "by_region.tsv")
    assert ("USA/NH" in by_region["region"].tolist()) == (not expected_is_actor_excluded)
    assert (summary_directory / "ds001" / "requester_count.tsv").read_text() == expected_number_of_requesters
    assert (summary_directory / "archive" / "requester_count.tsv").read_text() == expected_number_of_requesters


@pytest.mark.ai_generated
def test_summaries_apply_the_summary_set(excluded_ips_file_path: pathlib.Path, tmp_path: pathlib.Path) -> None:
    """
    The summaries leave out the addresses of the global and summary files, and keep one listed only for extraction.

    Taking the address off the summary file brings its counts back from the cache, with no new extraction.
    """
    # Every address makes a different power of two of requests, so a total tells which of them were counted
    number_of_requests_per_ip = {"192.0.2.0": 1, "192.0.2.1": 2, "192.0.2.2": 4, "198.51.100.0": 8}
    excluded_ips_file_path.write_text("192.0.2.0\n")
    excluded_ips_file_path.with_name("excluded_ips_extraction.txt").write_text("192.0.2.1\n")
    summary_file_path = excluded_ips_file_path.with_name("excluded_ips_summary.txt")
    summary_file_path.write_text("192.0.2.2  # Under review\n")
    _write_asset(
        asset_directory=tmp_path / "extraction" / "ds001" / "first.nwb",
        requests=[
            ("250101000000", _DOWNLOAD, ip)
            for ip, number_of_requests in number_of_requests_per_ip.items()
            for _ in range(number_of_requests)
        ],
    )
    region_resolver = MappingRegionResolver(
        {ip: f"USA/Subdivision {index}" for index, ip in enumerate(number_of_requests_per_ip)}
    )
    summary_directory = tmp_path / "summaries"

    for expected_number_of_requests, expected_number_of_requesters in [(2 + 8, "2"), (2 + 4 + 8, "3")]:
        s3_log_extraction.summarize.generate_summaries(
            cache_directory=tmp_path,
            use_encryption=False,
            region_disclosure_threshold=0,
            region_resolver=region_resolver,
        )

        for summary_file_name in ("by_asset.tsv", "by_day.tsv", "by_region.tsv"):
            summary = pandas.read_table(filepath_or_buffer=summary_directory / "ds001" / summary_file_name)
            for column_name in ("bytes_sent", "number_of_requests", "number_of_downloads"):
                assert int(summary[column_name].sum()) == expected_number_of_requests, (summary_file_name, column_name)
        for directory_name in ("ds001", "archive"):
            requester_count = (summary_directory / directory_name / "requester_count.tsv").read_text()
            assert requester_count == expected_number_of_requesters, directory_name

        summary_file_path.write_text("# Cleared by the review\n")


@pytest.mark.ai_generated
@pytest.mark.parametrize("file_name", ["excluded_ips.txt", "excluded_ips_summary.txt"])
def test_summaries_drop_the_old_counts_of_a_dataset_left_without_requests(
    excluded_ips_file_path: pathlib.Path, tmp_path: pathlib.Path, file_name: str
) -> None:
    """
    Excluding the only requester of a dataset that was summarized before takes its counts out of every total.

    Only its by-region summary stays as it was. Taking the address off the list brings everything back.
    """
    for dataset_id, ip in [("ds001", _ACTOR_IP), ("ds002", _OTHER_IPS[0])]:
        _write_asset(
            asset_directory=tmp_path / "extraction" / dataset_id / "first.nwb",
            requests=[("250101000000", _DOWNLOAD, ip)],
        )
    region_resolver = MappingRegionResolver({_ACTOR_IP: "USA/NH", _OTHER_IPS[0]: "USA/CA"})
    summary_directory = tmp_path / "summaries"

    summaries_per_run = []
    for file_content in ("", f"{_ACTOR_IP}\n", ""):
        (excluded_ips_file_path.parent / file_name).write_text(file_content)
        s3_log_extraction.summarize.generate_summaries(
            cache_directory=tmp_path,
            use_encryption=False,
            region_disclosure_threshold=0,
            region_resolver=region_resolver,
        )
        s3_log_extraction.summarize.generate_all_dataset_totals(cache_directory=tmp_path)
        s3_log_extraction.summarize.generate_archive_summaries(cache_directory=tmp_path, region_disclosure_threshold=0)
        summaries_per_run.append(
            {
                file_path.relative_to(summary_directory).as_posix(): file_path.read_text()
                for file_path in summary_directory.rglob(pattern="*.*")
            }
        )
    before, excluded, restored = summaries_per_run

    assert before.keys() - excluded.keys() == {"ds001/by_day.tsv", "ds001/requester_count.tsv"}
    assert json.loads(excluded["totals.json"]).keys() == {"ds002"}
    archive_by_day = pandas.read_table(filepath_or_buffer=io.StringIO(excluded["archive/by_day.tsv"]))
    assert int(archive_by_day["number_of_requests"].sum()) == 1
    assert excluded["archive/requester_count.tsv"] == "1"
    assert excluded["ds001/by_region.tsv"] == before["ds001/by_region.tsv"]
    assert restored == before
