"""
Tests for runs that fail or are stopped, for resets that break off, and for the run that follows.

A log may only count as extracted once its output is in the cache. A failure must therefore either change nothing, or
leave records that make the next run refuse the cache until it is reset.
"""

import collections.abc
import pathlib
import secrets
import shutil

import pytest

from s3_log_extraction.config import reset_extraction
from s3_log_extraction.extractors import RemoteS3LogAccessExtractor, S3LogAccessExtractor, _utils
from s3_log_extraction.utils import read_text_from_file

_EXAMPLE_LOGS_DIRECTORY = pathlib.Path(__file__).parent / "example_logs"
_EXPECTED_EXTRACTION_DIRECTORY = pathlib.Path(__file__).parent / "expected_output" / "extraction"
_S3_ROOT = "s3://my-logs-bucket"
_PASSWORD = secrets.token_urlsafe(32)
_OTHER_PASSWORD = secrets.token_urlsafe(32)
_WEAK_PASSWORD = "weak"  # noqa: S105

_every_path = pytest.mark.parametrize(
    ("mode", "workers"),
    [
        pytest.param("local", 1, id="local-serial"),
        pytest.param("local", 2, id="local-parallel"),
        pytest.param("remote", 1, id="remote-serial"),
        pytest.param("remote", 2, id="remote-parallel"),
    ],
)
_new_or_same_extractor = pytest.mark.parametrize(
    "is_new_extractor", [pytest.param(True, id="new-extractor"), pytest.param(False, id="same-extractor")]
)


@pytest.fixture(autouse=True)
def environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    A usable password, and the AWS credentials the remote extractor insists on though nothing reaches S3.

    A key is derived for every file that is encrypted. The cost of that is what makes it secure, and is only slow here.
    """
    monkeypatch.setattr("s3_log_extraction.utils.encryption._KDF_ITERATIONS", 1)
    monkeypatch.setenv("S3_LOG_EXTRACTION_PASSWORD", _PASSWORD)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "placeholder")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "placeholder")


@pytest.fixture
def log_directory(tmp_path: pathlib.Path) -> pathlib.Path:
    """A copy of the example logs that a test may change."""
    log_directory = tmp_path / "logs"
    shutil.copytree(src=_EXAMPLE_LOGS_DIRECTORY, dst=log_directory)
    return log_directory


@pytest.fixture
def base_temporary_directory(tmp_path: pathlib.Path) -> pathlib.Path:
    """Where the extractors are told to create their temporary directories. It does not exist until one does."""
    base_temporary_directory = tmp_path / "tmp"
    return base_temporary_directory


@pytest.fixture
def run_extraction(
    monkeypatch: pytest.MonkeyPatch, log_directory: pathlib.Path, base_temporary_directory: pathlib.Path
) -> collections.abc.Callable[..., None]:
    """
    Run an extraction of the copied logs with either extractor, one log per batch.

    With ``is_new_extractor=False`` the extractor of the previous run is called again, as a repeated notebook cell does.

    The remote extractor downloads through ``fsspec``, which serves the logs as ``file://`` URLs just as well, so only
    the listing of the bucket is stood in for.
    """
    monkeypatch.setattr(
        "s3_log_extraction.extractors._remote_s3_log_access_extractor._iter_dated_s3_urls_from_local_inventory",
        lambda *, inventory_directory, s3_root: iter(
            [("2020-01-01", log_file_path.as_uri()) for log_file_path in sorted(log_directory.iterdir())]
        ),
    )

    extractors: list[RemoteS3LogAccessExtractor | S3LogAccessExtractor] = []

    def _run_extraction(
        *,
        mode: str,
        workers: int,
        cache_directory: pathlib.Path,
        limit: int | None = None,
        use_encryption: bool = True,
        is_new_extractor: bool = True,
    ) -> None:
        if is_new_extractor:
            cache_directory.mkdir(exist_ok=True)
            extractor_class = RemoteS3LogAccessExtractor if mode == "remote" else S3LogAccessExtractor
            new_extractor = extractor_class(
                cache_directory=cache_directory,
                use_encryption=use_encryption,
                base_temporary_directory=base_temporary_directory,
            )
            extractors.append(new_extractor)
        extractor = extractors[-1]
        run_kwargs = {"limit": limit, "workers": workers, "batch_size": 1}
        if mode == "remote":
            extractor.extract_s3_bucket(s3_root=_S3_ROOT, inventory_directory=log_directory, **run_kwargs)
        else:
            extractor.extract_directory(directory=log_directory, **run_kwargs)

    return _run_extraction


def _read_files(directory: pathlib.Path, /) -> dict[str, bytes]:
    """The raw content of every file under a directory."""
    contents = {str(path.relative_to(directory)): path.read_bytes() for path in directory.rglob("*") if path.is_file()}
    return contents


def _assert_cache_is_that_of_a_clean_run(cache_directory: pathlib.Path, /) -> None:
    """Every example log is in an encrypted cache exactly once, both in its content and in its records."""
    extraction_directory = cache_directory / "extraction"
    decrypted_files = {
        relative_path: (
            read_text_from_file(file_path=extraction_directory / relative_path, use_encryption=True).encode()
            if relative_path.endswith("/ips.txt")
            else content
        )
        for relative_path, content in _read_files(extraction_directory).items()
    }
    assert decrypted_files == _read_files(_EXPECTED_EXTRACTION_DIRECTORY)

    records = [
        sorted(record_file_path.read_text().splitlines())
        for record_file_path in (cache_directory / "records").iterdir()
    ]
    log_file_names = sorted(log_file_path.name for log_file_path in _EXAMPLE_LOGS_DIRECTORY.iterdir())
    assert records == [log_file_names, log_file_names]


def _set_password(*, monkeypatch: pytest.MonkeyPatch, password: str | None) -> None:
    if password is None:
        monkeypatch.delenv("S3_LOG_EXTRACTION_PASSWORD")
    else:
        monkeypatch.setenv("S3_LOG_EXTRACTION_PASSWORD", password)


@pytest.mark.ai_generated
@_every_path
@pytest.mark.parametrize(
    ("password", "number_of_logs_in_cache", "expected_message"),
    [
        pytest.param(None, 0, "`S3_LOG_EXTRACTION_PASSWORD` is not set", id="unset"),
        pytest.param(_WEAK_PASSWORD, 0, "is not strong enough", id="weak"),
        pytest.param(_OTHER_PASSWORD, 1, "cannot decrypt .* Nothing was extracted or changed", id="wrong"),
    ],
)
def test_password_problem_changes_nothing_and_a_retry_extracts_everything(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: pathlib.Path,
    base_temporary_directory: pathlib.Path,
    run_extraction: collections.abc.Callable[..., None],
    mode: str,
    workers: int,
    password: str | None,
    number_of_logs_in_cache: int,
    expected_message: str,
) -> None:
    """An unusable password stops a run before it writes anything, so the next run with the right one is complete."""
    cache_directory = tmp_path / "cache"
    cache_directory.mkdir()
    if number_of_logs_in_cache > 0:
        run_extraction(mode=mode, workers=workers, cache_directory=cache_directory, limit=number_of_logs_in_cache)
        base_temporary_directory.rmdir()
    files_before = _read_files(cache_directory)

    _set_password(monkeypatch=monkeypatch, password=password)
    with pytest.raises((OSError, ValueError), match=expected_message):
        run_extraction(mode=mode, workers=workers, cache_directory=cache_directory)

    assert _read_files(cache_directory) == files_before
    assert base_temporary_directory.exists() is False

    _set_password(monkeypatch=monkeypatch, password=_PASSWORD)
    run_extraction(mode=mode, workers=workers, cache_directory=cache_directory)

    _assert_cache_is_that_of_a_clean_run(cache_directory)


@pytest.mark.ai_generated
@_every_path
def test_encrypted_run_refuses_a_cache_written_without_encryption(
    tmp_path: pathlib.Path,
    run_extraction: collections.abc.Callable[..., None],
    mode: str,
    workers: int,
) -> None:
    """The addresses already in such a cache are not encrypted, which is reported as that and not as a password."""
    cache_directory = tmp_path / "cache"
    run_extraction(mode=mode, workers=workers, cache_directory=cache_directory, limit=1, use_encryption=False)
    files_before = _read_files(cache_directory)

    with pytest.raises(ValueError, match=r"written without encryption.*Nothing was extracted or changed"):
        run_extraction(mode=mode, workers=workers, cache_directory=cache_directory)

    assert _read_files(cache_directory) == files_before


@pytest.mark.ai_generated
@_every_path
@pytest.mark.parametrize("password", [pytest.param(None, id="unset"), pytest.param(_OTHER_PASSWORD, id="wrong")])
def test_run_with_nothing_to_extract_needs_no_password(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: pathlib.Path,
    run_extraction: collections.abc.Callable[..., None],
    mode: str,
    workers: int,
    password: str | None,
) -> None:
    """A run that finds every log extracted already encrypts nothing, so it succeeds whatever the password is."""
    cache_directory = tmp_path / "cache"
    run_extraction(mode=mode, workers=workers, cache_directory=cache_directory)
    files_before = _read_files(cache_directory)

    _set_password(monkeypatch=monkeypatch, password=password)
    run_extraction(mode=mode, workers=workers, cache_directory=cache_directory)

    assert _read_files(cache_directory) == files_before


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("password", "expected_message"),
    [
        pytest.param(None, "`S3_LOG_EXTRACTION_PASSWORD` is not set", id="unset"),
        pytest.param(_WEAK_PASSWORD, "is not strong enough", id="weak"),
        pytest.param(_OTHER_PASSWORD, "cannot decrypt", id="wrong"),
    ],
)
def test_extract_file_checks_the_password_before_writing(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: pathlib.Path,
    base_temporary_directory: pathlib.Path,
    log_directory: pathlib.Path,
    password: str | None,
    expected_message: str,
) -> None:
    """Extracting a single log directly is held to the same check as extracting a directory of them."""
    first_log_file_path, second_log_file_path, *_ = sorted(log_directory.iterdir())
    extractor_kwargs = {"cache_directory": tmp_path, "base_temporary_directory": base_temporary_directory}
    S3LogAccessExtractor(**extractor_kwargs).extract_file(file_path=first_log_file_path)
    files_before = _read_files(tmp_path)

    _set_password(monkeypatch=monkeypatch, password=password)
    with pytest.raises((OSError, ValueError), match=expected_message):
        S3LogAccessExtractor(**extractor_kwargs).extract_file(file_path=second_log_file_path)

    assert _read_files(tmp_path) == files_before
    assert list(base_temporary_directory.iterdir()) == []


@pytest.mark.ai_generated
@_every_path
@_new_or_same_extractor
@pytest.mark.parametrize("number_of_logs_in_cache", [0, 1])
def test_failed_merge_is_detected_by_the_next_run(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: pathlib.Path,
    run_extraction: collections.abc.Callable[..., None],
    mode: str,
    workers: int,
    number_of_logs_in_cache: int,
    is_new_extractor: bool,
) -> None:
    """
    A merge that breaks off half way is never taken for a finished one, on an empty cache as on one in use.

    The next run neither passes over the logs of that merge nor adds to what it left. It asks for a reset, after which
    the extraction is that of a clean run.
    """
    cache_directory = tmp_path / "cache"
    if number_of_logs_in_cache > 0:
        run_extraction(mode=mode, workers=workers, cache_directory=cache_directory, limit=number_of_logs_in_cache)

    merge_file_into_extraction = _utils._merge_file_into_extraction
    merged_file_paths: list[pathlib.Path] = []

    def _merge_two_files_then_fail(
        *, source_file_path: pathlib.Path, destination_file_path: pathlib.Path, use_encryption: bool
    ) -> None:
        if len(merged_file_paths) == 2:
            message = "No space left on device"
            raise OSError(message)
        merge_file_into_extraction(
            source_file_path=source_file_path,
            destination_file_path=destination_file_path,
            use_encryption=use_encryption,
        )
        merged_file_paths.append(destination_file_path)

    with monkeypatch.context() as context:
        context.setattr(_utils, "_merge_file_into_extraction", _merge_two_files_then_fail)
        with pytest.raises(OSError, match="No space left on device"):
            run_extraction(mode=mode, workers=workers, cache_directory=cache_directory)

    end_records = [
        line
        for record_file_path in (cache_directory / "records").glob("*-processing-end.txt")
        for line in record_file_path.read_text().splitlines()
    ]
    assert len(end_records) == number_of_logs_in_cache
    files_after_failure = _read_files(cache_directory)
    with pytest.raises(ValueError, match="whose extraction started but has not finished"):
        run_extraction(mode=mode, workers=workers, cache_directory=cache_directory, is_new_extractor=is_new_extractor)
    assert _read_files(cache_directory) == files_after_failure

    reset_extraction(cache_directory=cache_directory)
    run_extraction(mode=mode, workers=workers, cache_directory=cache_directory, is_new_extractor=is_new_extractor)

    _assert_cache_is_that_of_a_clean_run(cache_directory)


@pytest.mark.ai_generated
@_every_path
@_new_or_same_extractor
def test_stopped_run_is_resumed(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: pathlib.Path,
    run_extraction: collections.abc.Callable[..., None],
    mode: str,
    workers: int,
    is_new_extractor: bool,
) -> None:
    """A stop is not a failure. The batch at hand is finished and recorded, and the next run does the rest."""
    cache_directory = tmp_path / "cache"
    stop_file_path = cache_directory / "extraction" / ".stop_extraction"
    merge_file_into_extraction = _utils._merge_file_into_extraction

    def _merge_and_signal_a_stop(**kwargs: object) -> None:
        merge_file_into_extraction(**kwargs)
        stop_file_path.touch()

    with monkeypatch.context() as context:
        context.setattr(_utils, "_merge_file_into_extraction", _merge_and_signal_a_stop)
        run_extraction(mode=mode, workers=workers, cache_directory=cache_directory)
    stop_file_path.unlink()

    records = [record_file_path.read_text() for record_file_path in (cache_directory / "records").iterdir()]
    assert [len(record.splitlines()) for record in records] == [1, 1]

    run_extraction(mode=mode, workers=workers, cache_directory=cache_directory, is_new_extractor=is_new_extractor)

    _assert_cache_is_that_of_a_clean_run(cache_directory)


@pytest.mark.ai_generated
@pytest.mark.parametrize("workers", [1, 2])
def test_failed_download_changes_nothing_and_a_retry_extracts_everything(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: pathlib.Path,
    run_extraction: collections.abc.Callable[..., None],
    workers: int,
) -> None:
    """A log that never arrived, such as for lack of valid credentials, was not started and asks for no reset."""
    cache_directory = tmp_path / "cache"
    unreachable_urls = [
        (tmp_path / "unreachable" / log_file_path.name).as_uri() for log_file_path in _EXAMPLE_LOGS_DIRECTORY.iterdir()
    ]

    with monkeypatch.context() as context:
        context.setattr(
            "s3_log_extraction.extractors._remote_s3_log_access_extractor._iter_dated_s3_urls_from_local_inventory",
            lambda *, inventory_directory, s3_root: iter([("2020-01-01", url) for url in unreachable_urls]),
        )
        with pytest.raises(FileNotFoundError):
            run_extraction(mode="remote", workers=workers, cache_directory=cache_directory)

    assert _read_files(cache_directory) == {}

    run_extraction(mode="remote", workers=workers, cache_directory=cache_directory)

    _assert_cache_is_that_of_a_clean_run(cache_directory)


@pytest.mark.ai_generated
@_every_path
def test_interrupted_reset_is_detected_by_the_next_run(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: pathlib.Path,
    run_extraction: collections.abc.Callable[..., None],
    mode: str,
    workers: int,
) -> None:
    """What a reset deleted before it broke off never passes for extracted, though every log had been."""
    cache_directory = tmp_path / "cache"
    run_extraction(mode=mode, workers=workers, cache_directory=cache_directory)
    remove_tree = shutil.rmtree

    def _remove_tree_then_interrupt(path: pathlib.Path) -> None:
        remove_tree(path=path)
        raise KeyboardInterrupt

    with monkeypatch.context() as context:
        context.setattr("s3_log_extraction.config._reset.shutil.rmtree", _remove_tree_then_interrupt)
        with pytest.raises(KeyboardInterrupt):
            reset_extraction(cache_directory=cache_directory)

    with pytest.raises(ValueError, match="whose extraction started but has not finished"):
        run_extraction(mode=mode, workers=workers, cache_directory=cache_directory)

    reset_extraction(cache_directory=cache_directory)
    run_extraction(mode=mode, workers=workers, cache_directory=cache_directory)

    _assert_cache_is_that_of_a_clean_run(cache_directory)


@pytest.mark.ai_generated
@_every_path
@pytest.mark.parametrize("use_encryption", [True, False])
def test_object_key_ending_in_txt_is_merged(
    tmp_path: pathlib.Path,
    log_directory: pathlib.Path,
    run_extraction: collections.abc.Callable[..., None],
    mode: str,
    workers: int,
    use_encryption: bool,
) -> None:
    """The output of such an object is a directory named like a text file, which is not itself a file to merge."""
    for log_file_path in log_directory.iterdir():
        log_file_path.write_text(log_file_path.read_text().replace("participants.tsv", "participants.txt"))
    cache_directory = tmp_path / "cache"

    run_extraction(mode=mode, workers=workers, cache_directory=cache_directory, use_encryption=use_encryption)

    object_key_directories = [path for path in cache_directory.rglob("participants.txt") if path.is_dir()]
    assert len(object_key_directories) == 2
    for object_key_directory in object_key_directories:
        assert {path.name for path in object_key_directory.iterdir()} == {
            "bytes_sent.txt",
            "download.txt",
            "ips.txt",
            "timestamps.txt",
        }
