import ipaddress
import json
import pathlib
import typing

from ._globals import _EXCLUDED_IPS_FILE_PATH, DEFAULT_CACHE_DIRECTORY, S3_LOG_EXTRACTION_CONFIG_FILE_PATH


def save_config(config: dict[str, typing.Any]) -> None:
    """
    Save the configuration for S3 log extraction.

    Parameters
    ----------
    config : dict
        The configuration for S3 log extraction.
    """
    # TODO: add basic schema and validation
    # An empty mapping is written out rather than skipped, so that removing the last remaining
    # setting actually clears it from the file instead of silently leaving the old value in place.
    with open(file=S3_LOG_EXTRACTION_CONFIG_FILE_PATH, mode="w") as file_stream:
        json.dump(obj=config, fp=file_stream, indent=2, sort_keys=True)


def get_config() -> dict[str, typing.Any]:
    """
    Get the configuration for S3 log extraction.

    Returns
    -------
    dict
        The configuration for S3 log extraction.
    """
    config: dict[str, typing.Any] = {}
    if not S3_LOG_EXTRACTION_CONFIG_FILE_PATH.exists():
        with open(file=S3_LOG_EXTRACTION_CONFIG_FILE_PATH, mode="w") as file_stream:
            json.dump(obj=config, fp=file_stream, indent=2, sort_keys=True)

    with open(file=S3_LOG_EXTRACTION_CONFIG_FILE_PATH, mode="r") as file_stream:
        config = json.load(fp=file_stream)

    return config


def set_cache_directory(directory: str | pathlib.Path) -> None:
    cache_directory = pathlib.Path(directory)
    cache_directory.mkdir(exist_ok=True)

    config = get_config()
    config["cache_directory"] = str(directory)
    save_config(config=config)


def get_cache_directory() -> pathlib.Path:
    """
    Get the cache directory for S3 log extraction.

    Returns
    -------
    pathlib.Path
        The base cache directory for S3 log extraction.
    """
    config = get_config()

    directory = pathlib.Path(config.get("cache_directory", DEFAULT_CACHE_DIRECTORY))
    directory.mkdir(exist_ok=True)

    return directory


def set_base_temporary_directory(directory: str | pathlib.Path, /) -> None:
    """
    Set the base directory that extraction runs create their temporary directories inside.

    Parameters
    ----------
    directory : path-like
        The directory to use in place of the system temporary directory.
        Extraction writes worker output here before merging it into the cache, so it needs free space
        on the order of one batch of extracted logs and it should be on a fast local disk.
    """
    base_temporary_directory = pathlib.Path(directory)
    base_temporary_directory.mkdir(parents=True, exist_ok=True)

    config = get_config()
    config["base_temporary_directory"] = str(base_temporary_directory)
    save_config(config=config)


def unset_base_temporary_directory() -> None:
    """Remove any configured base temporary directory, restoring use of the system temporary directory."""
    config = get_config()
    config.pop("base_temporary_directory", None)
    save_config(config=config)


def get_base_temporary_directory() -> pathlib.Path | None:
    """
    Get the base directory that extraction runs create their temporary directories inside.

    Returns
    -------
    pathlib.Path | None
        The configured base temporary directory, or `None` if none is configured.
        `None` means the system temporary directory is used, as selected by `TMPDIR` or the platform default.
    """
    config = get_config()

    configured_directory = config.get("base_temporary_directory", None)
    if configured_directory is None:
        return None

    base_temporary_directory = pathlib.Path(configured_directory)
    base_temporary_directory.mkdir(parents=True, exist_ok=True)

    return base_temporary_directory


def get_excluded_ips(stage: typing.Literal["extraction", "summary"] | None = None, /) -> frozenset[str]:
    """
    Get the IP addresses whose requests are excluded at one stage, or only those listed in ``excluded_ips.txt``.

    The addresses are read from three files in ``~/.s3-log-extraction``. Each file is optional, is edited by hand,
    and is never written by this package.

    - ``excluded_ips.txt`` applies to every stage.
    - ``excluded_ips_extraction.txt`` applies to the extraction stage only. Extraction drops the requests of the
      listed addresses, so they never enter the cache. The extraction heuristic pre-validator skips their lines.
      Their records already in the cache are reported by ``s3logextraction validate excluded`` and deleted by
      ``s3logextraction reset excluded``.
    - ``excluded_ips_summary.txt`` applies to the summary stage only. The listed addresses are left out of every
      summary, while their requests are still extracted and their records stay in the cache.

    Each stage uses ``excluded_ips.txt`` together with its own file. An address listed in both is redundant, and not
    an error.

    Every file is a plain text file holding one IPv4 or IPv6 address per line. Blank lines are ignored, as is
    anything after a ``#``, so each entry can carry a note on why it is excluded. Networks in CIDR notation are not
    accepted.

    What happens when an address is added or removed later depends on the file.

    - Removing an address from ``excluded_ips.txt`` or ``excluded_ips_extraction.txt`` does not bring its records
      back, since they were never extracted or were deleted. To include it again, rerun the extraction from scratch,
      with ``s3logextraction reset extraction`` and then a full ``s3logextraction extract``.
    - Removing an address from ``excluded_ips_summary.txt`` restores its counts the next time the summaries are
      generated, as long as its records are in the cache.
    - An address listed only in ``excluded_ips_extraction.txt`` still counts in the summaries through any records
      extracted before it was listed, until ``s3logextraction reset excluded`` removes them. The summaries of a
      dataset that this leaves without any record are not generated again, so they stay as they were.
    - A ``by_region.tsv`` is only rewritten when enough of its regions change at once, as described in
      ``generate_summaries``. A change to the excluded addresses can therefore reach it later than the other summaries.
      It is also left as it was when no request of its dataset remains.

    Parameters
    ----------
    stage : {"extraction", "summary"}, optional
        The stage to get the excluded addresses of. If not provided, only the addresses of ``excluded_ips.txt`` are
        returned.

    Returns
    -------
    frozenset of str
        The listed addresses in canonical text form, which is the form the extraction cache records.
        An empty set when none of the files that apply exists or lists an address, in which case no requester is
        excluded by address.

    Raises
    ------
    ValueError
        If ``stage`` is not a known stage, or if any line of a file that applies holds something other than a single
        valid IP address.
    """
    if stage not in (None, "extraction", "summary"):
        message = f"\n\nThe stage must be 'extraction', 'summary', or `None`, but {stage!r} was given.\n\n"
        raise ValueError(message)

    excluded_ips = _read_excluded_ips_file(_EXCLUDED_IPS_FILE_PATH)
    if stage is not None:
        stage_file_path = _EXCLUDED_IPS_FILE_PATH.with_name(f"excluded_ips_{stage}.txt")
        excluded_ips |= _read_excluded_ips_file(stage_file_path)

    return excluded_ips


def _read_excluded_ips_file(file_path: pathlib.Path, /) -> frozenset[str]:
    """
    Read the addresses listed in one file of excluded IPs, in canonical text form.

    The error for an invalid line names the file and the line number. It leaves out what the line holds, since that
    may be a requester address and the logs of a scheduled job can be public.
    """
    if not file_path.exists():
        return frozenset()

    canonical_ips = set()
    for line_number, line in enumerate(file_path.read_text().splitlines(), start=1):
        entry = line.split("#", 1)[0].strip()
        if not entry:
            continue
        try:
            canonical_ips.add(str(ipaddress.ip_address(entry)))
        except ValueError:
            message = (
                f"\n\nLine {line_number} of '{file_path}' is not a single valid IP address.\n"
                "Each line must hold one IPv4 or IPv6 address, optionally followed by a '#' comment. "
                "Networks in CIDR notation are not accepted.\n\n"
            )
            # Chaining the original error would print the content of the line in the traceback
            raise ValueError(message) from None

    excluded_ips = frozenset(canonical_ips)
    return excluded_ips


def get_cache_subdirectory(
    *,
    cache_directory: str | pathlib.Path | None = None,
    name: str,
) -> pathlib.Path:
    """
    Get a named subdirectory of the cache directory, creating it if it does not exist.


    Parameters
    ----------
    cache_directory : path-like, optional
        The directory to use as the cache directory.
        If not provided, the default cache directory is used.
    name : str
        The name of the subdirectory to create within the cache directory.

    Returns
    -------
    pathlib.Path
        The named subdirectory of the cache directory.
    """
    cache_dir = pathlib.Path(cache_directory) if cache_directory is not None else get_cache_directory()

    cache_subdir = cache_dir / name
    cache_subdir.mkdir(exist_ok=True)

    return cache_subdir
