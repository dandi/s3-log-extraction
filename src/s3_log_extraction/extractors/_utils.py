import os
import pathlib
import subprocess
import tempfile

import cryptography.fernet
import tqdm

from ..ip_utils._ip_utils import _read_ips_from_file, _write_ips_to_file
from ..utils import get_key

# The version byte and the leading zeros of the timestamp that every Fernet token starts with, as encoded in base64
_ENCRYPTED_CONTENT_PREFIX = b"gAAAAA"


def _check_password(extraction_directory: pathlib.Path, /) -> None:
    """
    Check that the encryption password can be used with an extraction directory, without writing anything.

    The password has to be set, be strong enough, and decrypt what the directory already holds. Only the first
    ``ips.txt`` file found is read for the latter, which keeps the check quick on a large cache.

    Parameters
    ----------
    extraction_directory : pathlib.Path
        The extraction directory that encrypted output is about to be merged into. It may be empty.

    Raises
    ------
    OSError
        If the password is not set.
    ValueError
        If the password is too weak, or is not the one the directory was written with, or if the directory was
        written without encryption.
    """
    get_key()

    ips_file_path = next(
        (
            file_path
            for file_path in extraction_directory.rglob(pattern="ips.txt")
            if file_path.is_file() and file_path.stat().st_size > 0
        ),
        None,
    )
    if ips_file_path is None:
        return

    try:
        _read_ips_from_file(file_path=ips_file_path, use_encryption=True)
    except cryptography.fernet.InvalidToken as exception:
        with ips_file_path.open(mode="rb") as file_stream:
            is_encrypted = file_stream.read(len(_ENCRYPTED_CONTENT_PREFIX)) == _ENCRYPTED_CONTENT_PREFIX
        if is_encrypted:
            message = (
                "\n\nThe password in the `S3_LOG_EXTRACTION_PASSWORD` environment variable cannot decrypt the "
                f"extraction cache at '{extraction_directory}'. The cache was written with another password, or with "
                "another value of `S3_LOG_EXTRACTION_SALT`. Nothing was extracted or changed. "
                "Set the values the cache was written with, then extract again.\n\n"
            )
        else:
            message = (
                f"\n\nThe extraction cache at '{extraction_directory}' was written without encryption, so encrypted "
                "IP addresses cannot be added to it. Nothing was extracted or changed. "
                "Extract with `--encryption false`, or call `s3logextraction reset extraction` first to extract "
                "everything again with encryption.\n\n"
            )
        raise ValueError(message) from exception


def _read_end_record(*, start_record_file_path: pathlib.Path, end_record_file_path: pathlib.Path) -> set[str]:
    """
    Read which logs an extractor has finished, after checking that it finished every log it started.

    Parameters
    ----------
    start_record_file_path : pathlib.Path
        The record of the logs whose extraction was started. It may not exist yet.
    end_record_file_path : pathlib.Path
        The record of the logs whose output is in the cache. It may not exist yet.

    Returns
    -------
    set of str
        The keys of the finished logs.

    Raises
    ------
    ValueError
        If a log was started but not finished.
    """
    end_record: set[str] = set()
    if not start_record_file_path.exists():
        return end_record

    # A run that broke off before it finished any log leaves no end record at all
    if end_record_file_path.exists():
        end_record = set(end_record_file_path.read_text().splitlines())
    unfinished_record_keys = set(start_record_file_path.read_text().splitlines()) - end_record
    if len(unfinished_record_keys) > 0:
        # IDEA: an advanced feature for the future could be looking at the timestamp of the 'started' log
        # and cleaning the entire extraction directory of entries with that date (and possibly +/- a day around it)
        message = (
            f"\n\nThe extraction record '{start_record_file_path}' shows a log whose extraction started but has not "
            "finished.\n"
            "Either an extraction is running, in which case wait for it to end, or one was interrupted, in which "
            "case call `s3logextraction reset extraction` to clean the extraction cache and records.\n\n"
        )
        raise ValueError(message)

    return end_record


def _create_temporary_directory(base_temporary_directory: pathlib.Path | None, /) -> pathlib.Path:
    """
    Create a fresh, uniquely named temporary directory for an extraction run.

    Parameters
    ----------
    base_temporary_directory : pathlib.Path | None
        The base directory to create the temporary directory inside.
        When `None`, the system temporary directory is used, as selected by `TMPDIR` or the platform default.

    Returns
    -------
    pathlib.Path
        The newly created temporary directory, which the caller owns and is responsible for removing.
    """
    if base_temporary_directory is not None:
        base_temporary_directory.mkdir(parents=True, exist_ok=True)

    temporary_directory = pathlib.Path(tempfile.mkdtemp(prefix="s3logextraction-", dir=base_temporary_directory))

    return temporary_directory


def _merge_file_into_extraction(
    *,
    source_file_path: pathlib.Path,
    destination_file_path: pathlib.Path,
    use_encryption: bool,
) -> None:
    """
    Merge a single `.txt` file from `source_file_path` into `destination_file_path`.

    For ``ips.txt`` files, the existing encrypted destination is decrypted, merged with the new
    plaintext IPs, and re-encrypted. All other files are appended as raw bytes.
    """
    if use_encryption and source_file_path.name == "ips.txt":
        new_ips = _read_ips_from_file(file_path=source_file_path, use_encryption=False)
        existing_ips = (
            _read_ips_from_file(file_path=destination_file_path, use_encryption=True)
            if destination_file_path.exists()
            else []
        )
        _write_ips_to_file(
            file_path=destination_file_path,
            ips=[*existing_ips, *new_ips],
            use_encryption=True,
        )
    else:
        content = source_file_path.read_bytes()
        with destination_file_path.open(mode="ab") as file_stream:
            file_stream.write(content)


def _find_output_files(directory: pathlib.Path, /) -> list[pathlib.Path]:
    """List the extraction output beneath a directory, leaving out the directory of an object key ending in '.txt'."""
    output_file_paths = [file_path for file_path in directory.rglob(pattern="*.txt") if file_path.is_file()]
    return output_file_paths


def _merge_dir_to_extraction(
    *,
    source_dir: pathlib.Path,
    extraction_directory: pathlib.Path,
    use_encryption: bool,
) -> None:
    """
    Merge all `.txt` files from `source_dir` into `extraction_directory`.

    For ``ips.txt`` files, existing encrypted content is decrypted, merged with new plaintext
    IPs, and re-encrypted. All other files are appended as raw bytes.
    """
    for file_path in _find_output_files(source_dir):
        relative_parts = file_path.relative_to(source_dir).parts
        destination_file_path = extraction_directory / pathlib.Path(*relative_parts)
        destination_file_path.parent.mkdir(parents=True, exist_ok=True)
        _merge_file_into_extraction(
            source_file_path=file_path,
            destination_file_path=destination_file_path,
            use_encryption=use_encryption,
        )


def _merge_worker_output_into_extraction(
    *,
    temporary_directory: pathlib.Path,
    extraction_directory: pathlib.Path,
    use_encryption: bool,
) -> None:
    """
    Merge the per-worker output of a parallel run into the extraction directory, then remove the originals.

    Each worker writes beneath its own process-ID directory inside ``temporary_directory``; that first
    component is stripped to give the destination path.

    Parameters
    ----------
    temporary_directory : pathlib.Path
        Root the per-worker directories sit under, used to make each path relative.
    extraction_directory : pathlib.Path
        Destination root of the merge.
    use_encryption : bool
        Whether ``ips.txt`` files are re-encrypted as they are merged.
    """
    files_to_copy = _find_output_files(temporary_directory)
    for file_path in tqdm.tqdm(
        iterable=files_to_copy,
        total=len(files_to_copy),
        desc="Copying files from child processes",
        unit="files",
        smoothing=0,
        position=1,
        leave=False,
    ):
        relative_parts = file_path.relative_to(temporary_directory).parts[1:]
        relative_file_path = pathlib.Path(*relative_parts)
        destination_file_path = extraction_directory / relative_file_path
        destination_file_path.parent.mkdir(parents=True, exist_ok=True)
        _merge_file_into_extraction(
            source_file_path=file_path,
            destination_file_path=destination_file_path,
            use_encryption=use_encryption,
        )
        file_path.unlink()


def _run_awk_extraction(
    *,
    script_path: pathlib.Path,
    file_path: pathlib.Path,
    awk_env: dict[str, str],
    extraction_directory: pathlib.Path | None = None,
) -> None:
    """
    Run the generic extraction AWK script over a single log file.

    ``awk_env`` is mutated in place when ``extraction_directory`` is given, rather than copied, so that the
    new value persists on the calling extractor's own environment dict exactly as it did when this code lived
    on the class. Both extractors rely on that.

    Parameters
    ----------
    script_path : pathlib.Path
        The AWK extraction script.
    file_path : pathlib.Path
        The raw S3 log file to extract from.
    awk_env : dict of str to str
        Environment passed to the subprocess, carrying ``EXTRACTION_DIRECTORY``.
    extraction_directory : pathlib.Path, optional
        When given, overrides ``EXTRACTION_DIRECTORY`` in ``awk_env`` for this and every later call.
    """
    if extraction_directory is not None:
        awk_env["EXTRACTION_DIRECTORY"] = str(extraction_directory)

    absolute_script_path = str(script_path.absolute())
    absolute_file_path = str(file_path.absolute())

    gawk_command = f"gawk --file {absolute_script_path} {absolute_file_path}"
    _deploy_subprocess(
        command=gawk_command,
        environment_variables=awk_env,
        error_message=f"Extraction failed on {file_path}.",
    )


def _deploy_subprocess(
    *,
    command: str,
    environment_variables: dict[str, str] | None = None,
    error_message: str | None = None,
    ignore_errors: bool = False,
) -> str | None:
    error_message = error_message or "An error occurred while executing the command."

    # Merge custom environment variables with current environment
    # This preserves key variables such as PATH
    env = os.environ.copy()
    if environment_variables is not None:
        env.update(environment_variables)

    result = subprocess.run(
        args=command,
        env=env,
        shell=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    if result.returncode != 0 and ignore_errors is False:
        message = (
            f"\n\nError code {result.returncode}\n"
            f"{error_message}\n\n"
            f"stdout: {result.stdout}\n\n"
            f"stderr: {result.stderr}\n\n"
        )
        raise RuntimeError(message)
    if result.returncode != 0 and ignore_errors is True:
        return None

    return result.stdout


def _handle_aws_credentials() -> None:
    """Handle AWS credentials by checking environment variables or the AWS credentials file."""
    aws_access_key_id = os.environ.get("AWS_ACCESS_KEY_ID", None)
    aws_secret_access_key = os.environ.get("AWS_SECRET_ACCESS_KEY", None)
    aws_credentials_file_path = pathlib.Path.home() / ".aws" / "credentials"

    if (aws_access_key_id is None or aws_secret_access_key is None) and aws_credentials_file_path.exists():
        with aws_credentials_file_path.open(mode="r") as file_stream:
            aws_credentials_content = file_stream.read()
        if (
            aws_credentials_content.count("aws_access_key_id") > 1
            or aws_credentials_content.count("aws_secret_access_key") > 1
        ):
            message = (
                "Missing environment variables `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` and multiple AWS "
                "credentials were found in the system credentials file - please set the environment variables "
                "to disambiguate."
            )
            raise ValueError(message)
        aws_access_key_id = next(line.strip() for line in aws_credentials_content.splitlines())
        aws_secret_access_key = next(
            line.strip() for line in aws_credentials_content.splitlines() if "aws_secret_access_key" in line
        )

    if aws_access_key_id is None or aws_secret_access_key is None:
        message = (
            "Missing environment variables `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` - "
            "please set your these variables or configure via AWS CLI."
        )
        raise ValueError(message)
