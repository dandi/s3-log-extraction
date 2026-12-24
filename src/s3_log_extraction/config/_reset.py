import itertools
import pathlib
import shutil

from ._config import get_cache_directory, get_cache_subdirectory


def reset_extraction(cache_directory: str | pathlib.Path | None = None) -> None:
    """
    Clear and remake the extraction directory and clear related records.

    Note: clears the results and history of ALL extraction modes.
    """
    cache_dir = pathlib.Path(cache_directory) if cache_directory is not None else get_cache_directory()
    records_directory = get_cache_subdirectory(cache_directory=cache_directory, name="records")

    # The end records go before the output and the start records after it. A reset that breaks off at any point then
    # leaves logs that were started but not finished, for which the next extraction asks for a reset again.
    for end_record_file_path in list(records_directory.glob("*-processing-end.txt")):
        end_record_file_path.unlink(missing_ok=True)

    extraction_directory = cache_dir / "extraction"
    extraction_directory.mkdir(exist_ok=True)
    shutil.rmtree(path=extraction_directory)
    extraction_directory.mkdir(exist_ok=True)

    records = list(
        itertools.chain(
            records_directory.glob("*_extraction.log"),
            records_directory.glob("*-processing-start.txt"),
        )
    )
    for record in records:
        record.unlink(missing_ok=True)
