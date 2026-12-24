<div align="center">
  <picture>
    <img alt="s3-log-extraction logo" src="https://raw.githubusercontent.com/dandi/s3-log-extraction/main/docs/s3-log-extraction-logo.svg" width="200">
  </picture>

<h1>S3 Log Extraction</h1>
<p>
    <a href="https://pypi.org/project/s3-log-extraction/"><img alt="Supported Python versions" src="https://img.shields.io/pypi/pyversions/s3-log-extraction.svg"></a>
    <a href="https://pypi.org/project/s3-log-extraction/"><img alt="Ubuntu" src="https://img.shields.io/badge/Ubuntu-E95420?style=flat&logo=ubuntu&logoColor=white"></a>
    <a href="https://codecov.io/github/dandi/s3-log-extraction?branch=main"><img alt="codecov" src="https://codecov.io/github/dandi/s3-log-extraction/coverage.svg?branch=main"></a>
    <a href="https://github.com/dandi/s3-log-extraction/actions/workflows/daily_tests.yml/badge.svg"><img alt="Daily tests" src="https://github.com/dandi/s3-log-extraction/actions/workflows/daily_tests.yml/badge.svg"></a>
    <a href="https://github.com/dandi/s3-log-extraction/actions/workflows/daily_remote_tests.yml/badge.svg"><img alt="Daily tests (remote)" src="https://github.com/dandi/s3-log-extraction/actions/workflows/daily_remote_tests.yml/badge.svg"></a>
</p>
<p>
    <a href="https://pypi.org/project/s3-log-extraction/"><img alt="PyPI latest release version" src="https://badge.fury.io/py/s3-log-extraction.svg?id=py&kill_cache=1"></a>
    <a href="https://github.com/dandi/s3-log-extraction/blob/main/LICENSE.txt"><img alt="License: MIT" src="https://img.shields.io/pypi/l/s3-log-extraction.svg"></a>
    <a href="https://zenodo.org/badge/latestdoi/826995164"><img alt="DOI" src="https://img.shields.io/github/v/release/dandi/s3-log-extraction?label=DOI&color=blue"></a>
</p>
<p>
    <a href="https://github.com/psf/black"><img alt="Python code style: Black" src="https://img.shields.io/badge/python_code_style-black-000000.svg"></a>
    <a href="https://github.com/astral-sh/ruff"><img alt="Python code style: Ruff" src="https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json"></a>
</p>
</div>

Fast extraction of access summary data from S3 logs.

It reads raw [S3 server access logs](https://web.archive.org/web/20240807191829/https://docs.aws.amazon.com/AmazonS3/latest/userguide/LogFormat.html) and keeps the minimum needed from each request. From that it writes usage summaries per dataset, per day, per asset, and per region, which are meant to be shared publicly.

Originally developed for the [DANDI Archive](https://dandiarchive.org/).

⚠️ This package currently only supports processing of access data (`GET`-type requests). If you wish to use it for other types of requests (`PUT`/`DELETE`/`HEAD`, etc.), please reach out by raising an issue. ⚠️



## Installation

```bash
pip install "s3-log-extraction[all]"
```

The `all` extra adds what the summaries need to geolocate requesters (`geolocation`) and what reading logs straight from a bucket needs (`remote`). A plain `pip install s3-log-extraction` is enough to extract log files from a local folder.

Python 3.14 or later is required, and so is GAWK, which does the extraction and must be installed separately.

**Note for Windows users:** This package is not natively supported on Windows. Windows users should use [Windows Subsystem for Linux (WSL)](https://docs.microsoft.com/en-us/windows/wsl/install) to run this package.



## Usage

Run the steps in this order. Every command lists its options with `--help`.

**1. Set a password.** The requester addresses kept in the cache are encrypted with it, so use the same one for every later command. Generate it once.

```bash
python -c 'import secrets; print(secrets.token_urlsafe(32))'
```

Store the printed value somewhere safe. Without it the addresses in the cache cannot be read again, and no summary can be generated from them. Then set it in every shell that runs the commands below.

```bash
export S3_LOG_EXTRACTION_PASSWORD="<the stored value>"
```

**2. [Optional] Choose where the cache goes.** Extracted data is stored under `~/.cache/s3_log_extraction` unless you point it at a disk with more space.

```bash
s3logextraction config cache set <new cache directory>
```

**3. Extract the logs.**

```bash
s3logextraction extract <log directory>
```

Do not interrupt a long extraction with `ctrl+C` or `pkill`. Run this from another terminal instead. It lets the current batch finish and then exits.

```bash
s3logextraction stop
```

Running `extract` again later only processes the log files that are new. Logs that are still in an S3 bucket can be read from there, as [Remote extraction](https://github.com/dandi/s3-log-extraction/blob/main/docs/remote-extraction.md) explains.

**4. Summarize each dataset.** A dataset is a top-level folder of the bucket, that is, the first part of each object key. Requesters are geolocated at this step, which needs the credentials of a free [MaxMind](https://www.maxmind.com/en/geolite2/signup) account.

```bash
export MAXMIND_ACCOUNT_ID="your_account_id_here"
export MAXMIND_LICENSE_KEY="your_license_key_here"

s3logextraction update summaries
s3logextraction update totals
```

**5. Summarize the whole archive.**

```bash
s3logextraction update summaries --mode archive
s3logextraction update totals --mode archive
```

**6. [Optional] Give every region a coordinate, for maps.**

```bash
s3logextraction update ip coordinates
```

The coordinates are written to `ips/region_codes_to_coordinates.yaml` in the cache, encrypted by default, as [Geolocation](https://github.com/dandi/s3-log-extraction/blob/main/docs/geolocation.md#coordinates-for-maps) explains.

**7. Share.** The results are in the `summaries` folder of the cache, ready to post in a public data repository. Each dataset has a `by_day.tsv`, `by_asset.tsv`, `by_region.tsv`, and `requester_count.tsv`. The `archive` folder holds a `by_day.tsv`, `by_region.tsv`, and `requester_count.tsv` across all datasets. `totals.json` and `archive_totals.json` hold the grand totals. A `by_region.tsv` is only written once enough regions have new activity, as [Geolocation](https://github.com/dandi/s3-log-extraction/blob/main/docs/geolocation.md#when-by_regiontsv-is-written) explains.



## More documentation

- [Configuration](https://github.com/dandi/s3-log-extraction/blob/main/docs/configuration.md): the cache directory, the temporary directory, and the encryption password.
- [Excluding requesters](https://github.com/dandi/s3-log-extraction/blob/main/docs/excluding-requesters.md): leaving individually reviewed addresses out of the cache and the summaries.
- [Geolocation](https://github.com/dandi/s3-log-extraction/blob/main/docs/geolocation.md): how a requester gets its region label, the services recognized, and the GeoLite2 database.
- [Remote extraction](https://github.com/dandi/s3-log-extraction/blob/main/docs/remote-extraction.md): reading logs straight from an S3 bucket with an S3 Inventory, and checking progress.
- [Enabling S3 logging](https://github.com/dandi/s3-log-extraction/blob/main/docs/enabling-s3-logging.md): turning on server access logging for a bucket that has none yet.
- [Developer notes](https://github.com/dandi/s3-log-extraction/blob/main/docs/developer-notes.md): terminology, performance, validation, and how to report a log line that fails.

This product includes GeoLite2 Data created by MaxMind, available from https://www.maxmind.com.
