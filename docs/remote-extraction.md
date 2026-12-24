# Remote S3 bucket extraction

To extract logs from a remote S3 bucket, use the `--mode remote` flag. It needs the `remote` extra, which `pip install "s3-log-extraction[all]"` includes. It also needs AWS credentials, set in the `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` environment variables or saved in `~/.aws/credentials` by `aws configure`.

For large buckets, we strongly recommend setting up [AWS S3 Inventory](https://docs.aws.amazon.com/AmazonS3/latest/userguide/storage-inventory.html) and downloading the inventory locally before running the extraction. Scanning the bucket directly via live network calls, which is the default when no `--inventory` path is given, can be extremely slow for buckets with millions of objects.



## Using S3 Inventory (recommended)

AWS S3 Inventory generates periodic snapshots of all objects in your bucket as gzip-compressed CSV files. Once downloaded locally, the inventory lets `s3logextraction` enumerate all log files without making any live S3 listing calls, providing a significant performance improvement over direct bucket scanning.

**Expected inventory directory layout:**

```
<inventory_directory>/
├── <timestamp>/               # e.g. 2026-05-03T01-00Z/
│   ├── manifest.json
│   └── manifest.checksum
├── data/
│   └── <uuid>.csv.gz          # gzip-compressed CSV inventory files
└── hive/
    └── dt=<YYYY-MM-DD-HH-MM>/ # e.g. dt=2026-05-03-01-00/
        └── symlink.txt        # references to data/*.csv.gz
```

Pass the path to the downloaded inventory directory via the `--inventory` option:

```bash
s3logextraction extract s3://my-logs-bucket --mode remote --inventory /path/to/inventory
```

To check how many log files are in the inventory, how many of them have been processed, and how the extracted addresses classify:

```bash
s3logextraction stats --inventory /path/to/inventory
```

To report what percentage of log files have already been processed:

```bash
s3logextraction completion --inventory /path/to/inventory
```



## Checking for pending work

To check whether an extraction has anything to do, without extracting anything, add `--check` to the same command:

```bash
s3logextraction extract s3://my-logs-bucket --mode remote --inventory /path/to/inventory --check
```

It stops at the first log file that has not been extracted. It exits with status 3 when some are pending and 0 when none are, which keeps pending work apart from an error (status 1). A scheduled job can then start an extraction only when there is something to do.

```bash
s3logextraction extract s3://my-logs-bucket --mode remote --inventory /path/to/inventory --check
if [ $? -eq 3 ]; then
    s3logextraction extract s3://my-logs-bucket --mode remote --inventory /path/to/inventory
fi
```

`--check` works the same way for a local log directory.



## Without an S3 Inventory (not recommended)

If you do not have an S3 Inventory available, do **not** use `--mode remote` without `--inventory`. The live bucket scan will be extremely slow for large buckets. Instead, use [s5cmd](https://github.com/peak/s5cmd) to manually download the unprocessed log files to a local directory and then run the local extraction on those files:

```bash
s5cmd cp "s3://my-logs-bucket/*" /path/to/local/logs/
s3logextraction extract /path/to/local/logs/
```
