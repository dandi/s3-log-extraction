# Configuration

Settings are saved in `~/.s3-log-extraction/config.yaml`. The commands below change them, and the per-run options override them without saving anything.



## Cache directory

The cache directory is the main location where extracted logs, records of what was processed, and the summaries are stored. The default is `~/.cache/s3_log_extraction`. To use a mounted disk that has sufficient space instead:

```bash
s3logextraction config cache set <new cache directory>
```

To use another cache directory for a single command, without changing the saved setting, pass `--cache`. Most commands accept it, and `--help` shows which.

```bash
s3logextraction extract <log directory> --cache <cache directory>
```



## Temporary directory

Each extraction run creates its own temporary directory, holding per-worker output until each batch is merged into the cache. Without a setting, runs use the system temporary directory, which on many systems is a small RAM-backed `/tmp` that a large extraction can exhaust. To place those directories inside a base directory of your choice:

```bash
s3logextraction config tmp set <temporary directory>
```

Use `s3logextraction config tmp reset` to go back to the system temporary directory.

To override the temporary directory for a single extraction run, pass `--tmp`. It combines with `--cache`.

```bash
s3logextraction extract <log directory> --cache <cache directory> --tmp <temporary directory>
```



## Encryption password

The requester addresses kept in the cache are encrypted by default. The password is read from the `S3_LOG_EXTRACTION_PASSWORD` environment variable, and a command that needs it fails when the variable is not set. Generate a password once.

```bash
python -c 'import secrets; print(secrets.token_urlsafe(32))'
```

Store the printed value somewhere safe, and set the variable from it in every shell that runs the commands.

```bash
export S3_LOG_EXTRACTION_PASSWORD="<the stored value>"
```

A weak password is refused. It must be at least 16 characters long, hold at least 8 distinct characters, and reach an estimated entropy of 90 bits. A randomly generated secret such as the one above is recommended. Use the same password for every command that works on the same cache.

The salt of the key derivation can be set with the `S3_LOG_EXTRACTION_SALT` environment variable. It must then stay the same as well.

The commands that read or write addresses take `--encryption false` to work on a cache that was extracted without encryption.
