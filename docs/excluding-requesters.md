# Excluding requesters

Individually reviewed requesters can be left out. List their addresses in `~/.s3-log-extraction/excluded_ips.txt`, which is the only place the excluded addresses are read from. Their requests are dropped at extraction, so they never enter the cache, and they are also left out of every summary.

```text
192.0.2.1  # Reviewed mirror
192.0.2.2
2001:db8::1  # Same actor as 192.0.2.2
```

The file holds one IPv4 or IPv6 address per line. Anything after a `#` is a comment, so each address can carry a note on why it is excluded, and blank lines are ignored. Every entry must be a single exact address. Networks in CIDR notation, wildcards, and regular expressions are refused with an error. The file is edited by hand and never written by the package, and an absent or empty file excludes no one.



## What an exclusion affects

Excluding an address only affects logs extracted from then on. Requests from that address already in the cache are still left out of the summaries.

Exclusion only works in one direction over time. Adding an address can only drop its requests, from future extraction and, once removed with `s3logextraction reset excluded`, from the cache. Removing an address from the file does not bring its requests back, since they were never extracted or were deleted. To include an address again, rerun the extraction from scratch with `s3logextraction reset extraction` followed by a full `s3logextraction extract`.



## Checking the cache

To check whether the cache still holds requests from an excluded address, such as those extracted before it was listed, run

```bash
s3logextraction validate excluded
```

It prints how many object keys it scanned, then lists each object key that holds such requests with its count, without printing the addresses. It exits with an error when it finds any, or when a directory of the cache cannot be read, so a scheduled job running it fails. Pass `--encryption false` for a cache extracted without encryption.



## Removing excluded requests from the cache

To remove those requests from the cache, so that they leave the summaries generated from then on, run

```bash
s3logextraction reset excluded --confirm
```

Without `--confirm`, it only lists what it would remove. The matching lines are removed from every per-request file of an object key together, and an object key left without any request is deleted. Back up the cache first, and do not run an extraction at the same time. It refuses to start while the extraction records show an unfinished extraction. The removal is permanent, as described above.



## Validation

The extraction heuristic pre-validator skips the lines of the same excluded addresses that extraction drops.
