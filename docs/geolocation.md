# Geolocation

Requesters are geolocated while the summaries are generated, by `s3logextraction update summaries`. No requester's location is written to disk. Only the aggregated `by_region.tsv` summaries are.



## MaxMind credentials

Addresses are looked up in the [GeoLite2-City](https://dev.maxmind.com/geoip/geolite2-free-geolocation-data/) database, which is downloaded with the credentials of a free [MaxMind](https://www.maxmind.com/en/geolite2/signup) account. Set them in the `MAXMIND_ACCOUNT_ID` and `MAXMIND_LICENSE_KEY` environment variables.

```bash
export MAXMIND_ACCOUNT_ID="your_account_id_here"
export MAXMIND_LICENSE_KEY="your_license_key_here"
```

The database is downloaded into the cache directory on first use and refreshed automatically once it is more than a week old, so the credentials only need to be set on machines that generate the summaries.

To force a fresh download of the database, which otherwise happens automatically when it is stale:

```bash
s3logextraction update ip database --force
```

This product includes GeoLite2 Data created by MaxMind, available from https://www.maxmind.com.



## How a requester is labeled

Each IP address is checked against the published ranges of GitHub, AWS, GCP, Azure, and known VPN or datacenter providers, and labeled by that service if it falls in one. GitHub is checked before Azure, since the ranges of its hosted Actions runners lie inside those of Azure. An address outside every service is looked up in the local GeoLite2 database and labeled with its ISO 3166-1 alpha-3 country code and ISO 3166-2 subdivision code (e.g. "USA/CA" for California).

Fetching the published ranges needs network access. The last listing obtained from each source is saved in the `service_networks` folder of the cache directory. When a source cannot be reached, a saved copy up to 30 days old is used in its place, with a warning.

The GitHub ranges come from the GitHub API, which allows 60 unauthenticated requests an hour per IP address. Set a token in the `GITHUB_TOKEN` environment variable to raise that limit. It is sent to the GitHub API and nowhere else.



## When `by_region.tsv` is written

`by_region.tsv` is the only summary that pairs activity with a location. A small change to it could therefore show what a single requester did. To prevent that, it is only written when the numbers of more than a threshold of resolved regions differ from the file already there, and it is left as it was otherwise. When there is no file yet, every resolved region counts. A resolved region is a label with a slash, such as `USA/CA` or `AWS/us-east-1`. The other summaries are written on every run, so the totals of `by_region.tsv` can lag behind them, and a dataset with little activity may have no `by_region.tsv` yet.

The threshold is 5 by default, so at least 6 regions must change. Both `s3logextraction update summaries` and `s3logextraction update summaries --mode archive` take `--threshold` to change it.



## Coordinates for maps

To give every region of the published summaries a coordinate, run this after the summaries:

```bash
s3logextraction update ip coordinates
```

This step needs no credentials. Each region code is looked up in ISO 3166 tables bundled with the package, whose coordinates come from the public-domain [Natural Earth](https://www.naturalearthdata.com) dataset. Cloud service regions such as `AWS/us-east-1` are located with the GeoLite2 database.

The result is written to `ips/region_codes_to_coordinates.yaml` in the cache directory. It is encrypted like the addresses unless `--encryption false` is passed.
