# The order is the precedence of the services when their ranges overlap. GitHub comes before Azure because nearly all of
# the published ranges of GitHub Actions lie inside the published ranges of Azure, where the hosted runners live.
_KNOWN_SERVICES = ("GitHub", "AWS", "GCP", "Azure", "VPN")

EXCLUDED_REGION_LABELS = frozenset(["VPN", "GitHub", "unknown", "undetermined", "missing", "bogon"])


def is_cloud_service_or_vpn_label(region_label: str | None, /) -> bool:
    """
    Determine whether a region/service label (as produced by a region resolver) refers to a
    known cloud service or VPN provider (e.g. ``"GitHub"``, ``"AWS/us-east-1"``, ``"GCP/us-central1"``,
    ``"Azure/eastus"``, ``"VPN"``) rather than a genuine geographic requester location.

    Note that unresolved labels such as ``"unknown"``, ``"undetermined"``, ``"missing"``, or ``"bogon"``
    are NOT considered cloud service or VPN labels here; they simply mean the requester's location could
    not be determined, not that the requester is known cloud/VPN infrastructure. A ``None`` label, as
    found in summaries written by earlier versions for an address that could not be geolocated, is treated
    the same way.
    """
    if region_label is None:
        return False
    return any(
        region_label == service_name or region_label.startswith(f"{service_name}/") for service_name in _KNOWN_SERVICES
    )


def is_excluded_ip(*, ip: str, excluded_ips: frozenset[str]) -> bool:
    """
    Determine whether an IP address is one of an explicitly configured list of excluded requesters.

    This catches only the exact addresses given, such as those listed in the files that
    ``s3_log_extraction.config.get_excluded_ips`` reads for one stage. It exists for
    actors identified individually by review, such as a periodic mirror whose plain geographic label makes
    it invisible to the label-based predicate above. It does NOT catch neighbouring addresses in the same
    network, other addresses the same actor may move to, or any requester by behavior or label. An empty
    list excludes nothing.

    Parameters
    ----------
    ip : str
        The requester address, as recorded in the extraction cache.
    excluded_ips : frozenset of str
        The configured addresses to exclude, in canonical text form.

    Returns
    -------
    bool
        Whether ``ip`` is one of ``excluded_ips``.
    """
    is_excluded = ip in excluded_ips
    return is_excluded


def is_resolved_region(region_label: str | None, /) -> bool:
    """
    Determine whether a region/service label (as produced by a region resolver) names an actual place.

    A resolved label always pairs a top-level code with a subdivision of it, written as ``"USA/CA"``
    (ISO 3166-1 alpha-3 country code and ISO 3166-2 subdivision code) for a geographic location or as
    ``"AWS/us-east-1"`` for a cloud service region. The slash is what makes the label resolved.

    Labels without a slash name no location. Some of them are unresolved outcomes of geolocation
    (``"unknown"``, ``"undetermined"``, ``"missing"``, ``"bogon"``) and others are services whose region
    was never reported (``"GitHub"``, ``"VPN"``). A ``None`` label, as found in summaries written by earlier
    versions for an address that could not be geolocated, is unresolved as well.
    """
    return region_label is not None and "/" in region_label


_DEFAULT_REGION_CODES_TO_COORDINATES = {
    # Included for testing/demo purposes
    "AWS/us-east-2": {"latitude": 39.9612, "longitude": -82.9988},
    "GCP/us-central1": {"latitude": 41.2619, "longitude": -95.8608},
    # Skip unknowable entries
    **{label: {"latitude": None, "longitude": None} for label in EXCLUDED_REGION_LABELS},
}
