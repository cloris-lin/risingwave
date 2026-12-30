"""RisingWave v3.1.0 trial snapshots. Pure stdlib, classic Prometheus exposition."""
import json
import math
import re
import time
from urllib.request import urlopen

BARRIER = "meta_barrier_duration_seconds"
GET = "state_store_get_duration"
HITS = "stream_materialize_cache_hit_count"
TOTAL = "stream_materialize_cache_total_count"
MVIEW = "stream_mview_input_row_count"
SINK = "stream_sink_input_row_count"
INFLIGHT = "in_flight_barrier_nums"
KEEP = {HITS, TOTAL, MVIEW, SINK, INFLIGHT, "process_start_time_seconds"}
KEEP.update(k + tail for k in (BARRIER, GET) for tail in ("_bucket", "_sum", "_count"))
SAMPLE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?\s+(\S+)')
LABEL = re.compile(r'([a-zA-Z_][\w]*)="((?:[^"\\]|\\.)*)"')


def parse(body, url="local"):
    rows = []
    for line in body.splitlines():
        if not line or line.startswith("#"):
            continue
        match = SAMPLE.match(line)
        if not match or match[1] not in KEEP:
            continue
        name, raw, val = match.groups()
        # The selected labels are IDs or numeric histogram bounds.
        labels = dict(LABEL.findall(raw or ""))
        labels["_endpoint"] = url
        val = float(val)
        if not math.isfinite(val):
            raise ValueError(f"Nonfinite {name}")
        rows.append([name, labels, val])
    return rows


def snapshot(urls="http://127.0.0.1:1234/metrics", timeout=10):
    if isinstance(urls, str):
        urls = [urls]
    urls = list(dict.fromkeys(urls))
    rows = []
    for url in urls:
        if "://" not in url:
            url = "http://" + url
        if "/" not in url.split("://", 1)[1]:
            url += "/metrics"
        with urlopen(url, timeout=timeout) as r:
            body = r.read().decode("utf-8")
        if not body.strip() or not ("# HELP" in body or "# TYPE" in body):
            raise ValueError(f"No Prometheus exposition at {url}")
        rows.extend(parse(body, url))
    return {"time": time.time(), "urls": urls, "samples": rows}


def _quantile(buckets, q=0.99):
    # Classic histogram_quantile interpolation, with the final finite
    # bucket as the estimate when the quantile is in +Inf.
    if not buckets or not buckets.get(math.inf):
        return None, None
    rank = q * buckets[math.inf]
    lo = prev = 0.0
    for bound, n in sorted(buckets.items()):
        if n < prev:
            raise ValueError("Non-monotone histogram delta")
        if n >= rank:
            if math.isinf(bound):
                return lo, [lo, None]
            return lo + (bound - lo) * (rank - prev) / (n - prev), [lo, bound]
        lo, prev = bound, n
    raise ValueError("Missing infinite bucket")


def summarize(before, after, table_id=None, sink_id=None, database_id=None):
    """Missing signals are None. Do not compare across restarts or rescaling."""
    if before.get("urls") != after.get("urls"):
        raise ValueError("Endpoints changed")
    def select(sample, name, **where):
        return {tuple(sorted(labels.items())): val
                for key, labels, val in sample["samples"] if key == name
                and all(v is None or labels.get(k) == str(v) for k, v in where.items())}

    if select(before, "process_start_time_seconds") != select(after, "process_start_time_seconds"):
        raise ValueError("Process restarted between snapshots")

    def counter(name, **where):
        a = select(before, name, **where)
        b = select(after, name, **where)
        if a.keys() - b.keys() or any(v < a.get(k, 0) for k, v in b.items()):
            raise ValueError(f"{name} reset or disappeared, rerun the trial")
        return sum(b.values()) - sum(a.values()) if b else None

    result = {}
    for prefix, name, where in (
        ("barrier", BARRIER, {"database_id": database_id}),
        ("get", GET, {"table_id": table_id}),
    ):
        n = counter(name + "_count", **where)
        total = counter(name + "_sum", **where)
        bounds = {dict(k)["le"] for k in select(after, name + "_bucket", **where)}
        buckets = {float(le): counter(name + "_bucket", le=le, **where) for le in bounds}
        if buckets and n != buckets.get(math.inf):
            raise ValueError(f"{name} count does not match +Inf")
        p99, interval = _quantile(buckets)
        result[prefix + "_count"] = int(n) if n is not None else None
        result[prefix + "_p99_s"] = p99
        result[prefix + "_p99_bucket_s"] = interval
        result[prefix + "_mean_s"] = total / n if n and total is not None else None
        result[prefix + "_buckets"] = {str(k): int(v) for k, v in sorted(buckets.items())}

    for key, metric, filters in (
        ("cache_total", TOTAL, {"table_id": table_id}),
        ("cache_hits", HITS, {"table_id": table_id}),
        ("materialize_input_rows", MVIEW, {"table_id": table_id}),
        ("sink_input_rows", SINK, {"sink_id": sink_id}),
    ):
        value = counter(metric, **filters)
        result[key] = int(value) if value is not None else None
    hits, total = result["cache_hits"], result["cache_total"]
    if hits is not None and total is not None and hits > total:
        raise ValueError("More cache hits than lookups, check trial boundaries")
    result["cache_misses"] = total - hits if total is not None and hits is not None else None
    result["cache_hit_ratio"] = hits / total if total and hits is not None else None
    result["actor_labels"] = sorted({dict(k).get("actor_id", "")
                                    for k in select(after, TOTAL, table_id=table_id)})
    result["database_labels"] = sorted({dict(k).get("database_id", "")
                                       for k in select(after, BARRIER + "_count", database_id=database_id)})
    result["in_flight_end"] = sum(select(after, INFLIGHT, database_id=database_id).values()) if select(after, INFLIGHT, database_id=database_id) else None
    return result


if __name__ == "__main__":
    import sys
    print(json.dumps(snapshot(sys.argv[1:] or ["http://127.0.0.1:1234/metrics"])))
