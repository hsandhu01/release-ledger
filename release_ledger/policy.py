"""Pure policy evaluation. All measurements come from supplied request samples."""
import math

STAGES = (1, 5, 25, 100)
DEFAULT_POLICY = {"minimum_samples": 500, "error_margin": 0.005, "latency_ratio": 1.2}


def wilson(errors, total):
    if not total:
        return None
    z = 1.95996398454
    rate = errors / total
    divisor = 1 + z * z / total
    center = (rate + z * z / (2 * total)) / divisor
    spread = z * math.sqrt(rate * (1 - rate) / total + z * z / (4 * total * total)) / divisor
    return {"low": max(0.0, center - spread), "high": min(1.0, center + spread)}


def evaluate(samples, policy=None):
    policy = policy or DEFAULT_POLICY
    groups = {}
    for variant in ("baseline", "candidate"):
        rows = [row for row in samples if row["variant"] == variant]
        latency = sorted(row["latency_ms"] for row in rows)
        errors = sum(row["status"] >= 500 for row in rows)
        groups[variant] = {
            "samples": len(rows), "errors": errors,
            "error_rate": errors / len(rows) if rows else None,
            "error_interval": wilson(errors, len(rows)),
            "p95_ms": latency[math.ceil(0.95 * len(rows)) - 1] if rows else None,
        }
    baseline, candidate = groups["baseline"], groups["candidate"]
    if min(baseline["samples"], candidate["samples"]) < policy["minimum_samples"]:
        return {"action": "hold", "reason": "insufficient_samples", "groups": groups, "p95_ratio": None}
    ratio = candidate["p95_ms"] / baseline["p95_ms"]
    if ratio > policy["latency_ratio"]:
        action, reason = "abort", "latency_regression"
    elif candidate["error_interval"]["low"] > baseline["error_interval"]["high"] + policy["error_margin"]:
        action, reason = "abort", "error_regression"
    elif candidate["error_interval"]["high"] <= baseline["error_interval"]["high"] + policy["error_margin"]:
        action, reason = "promote", "policy_passed"
    else:
        action, reason = "hold", "inconclusive_error_rate"
    return {"action": action, "reason": reason, "groups": groups, "p95_ratio": ratio}
