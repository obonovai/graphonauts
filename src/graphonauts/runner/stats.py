"""Summary statistics over the warm-run elapsed-time window.

The runner records one ``elapsed_s`` value per warm iteration and
feeds the list into ``compute_summary`` after the warm window
closes. The function reports six fields -- mean, median, p95,
stdev, min, max -- chosen to make a reader's mental model
easy: median anchors central tendency, p95 captures the tail
without committing to a particular distributional model, stdev
quantifies spread, and min/max bracket the range. p99 is not
reported at the default warm-run count of 50 because a single-sample
p99 estimator is noisier than useful at that sample size; the raw
``RunMetric`` list is preserved so any consumer that wants p99 (or a
different quantile) can compute it.

The implementation uses only the standard library's ``statistics``
module: no NumPy dependency keeps the runner light and avoids
shipping a multi-megabyte transitive dependency for what is
effectively six arithmetic operations.

Edge cases: empty input returns all zeros (the runner should not
pass an empty list, but defensive). Single-sample input reports
that sample as mean/median/p95/min/max and stdev as zero --
``statistics.stdev`` raises on a single value, and zero is the
right semantic answer (no spread observed).
"""

import statistics


def compute_summary(elapsed_s_values: list[float]) -> dict[str, float]:
    """Reduce a list of per-run elapsed-time values to a summary dict."""
    if not elapsed_s_values:
        return {"mean": 0.0, "median": 0.0, "p95": 0.0, "stdev": 0.0, "min": 0.0, "max": 0.0}
    if len(elapsed_s_values) == 1:
        v = elapsed_s_values[0]
        return {"mean": v, "median": v, "p95": v, "stdev": 0.0, "min": v, "max": v}
    sorted_values = sorted(elapsed_s_values)
    # statistics.quantiles with n=20 yields the 19 internal 5%-quantile
    # boundaries; index 18 is the 95th percentile (95% / 5% = 19, then
    # zero-indexed to 18). Matches the convention runners typically use.
    p95 = statistics.quantiles(sorted_values, n=20)[18]
    return {
        "mean": statistics.mean(sorted_values),
        "median": statistics.median(sorted_values),
        "p95": p95,
        "stdev": statistics.stdev(sorted_values),
        "min": sorted_values[0],
        "max": sorted_values[-1],
    }
