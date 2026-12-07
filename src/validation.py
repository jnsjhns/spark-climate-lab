# src/validation.py
from operator import add

FIELDS = ["avg_temp_c", "max_temp_c", "min_temp_c", "precip_mm", "wind_kmh", "gust_kmh"]
FIELD_IDX = [7, 8, 9, 10, 11, 12]


def field_statistics(records):
    """Calculate field ranges and temperature, wind, and rain sanity counts.

    A single distributed aggregate collects minima, maxima, and violation
    counts for the converted measurement fields.
    """
    n = len(FIELD_IDX)
    zero = ([float("inf")] * n, [float("-inf")] * n, [0, 0, 0, 0])

    def seq(acc, r):
        """Add one record's measurements and checks to a partition accumulator."""
        mins, maxs, bad = acc
        for i, idx in enumerate(FIELD_IDX):
            v = r[idx]
            if v is not None:
                if v < mins[i]:
                    mins[i] = v
                if v > maxs[i]:
                    maxs[i] = v
        avg, tmax, tmin = r[7], r[8], r[9]
        if avg is not None and tmax is not None and tmin is not None:
            if not (tmin - 0.1 <= avg <= tmax + 0.1):
                bad[0] += 1                      # order violation
        for v in (avg, tmax, tmin):
            if v is not None and (v < -90 or v > 57):
                bad[1] += 1                      # implausible temperature
        if r[12] is not None and r[12] > 150 * 1.852:
            bad[2] += 1                          # gust > 150 knots
        if r[10] is not None and r[10] > 500:
            bad[3] += 1                          # rain > 500 mm
        return acc

    def comb(a, b):
        """Merge two partition accumulators into one result."""
        return ([min(x, y) for x, y in zip(a[0], b[0])],
                [max(x, y) for x, y in zip(a[1], b[1])],
                [x + y for x, y in zip(a[2], b[2])])

    return records.aggregate(zero, seq, comb)


def date_coverage(records):
    """Return each year's first date, last date, and record count."""
    return sorted(
        records
        .map(lambda r: (r[2], (r[1], r[1], 1)))
        .reduceByKey(lambda a, b: (min(a[0], b[0]), max(a[1], b[1]), a[2] + b[2]))
        .collect()
    )


def country_month_profile(monthly, country):
    """Return a country's monthly temperature means weighted by valid days."""
    return sorted(
        monthly
        .filter(lambda r: r[0] == country)
        .map(lambda r: (r[4], (r[5] * r[6], r[6])))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .map(lambda kv: (kv[0], kv[1][0] / kv[1][1]))
        .collect()
    )


def unmapped_codes(records):
    """Count records for each FIPS code without a country mapping."""
    return (records.filter(lambda r: r[6] == "UNMAPPED")
            .map(lambda r: (r[19], 1)).reduceByKey(add).collect())


def build_validation_report(records, monthly, yearly_station, n_records,
                            counter_values, years_global, top_warming,
                            top_cooling, top_stations, min_days, period_label):
    """Build the temperature validation report from analysis RDDs and metrics."""
    mins, maxs, bad = field_statistics(records)

    lines = [f"TEMPERATURE VALIDATION (GSOD {period_label})",
             "", f"Records parsed: {n_records}", "",
             "Record counters (accumulators):"]
    lines += [f"  {k}: {v}" for k, v in counter_values.items()]

    lines += ["", "Min / max of converted fields:"]
    lines += [f"  {name}: {lo:.2f} / {hi:.2f}"
              for name, lo, hi in zip(FIELDS, mins, maxs)]

    lines += ["", "Sanity checks:",
              f"  tempmin <= tempavg <= tempmax violated: {bad[0]}",
              f"  temperatures outside -90..57 C: {bad[1]}",
              f"  gusts above 150 knots: {bad[2]}",
              f"  daily rain above 500 mm: {bad[3]}"]

    lines += ["", "Coverage per year (first date, last date, records):"]
    lines += [f"  {y}: {a} .. {b}, {c}" for y, (a, b, c) in date_coverage(records)]

    lines += ["", f"Stations per year below {min_days} valid days:"]
    lines += [f"  {y}: {c}" for y, c in sorted(
        yearly_station.filter(lambda r: r[5] < min_days)
        .map(lambda r: (r[3], 1)).reduceByKey(add).collect())]

    lines += ["", "Global yearly means (year, avg C, station-days):"]
    lines += [f"  {y}: {t:.3f} C, {d}" for y, t, d in years_global]

    lines += ["", "Unmapped FIPS codes (code, records):"]
    lines += [f"  {c}: {n}" for c, n in unmapped_codes(records)]

    lines += ["", "Hemisphere check (month: mean C):"]
    for country in ("AUSTRALIA", "NORWAY"):
        profile = country_month_profile(monthly, country)
        lines.append(f"  {country}: " + ", ".join(f"{m}:{t:.1f}" for m, t in profile))

    lines += ["", "Known stations (country, id, name, year, avg C, days):"]
    lines += [f"  {r}" for r in yearly_station
              .filter(lambda r: "LISBOA" in r[2] or "OSLO" in r[2]).take(12)]

    lines += ["", "Top warming countries:"] + [f"  {r}" for r in top_warming]
    lines += ["", "Top cooling countries:"] + [f"  {r}" for r in top_cooling]
    lines += ["", "Top 10 daily max temperature (C, station, country, date):"]
    lines += [f"  {r}" for r in top_stations]

    if len(years_global) > 1:
        lines += ["", f"Temperature tendencies over {period_label} are not climate trends."]
    else:
        lines += ["", "A temperature trend requires at least two years of data."]
    return lines

def build_precipitation_validation(records, seasonal_results):
    """Build precipitation quality checks and verify seasonal aggregation counts.

    The report includes missing and unusual values, country coverage, and a
    comparison between eligible input observations and aggregated counts.
    """

    total = records.count()

    # Missing precipitation measurements
    missing = records.filter(
        lambda r: r[10] is None
    ).count()

    # Reported precipitation measurements
    valid = records.filter(
        lambda r: r[10] is not None
    )

    valid_count = valid.count()

    # Zero precipitation measurements
    zero_count = valid.filter(
        lambda r: r[10] == 0
    ).count()

    # Negative precipitation measurements
    negative_count = valid.filter(
        lambda r: r[10] < 0
    ).count()

    # Unusually high precipitation measurements
    high_count = valid.filter(
        lambda r: r[10] > 500
    ).count()

    coverage = valid_count / total * 100 if total else 0

    lines = [
        "PRECIPITATION VALIDATION",
        "",
        f"Total records: {total}",
        f"Reported precipitation records: {valid_count}",
        f"Missing precipitation records: {missing}",
        f"Zero precipitation records: {zero_count}",
        f"Negative precipitation records: {negative_count}",
        f"Daily precipitation above 500 mm: {high_count}",
        f"Precipitation coverage: {coverage:.2f}%"
    ]

    # Calculate precipitation coverage per country
    country_coverage = (
        records
        .filter(lambda r: r[6] != "UNMAPPED")
        .map(lambda r: (
            r[6],
            (1, int(r[10] is not None))
        ))
        .reduceByKey(lambda a, b: (
            a[0] + b[0],
            a[1] + b[1]
        ))
        .collect()
    )

    lines += ["", "Precipitation coverage per country:"]

    for country, (total_days, reported_days) in sorted(country_coverage):

        percentage = reported_days / total_days * 100

        lines.append(
            f"  {country}: {reported_days}/{total_days} "
            f"station-days ({percentage:.2f}%)"
        )

    # Verify seasonal observation counts
    expected_count = valid.filter(
        lambda r: r[6] != "UNMAPPED"
        and r[4] != "unknown"
    ).count()

    seasonal_count = seasonal_results.map(
        lambda r: r[3]
    ).sum()

    lines += [
        "",
        "Seasonal observation count verification:",
        f"Expected observations: {expected_count}",
        f"Aggregated observations: {seasonal_count}",
        f"Count verification passed: {expected_count == seasonal_count}"
    ]

    return lines