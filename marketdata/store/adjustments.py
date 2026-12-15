"""Corporate action price adjustment helpers."""

from __future__ import annotations

import polars as pl


def adjust_prices(
    prices: pl.DataFrame,
    corporate_actions: pl.DataFrame,
    *,
    include_dividends: bool = False,
) -> pl.DataFrame:
    """Derive split-adjusted prices and optionally total-return adjusted prices.

    Convention: for ``action_type == 'split'``, ``value`` is ``new_shares / old_shares``
    (e.g. ``4.0`` for a 4-for-1 split). Any bar with ``date < ex_date`` is divided
    by the cumulative product of split factors whose ``ex_date > date``, and its
    volume is multiplied by that same factor. When ``include_dividends`` is true,
    ``total_return_adj_*`` columns also apply backward dividend factors
    ``1 - dividend / previous_close``. The previous close is adjusted for any
    split effective between that close and the dividend ex-date. Cash dividends
    for the same security and ex-date are summed before computing the factor.
    Dividend actions without a prior close in ``prices`` are rejected rather
    than guessed.
    """
    output_names = (
        "split_adj_open",
        "split_adj_high",
        "split_adj_low",
        "split_adj_close",
        "split_adj_volume",
    )
    if prices.is_empty():
        empty = prices.with_columns(
            pl.col("open").alias(output_names[0]),
            pl.col("high").alias(output_names[1]),
            pl.col("low").alias(output_names[2]),
            pl.col("close").alias(output_names[3]),
            pl.col("volume").alias(output_names[4]),
        )
        if include_dividends:
            empty = empty.with_columns(
                pl.col("open").alias("total_return_adj_open"),
                pl.col("high").alias("total_return_adj_high"),
                pl.col("low").alias("total_return_adj_low"),
                pl.col("close").alias("total_return_adj_close"),
            )
        return empty

    splits = corporate_actions.filter(pl.col("action_type") == "split").select(
        "security_id", "ex_date", "value"
    )
    if not splits.filter((~pl.col("value").is_finite()) | (pl.col("value") <= 0)).is_empty():
        raise ValueError("split action values must be finite and greater than zero")

    dividends = corporate_actions.filter(pl.col("action_type") == "dividend").select(
        "security_id", "ex_date", "value"
    )
    if include_dividends and not dividends.filter(
        (~pl.col("value").is_finite()) | (pl.col("value") < 0)
    ).is_empty():
        raise ValueError("dividend action values must be finite and non-negative")
    if include_dividends and not dividends.is_empty():
        dividends = dividends.group_by("security_id", "ex_date").agg(pl.col("value").sum())

    if splits.is_empty():
        adjusted = prices.with_columns(
            pl.col("open").alias(output_names[0]),
            pl.col("high").alias(output_names[1]),
            pl.col("low").alias(output_names[2]),
            pl.col("close").alias(output_names[3]),
            pl.col("volume").alias(output_names[4]),
        )
        if not include_dividends or dividends.is_empty():
            if include_dividends:
                adjusted = adjusted.with_columns(
                    pl.col("open").alias("total_return_adj_open"),
                    pl.col("high").alias("total_return_adj_high"),
                    pl.col("low").alias("total_return_adj_low"),
                    pl.col("close").alias("total_return_adj_close"),
                )
            return adjusted
        split_rows: list[dict[str, object]] = []
    else:
        split_rows = splits.to_dicts()

    if not splits.is_empty():
        # Cross-join per security_id to find all splits with ex_date > bar date.
        joined = (
            prices.select("security_id", "date")
            .join(splits, on="security_id", how="left")
            .with_columns(
                pl.when(pl.col("ex_date").is_not_null() & (pl.col("date") < pl.col("ex_date")))
                .then(pl.col("value"))
                .otherwise(1.0)
                .alias("_factor")
            )
            .group_by("security_id", "date")
            .agg(pl.col("_factor").product().alias("_cum_split_factor"))
        )
        adjusted = (
            prices.join(joined, on=["security_id", "date"], how="left")
            .with_columns(pl.col("_cum_split_factor").fill_null(1.0))
            .with_columns(
                (pl.col("open") / pl.col("_cum_split_factor")).alias(output_names[0]),
                (pl.col("high") / pl.col("_cum_split_factor")).alias(output_names[1]),
                (pl.col("low") / pl.col("_cum_split_factor")).alias(output_names[2]),
                (pl.col("close") / pl.col("_cum_split_factor")).alias(output_names[3]),
                (pl.col("volume") * pl.col("_cum_split_factor")).alias(output_names[4]),
            )
            .drop("_cum_split_factor")
        )

    if include_dividends:
        if dividends.is_empty():
            adjusted = adjusted.with_columns(
                pl.col("split_adj_open").alias("total_return_adj_open"),
                pl.col("split_adj_high").alias("total_return_adj_high"),
                pl.col("split_adj_low").alias("total_return_adj_low"),
                pl.col("split_adj_close").alias("total_return_adj_close"),
            )
            return adjusted.sort(["security_id", "date"])

        price_rows = prices.select("security_id", "date", "close").to_dicts()
        closes_by_security: dict[str, list[tuple[object, float]]] = {}
        for row in price_rows:
            closes_by_security.setdefault(str(row["security_id"]), []).append(
                (row["date"], float(row["close"]))
            )
        for observations in closes_by_security.values():
            observations.sort(key=lambda item: item[0])

        dividend_rows: list[dict[str, object]] = []
        for dividend in dividends.to_dicts():
            security_id = str(dividend["security_id"])
            ex_date = dividend["ex_date"]
            observations = closes_by_security.get(security_id, [])
            prior = [item for item in observations if item[0] < ex_date]
            if not prior:
                raise ValueError(
                    f"dividend adjustment for {security_id} on {ex_date} requires a prior close"
                )
            prior_date, prior_close = prior[-1]
            if not (prior_close > 0 and prior_close < float("inf")):
                raise ValueError(
                    f"dividend adjustment for {security_id} on {ex_date} requires a "
                    "finite positive previous close"
                )
            intervening_split = 1.0
            for split in split_rows:
                if (
                    split["security_id"] == dividend["security_id"]
                    and prior_date < split["ex_date"] <= ex_date
                ):
                    intervening_split *= float(split["value"])
            split_adjusted_close = prior_close / intervening_split
            cash_dividend = float(dividend["value"])
            if cash_dividend >= split_adjusted_close:
                raise ValueError(
                    f"dividend on {ex_date} for {security_id} must be less than its "
                    "split-adjusted previous close"
                )
            dividend_rows.append(
                {
                    "security_id": security_id,
                    "ex_date": ex_date,
                    "_dividend_factor": 1.0 - cash_dividend / split_adjusted_close,
                }
            )

        factors = (
            prices.select("security_id", "date")
            .join(pl.DataFrame(dividend_rows), on="security_id", how="left")
            .with_columns(
                pl.when(pl.col("ex_date").is_not_null() & (pl.col("date") < pl.col("ex_date")))
                .then(pl.col("_dividend_factor"))
                .otherwise(1.0)
                .alias("_factor")
            )
            .group_by("security_id", "date")
            .agg(pl.col("_factor").product().alias("_cum_dividend_factor"))
        )
        adjusted = (
            adjusted.join(factors, on=["security_id", "date"], how="left")
            .with_columns(pl.col("_cum_dividend_factor").fill_null(1.0))
            .with_columns(
                (pl.col("split_adj_open") * pl.col("_cum_dividend_factor")).alias(
                    "total_return_adj_open"
                ),
                (pl.col("split_adj_high") * pl.col("_cum_dividend_factor")).alias(
                    "total_return_adj_high"
                ),
                (pl.col("split_adj_low") * pl.col("_cum_dividend_factor")).alias(
                    "total_return_adj_low"
                ),
                (pl.col("split_adj_close") * pl.col("_cum_dividend_factor")).alias(
                    "total_return_adj_close"
                ),
            )
            .drop("_cum_dividend_factor")
        )

    return adjusted.sort(["security_id", "date"])
