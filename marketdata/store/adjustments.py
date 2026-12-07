"""Corporate action price adjustment helpers."""

from __future__ import annotations

import polars as pl


def adjust_prices(
    prices: pl.DataFrame,
    corporate_actions: pl.DataFrame,
) -> pl.DataFrame:
    """Derive split-adjusted OHLCV columns from raw prices and corporate actions.

    Convention: for ``action_type == 'split'``, ``value`` is ``new_shares / old_shares``
    (e.g. ``4.0`` for a 4-for-1 split). Any bar with ``date < ex_date`` is divided
    by the cumulative product of split factors whose ``ex_date > date``, and its
    volume is multiplied by that same factor.
    """
    output_names = (
        "split_adj_open",
        "split_adj_high",
        "split_adj_low",
        "split_adj_close",
        "split_adj_volume",
    )
    if prices.is_empty():
        return prices.with_columns(
            pl.col("open").alias(output_names[0]),
            pl.col("high").alias(output_names[1]),
            pl.col("low").alias(output_names[2]),
            pl.col("close").alias(output_names[3]),
            pl.col("volume").alias(output_names[4]),
        )

    splits = corporate_actions.filter(pl.col("action_type") == "split").select(
        "security_id", "ex_date", "value"
    )
    if not splits.filter((~pl.col("value").is_finite()) | (pl.col("value") <= 0)).is_empty():
        raise ValueError("split action values must be finite and greater than zero")

    if splits.is_empty():
        return prices.with_columns(
            pl.col("open").alias(output_names[0]),
            pl.col("high").alias(output_names[1]),
            pl.col("low").alias(output_names[2]),
            pl.col("close").alias(output_names[3]),
            pl.col("volume").alias(output_names[4]),
        )

    # Cross-join per security_id to find all splits with ex_date > bar date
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

    return (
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
        .sort(["security_id", "date"])
    )
