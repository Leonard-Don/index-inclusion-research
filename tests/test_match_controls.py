from __future__ import annotations

import math
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from index_inclusion_research import match_controls as cli
from index_inclusion_research.pipeline import matching
from index_inclusion_research.pipeline.matching import compute_covariate_balance


def _matching_event(ticker: str, reference_date: str) -> pd.DataFrame:
    return pd.DataFrame([
        {
            "event_id": "e1",
            "market": "CN",
            "ticker": ticker,
            "announce_date": pd.Timestamp(reference_date),
            "inclusion": True,
        }
    ])


@pytest.mark.parametrize("reference_date", ["2024-01-06", "2024-01-08"])
def test_matching_uses_only_rows_before_reference_date(reference_date):
    events = _matching_event("T", reference_date)
    prices = pd.DataFrame(
        [
            ("T", "2024-01-05", 100.0),
            ("T", "2024-01-08", 900.0),
            ("A", "2024-01-05", 100.0),
            ("A", "2024-01-08", 500.0),
            ("B", "2024-01-08", 900.0),
        ],
        columns=["ticker", "date", "mkt_cap"],
    ).assign(market="CN", sector="Finance", ret=0.01)
    prices["date"] = pd.to_datetime(prices["date"])

    matched, diagnostics = matching.build_matched_sample(events, prices, num_controls=1)
    balance = compute_covariate_balance(matched, prices)

    assert matched.loc[matched["treatment_group"] == 0, "ticker"].tolist() == ["A"]
    assert diagnostics["status"].tolist() == ["matched"]
    cap_row = balance.loc[balance["covariate"] == "mkt_cap_log"].iloc[0]
    assert cap_row["treated_mean"] == cap_row["control_mean"] == np.log(100.0)
    return_row = balance.loc[balance["covariate"] == "pre_event_return"].iloc[0]
    assert return_row["treated_mean"] == return_row["control_mean"] == pytest.approx(0.01)


@pytest.mark.parametrize("missing_sector_ticker", ["CN_T1", "CN_C1"])
def test_matching_with_missing_sector_keeps_candidate_and_records_relaxation(missing_sector_ticker):
    events = _matching_event("CN_T1", "2024-01-25")
    prices = _build_prices_for_balance(treated_caps=[1e9], control_caps=[1e9])
    prices["sector"] = prices["sector"].astype("string")
    prices.loc[prices["ticker"] == missing_sector_ticker, "sector"] = pd.NA

    matched, diagnostics = matching.build_matched_sample(events, prices, sector_filter_mode="penalized")

    assert matched.loc[matched["treatment_group"] == 0, "ticker"].tolist() == ["CN_C1"]
    assert diagnostics["sector_relaxed"].tolist() == [True]


def _build_prices_for_balance(
    treated_caps: list[float], control_caps: list[float]
) -> pd.DataFrame:
    rows = []
    base_date = pd.Timestamp("2024-01-01")
    tickers: list[tuple[str, float]] = []
    for i, cap in enumerate(treated_caps, start=1):
        tickers.append((f"CN_T{i}", cap))
    for i, cap in enumerate(control_caps, start=1):
        tickers.append((f"CN_C{i}", cap))
    for ticker, mkt_cap in tickers:
        for offset in range(0, 30):
            rows.append(
                {
                    "market": "CN",
                    "ticker": ticker,
                    "date": base_date + pd.Timedelta(days=offset),
                    "ret": 0.001,
                    "mkt_cap": mkt_cap,
                    "sector": "Finance",
                }
            )
    return pd.DataFrame(rows)


def _build_matched_for_balance(
    n_treated: int, n_control: int, announce: str = "2024-01-25"
) -> pd.DataFrame:
    rows: list[dict[str, object]] = []
    for i in range(1, n_treated + 1):
        rows.append(
            {
                "event_id": f"e{i}",
                "market": "CN",
                "ticker": f"CN_T{i}",
                "treatment_group": 1,
                "announce_date": pd.Timestamp(announce),
                "matched_to_event_id": f"e{i}",
            }
        )
    for i in range(1, n_control + 1):
        matched_event_number = ((i - 1) % n_treated) + 1 if n_treated else 1
        rows.append(
            {
                "event_id": f"e1-ctrl-{i:02d}",
                "market": "CN",
                "ticker": f"CN_C{i}",
                "treatment_group": 0,
                "announce_date": pd.Timestamp(announce),
                "matched_to_event_id": f"e{matched_event_number}",
            }
        )
    return pd.DataFrame(rows)


def test_compute_covariate_balance_schema():
    matched = _build_matched_for_balance(n_treated=4, n_control=4)
    prices = _build_prices_for_balance(
        treated_caps=[1.0e9, 1.05e9, 0.95e9, 1.02e9],
        control_caps=[1.0e9, 1.04e9, 0.96e9, 1.01e9],
    )
    out = compute_covariate_balance(matched, prices, lookback_days=10)
    expected = {
        "market",
        "covariate",
        "treated_mean",
        "control_mean",
        "treated_std",
        "control_std",
        "pooled_std",
        "smd",
        "balanced",
        "n_treated",
        "n_control",
    }
    assert expected.issubset(out.columns)
    assert {"mkt_cap_log", "pre_event_return", "pre_event_volatility"}.issubset(
        set(out["covariate"])
    )


def test_compute_covariate_balance_balanced_when_caps_match():
    matched = _build_matched_for_balance(n_treated=4, n_control=4)
    prices = _build_prices_for_balance(
        treated_caps=[1.0e9, 1.04e9, 0.96e9, 1.02e9],
        control_caps=[1.01e9, 1.03e9, 0.97e9, 1.005e9],
    )
    out = compute_covariate_balance(matched, prices, lookback_days=10)
    cap_row = out.loc[out["covariate"] == "mkt_cap_log"].iloc[0]
    assert cap_row["n_treated"] == 4
    assert cap_row["n_control"] == 4
    assert abs(cap_row["smd"]) < 0.10
    assert bool(cap_row["balanced"]) is True


def test_compute_covariate_balance_imbalanced_when_caps_diverge():
    matched = _build_matched_for_balance(n_treated=4, n_control=4)
    prices = _build_prices_for_balance(
        treated_caps=[1.0e9, 1.05e9, 0.97e9, 1.03e9],
        control_caps=[1e7, 1.5e7, 0.8e7, 1.1e7],
    )
    out = compute_covariate_balance(matched, prices, lookback_days=10)
    cap_row = out.loc[out["covariate"] == "mkt_cap_log"].iloc[0]
    assert math.isfinite(cap_row["smd"])
    assert abs(cap_row["smd"]) > 1.0
    assert bool(cap_row["balanced"]) is False


def test_compute_covariate_balance_threshold_applies():
    matched = _build_matched_for_balance(n_treated=4, n_control=4)
    prices = _build_prices_for_balance(
        treated_caps=[1.0e9, 1.05e9, 0.97e9, 1.03e9],
        control_caps=[1.5e9, 1.55e9, 1.48e9, 1.52e9],
    )
    strict = compute_covariate_balance(matched, prices, lookback_days=10, smd_threshold=0.05)
    lenient = compute_covariate_balance(matched, prices, lookback_days=10, smd_threshold=100.0)
    cap_row_strict = strict.loc[strict["covariate"] == "mkt_cap_log"].iloc[0]
    cap_row_lenient = lenient.loc[lenient["covariate"] == "mkt_cap_log"].iloc[0]
    assert bool(cap_row_lenient["balanced"]) is True
    assert cap_row_strict["smd"] == cap_row_lenient["smd"]
    assert bool(cap_row_strict["balanced"]) is False


def test_compute_covariate_balance_empty_matched_returns_empty_frame():
    empty = pd.DataFrame(columns=["market", "ticker", "treatment_group", "announce_date"])
    prices = _build_prices_for_balance(treated_caps=[1e9], control_caps=[1e9])
    out = compute_covariate_balance(empty, prices)
    assert out.empty
    assert {"market", "covariate", "smd", "balanced"}.issubset(out.columns)


def test_compute_covariate_balance_excludes_unmatched_treated_groups():
    matched = _build_matched_for_balance(n_treated=2, n_control=1)
    prices = _build_prices_for_balance(treated_caps=[1.0e9, 100.0e9], control_caps=[1.0e9])

    out = compute_covariate_balance(matched, prices, lookback_days=10)

    cap_row = out.loc[out["covariate"] == "mkt_cap_log"].iloc[0]
    assert cap_row["n_treated"] == 1
    assert cap_row["n_control"] == 1
    assert np.isclose(cap_row["treated_mean"], cap_row["control_mean"])


def test_compute_covariate_balance_deterministic():
    matched = _build_matched_for_balance(n_treated=3, n_control=3)
    prices = _build_prices_for_balance(
        treated_caps=[1.0e9, 1.05e9, 0.95e9],
        control_caps=[1.01e9, 1.03e9, 0.97e9],
    )
    a = compute_covariate_balance(matched, prices, lookback_days=10)
    b = compute_covariate_balance(matched, prices, lookback_days=10)
    assert np.array_equal(a["smd"].fillna(-9).to_numpy(), b["smd"].fillna(-9).to_numpy())


def test_compute_covariate_balance_uses_grouped_price_history(monkeypatch):
    matched = _build_matched_for_balance(n_treated=1, n_control=1)
    prices = _build_prices_for_balance(treated_caps=[1.0e9], control_caps=[1.01e9])
    seen_lengths: list[int] = []
    original = matching._balance_snapshot

    def wrapped_balance_snapshot(*, prices, market, ticker, reference_date, lookback_days):
        seen_lengths.append(len(prices))
        return original(
            prices=prices,
            market=market,
            ticker=ticker,
            reference_date=reference_date,
            lookback_days=lookback_days,
        )

    monkeypatch.setattr(matching, "_balance_snapshot", wrapped_balance_snapshot)
    out = compute_covariate_balance(matched, prices, lookback_days=10)

    assert not out.empty
    assert seen_lengths
    assert max(seen_lengths) == 30


def test_main_writes_balance_csv_alongside_diagnostics(tmp_path: Path) -> None:
    events = tmp_path / "events.csv"
    pd.DataFrame(
        [
            {
                "market": "CN",
                "index_name": "CSI300",
                "ticker": "CN01",
                "announce_date": "2024-02-05",
                "effective_date": "2024-02-09",
                "event_type": "inclusion",
                "sector": "Industrials",
                "source": "test",
                "note": "",
            }
        ]
    ).to_csv(events, index=False)
    # Pipeline expects events with event_id; build via the CLI helper
    from index_inclusion_research import build_event_sample as bes_cli

    events_clean = tmp_path / "events_clean.csv"
    bes_cli.main(["--input", str(events), "--output", str(events_clean)])

    prices = tmp_path / "prices.csv"
    rows = []
    for ticker in ("CN01", "CN02", "CN03"):
        for offset in range(0, 30):
            date = pd.Timestamp("2024-02-01") + pd.Timedelta(days=offset)
            rows.append(
                {
                    "market": "CN",
                    "ticker": ticker,
                    "date": date.date().isoformat(),
                    "close": 100.0 + offset,
                    "ret": 0.001 if offset > 0 else 0.0,
                    "volume": 1e6,
                    "turnover": 0.01,
                    "mkt_cap": 1e9,
                    "sector": "Industrials",
                }
            )
    pd.DataFrame(rows).to_csv(prices, index=False)

    matched_out = tmp_path / "matched.csv"
    diag_out = tmp_path / "match_diagnostics.csv"
    rc = cli.main(
        [
            "--events",
            str(events_clean),
            "--prices",
            str(prices),
            "--output-events",
            str(matched_out),
            "--output-diagnostics",
            str(diag_out),
        ]
    )
    assert rc == 0
    assert matched_out.exists()
    assert diag_out.exists()
    balance_path = tmp_path / "match_balance.csv"
    assert balance_path.exists()
    balance = pd.read_csv(balance_path)
    assert {"market", "covariate", "smd", "balanced"}.issubset(balance.columns)
