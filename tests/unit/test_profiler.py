"""Unit tests for geometry parsing and dataset profiler logic."""

from __future__ import annotations

from unittest.mock import MagicMock

from urbanflow.ingestion.profiler import (
    DatasetProfiler,
    decode_encoded_polyline,
    haversine_miles,
    parse_link_points,
)
from urbanflow.ingestion.socrata_client import SocrataClient


def test_parse_link_points_valid_and_malformed_cases() -> None:
    valid = parse_link_points("40.8347204,-73.86593 40.83357,-73.86199")
    assert valid.is_valid is True
    assert len(valid.points) == 2

    # Observed anomaly in preview row 4: missing space between coordinates
    concat = parse_link_points("40.8124306,-73.83621140.81201,-73.836031")
    assert concat.is_valid is False
    assert concat.error_reason is not None

    # Observed anomaly in preview row 5: truncated trailing pair
    truncated = parse_link_points("40.7369006,-73.974651 40.73868,-73.973391 40.7472")
    assert truncated.is_valid is False
    assert truncated.error_reason is not None and "malformed_pair" in truncated.error_reason


def test_decode_encoded_polyline_on_real_preview_samples() -> None:
    # Real encoded_poly_line from link_id 4616329 in data/i4gi-tjb9_preview.csv (complete)
    fdr_encoded = (
        "slswFpdobMcJ{Fy@_@sBq@kKeBaDc@eB_@iBs@kC{AuBkAqDqC_EiEyCuCcDaCeT}PuJuIrAhAcE"
        "{CaEkDcEkFsEiD}FiEiHoFcAwA}BoD"
    )
    fdr_result = decode_encoded_polyline(fdr_encoded)
    assert fdr_result.is_valid is True
    assert len(fdr_result.points) >= 10
    assert 0.5 < haversine_miles(fdr_result.points) < 3.0

    # Real encoded_poly_line from link_id 4616253 has a trailing orphan character ('B')
    cbe_encoded = "_pfxF`}yaMdFsWfDmPpH}^lEgTBBBBB"
    cbe_result = decode_encoded_polyline(cbe_encoded)
    assert cbe_result.is_valid is False
    assert cbe_result.error_reason == "truncated_polyline"
    assert len(cbe_result.points) == 7


def test_profiler_speed_unit_and_geometry_rescue_on_mocked_rows() -> None:
    mock_client = MagicMock(spec=SocrataClient)
    mock_client.query.return_value = [
        {
            "link_id": "4616253",
            "borough": "Bronx",
            "link_name": "CBE E TAYLOR AVENUE - CASTLE HILL AVENUE",
            "speed": "32.93",
            "travel_time": "77",
            "status": "0",
            "data_as_of": "2026-12-07T10:43:15.000",
            "link_points": "40.8347204,-73.86593 40.8301105,-73.850731",
            "encoded_poly_line": "_pfxF`}yaMdFsWfDmPpH}^lEgT",  # clean 5-point prefix
        },
        {
            "link_id": "4616329",
            "borough": "Manhattan",
            "link_name": "FDR N 25th - 63rd St",
            "speed": "0",
            "travel_time": "0",
            "status": "-101",
            "data_as_of": "2026-12-07T10:43:15.000",
            "link_points": "40.7369006,-73.974651 40.7472",  # truncated
            "encoded_poly_line": (
                "slswFpdobMcJ{Fy@_@sBq@kKeBaDc@eB_@iBs@kC{AuBkAqDqC_EiEyCuCcDaCeT}PuJuIrAhAcE"
                "{CaEkDcEkFsEiD}FiEiHoFcAwA}BoD"
            ),
        },
    ]

    profiler = DatasetProfiler(mock_client)
    res = profiler.profile_geometry_and_speed_units()

    assert res["distinct_links_in_sample"] == 2
    assert res["link_points_valid_count"] == 1
    assert res["encoded_poly_line_valid_count"] == 2
    assert res["encoded_poly_line_rescues_malformed_link_points"] == 1
    assert res["speed_unit_verification"]["valid_observations_checked"] == 1
    mph_ratio = res["speed_unit_verification"]["median_ratio_reported_over_implied_mph"]
    assert mph_ratio is not None and 0.6 < mph_ratio < 1.3
