"""Test for GEM rules."""

from pathlib import Path
from unittest.mock import patch

import pytest

from rundetection.job_requests import JobRequest
from rundetection.rules.gem_rules import (
    GEMDoAbsorbCorrectionsRule,
    GEMInputModeRule,
    GEMMultipleScatteringRule,
    GEMOffsetFileRule,
    GEMRietveldPDFVanEmptyRule,
    GEMStitchRule,
    GEMVanNormRule,
)


@pytest.fixture
def job_request():
    """
    Job request fixture
    :return: job request.
    """
    return JobRequest(
        run_number=100,
        filepath=Path("test/test_data/e2e_data/NDXGEM/Instrument/data/cycle_22_04/GEM00102137.nxs"),
        experiment_title="Test experiment",
        additional_values={
            "cycle": "cycle_22_04",
            "rietveldvanrunnumbers": 100,
            "rietveldemptyrunnumbers": 200,
            "pdfvanrunnumbers": 300,
            "pdfemptyrunnumbers": 400,
        },
        additional_requests=[],
        raw_frames=3,
        good_frames=1,
        users="",
        run_start="",
        run_end="",
        instrument="gem",
        experiment_number="",
    )


@pytest.fixture
def gem_stitch_rule_true():
    """
    Stitch rule fixture for true
    :return: GEMStitchRule.
    """
    return GEMStitchRule(value=True)


@pytest.fixture
def gem_stitch_rule_false():
    """
    Stitch rule fixture for false
    :return: GEMStitchRule.
    """
    return GEMStitchRule(value=False)


def test_gem_stitch_rule_false(job_request, gem_stitch_rule_false):
    """Test for GEMStitchRule when value is False."""
    gem_stitch_rule_false.verify(job_request)
    assert not job_request.additional_requests


def test_verify_with_single_run(gem_stitch_rule_true, job_request):
    """
    Test not added for single run
    :param gem_stitch_rule_true: stitch rule fixture
    :param job_request: job request fixture
    :return: none.
    """
    with (
        patch("rundetection.ingestion.ingest.get_run_title", return_value="Test experiment"),
        patch("pathlib.Path.exists", return_value=False),
    ):
        gem_stitch_rule_true.verify(job_request)
    assert not job_request.additional_requests


def test_verify_multiple_runs(gem_stitch_rule_true, job_request, tmp_path):
    """
    Test additional requests are included with other rules applied
    :param gem_stitch_rule_true: rule fixture
    :param job_request: job request fixture
    :return: None.
    """
    with (
        patch("rundetection.rules.gem_rules.GEMStitchRule._get_runs_to_stitch", return_value=[1, 2, 3]),
    ):
        rule = GEMOffsetFileRule("somefile.cal")
        rule.verify(job_request)
        rule = GEMInputModeRule("Summed")
        rule.verify(job_request)
        rule = GEMVanNormRule(True)
        rule.verify(job_request)
        rule = GEMDoAbsorbCorrectionsRule(True)
        rule.verify(job_request)
        rule = GEMMultipleScatteringRule(True)
        rule.verify(job_request)
        rule = GEMRietveldPDFVanEmptyRule(
            {
                "rietveld": {"vanadium_run_numbers": 100, "empty_run_numbers": 200},
                "pdf": {"vanadium_run_numbers": 300, "empty_run_numbers": 400},
            }
        )
        rule.verify(job_request)
        rule = GEMStitchRule(value=True)
        rule.verify(job_request)

    gem_stitch_rule_true.verify(job_request)

    assert len(job_request.additional_requests) == 1
    assert job_request.additional_requests[0].additional_values["offset_file"] == "somefile.cal"


def test_get_runs_to_stitch_stops_at_different_title(tmp_path):
    """Test that _get_runs_to_stitch stops when it encounters a run with a different title."""
    for run_number in range(2, 6):
        (tmp_path / f"GEM{run_number}.nxs").touch()

    titles = {
        "GEM5.nxs": "Test experiment",
        "GEM4.nxs": "Test experiment",
        "GEM3.nxs": "Test experiment",
        "GEM2.nxs": "Different experiment",
    }

    with patch(
        "rundetection.rules.gem_rules.get_run_title",
        side_effect=lambda path: titles[path.name],
    ):
        run_numbers = GEMStitchRule._get_runs_to_stitch(
            tmp_path / "GEM5.nxs", 5, "Test experiment"
        )

    assert run_numbers == [5, 4, 3]


def test_gem_input_mode_rule(job_request):
    """Test for GEMInputModeRule."""
    rule = GEMInputModeRule("Summed")
    rule.verify(job_request)
    assert job_request.additional_values["input_mode"] == "Summed"


def test_gem_van_norm_rule(job_request):
    """Test for GEMVanNormRule."""
    rule = GEMVanNormRule(True)
    rule.verify(job_request)
    assert job_request.additional_values["van_norm"] is True


def test_gem_do_absorb_corrections_rule(job_request):
    """Test for GEMDoAbsorbCorrectionsRule."""
    rule = GEMDoAbsorbCorrectionsRule(True)
    rule.verify(job_request)
    assert job_request.additional_values["do_absorb_corrections"] is True


def test_gem_multiple_scattering_rule(job_request):
    """Test for GEMMultipleScatteringRule."""
    rule = GEMMultipleScatteringRule(True)
    rule.verify(job_request)
    assert job_request.additional_values["multiple_scattering"] is True


def test_gem_offset_file_rule(job_request):
    """Test for GEMOffsetFileRule."""
    rule = GEMOffsetFileRule("offsets_2023_cycle231.cal")
    rule.verify(job_request)
    assert job_request.additional_values["offset_file"] == "offsets_2023_cycle231.cal"


def test_gem_rietveld_pdf_van_empty_rule(job_request):
    """Test for GEMRietveldPDFVanEmptyRule."""
    rule = GEMRietveldPDFVanEmptyRule(
        {
            "rietveld": {"vanadium_run_numbers": 100, "empty_run_numbers": 200},
            "pdf": {"vanadium_run_numbers": 300, "empty_run_numbers": 400},
        }
    )
    expected_values = {
        "rietveldvanrunnumbers": 100,
        "rietveldemptyrunnumbers": 200,
        "pdfvanrunnumbers": 300,
        "pdfemptyrunnumbers": 400,
    }
    rule.verify(job_request)
    assert job_request.additional_values["rietveldvanrunnumbers"] == expected_values["rietveldvanrunnumbers"]
    assert job_request.additional_values["rietveldemptyrunnumbers"] == expected_values["rietveldemptyrunnumbers"]
    assert job_request.additional_values["pdfvanrunnumbers"] == expected_values["pdfvanrunnumbers"]
    assert job_request.additional_values["pdfemptyrunnumbers"] == expected_values["pdfemptyrunnumbers"]
