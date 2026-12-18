"""Rules for GEM."""

from __future__ import annotations

from copy import deepcopy
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from rundetection.job_requests import JobRequest
from rundetection.ingestion.ingest import get_run_title
from rundetection.rules.rule import Rule


class GEMStitchRule(Rule[bool]):
    """Rule to stitch runs together, modeled off of MARI's MariStitchRule."""

    def __init__(self, value: bool) -> None:
        """
        Initialize the GEMStitchRule.

        :param value: The value of the rule.
        :return: None.
        """
        super().__init__(value)
        self.should_be_last = True

    @staticmethod
    def _get_runs_to_stitch(run_path: Path, run_number: int, run_title: str) -> list[int]:
        run_numbers = []
        while run_path.exists():
            if get_run_title(run_path) != run_title:
                break
            run_numbers.append(run_number)
            run_number -= 1
            run_path = Path(run_path.parent, f"GEM{run_number}.nxs")
        return run_numbers

    def verify(self, job_request: JobRequest) -> None:
        """
        Verify the rule against the job request.

        Stitches together multiple GEM runs if they have the same title.

        :param job_request: The job request to verify.
        :return: None.
        """
        if not self._value:  # if the stitch rule is set to false, skip
            return

        run_numbers = self._get_runs_to_stitch(
            job_request.filepath, job_request.run_number, job_request.experiment_title
        )
        if len(run_numbers) > 1:
            additional_request = deepcopy(job_request)
            additional_request.additional_values["runno"] = run_numbers
            additional_request.additional_values["stitch"] = True
            additional_request.additional_values["offset_file"] = job_request.additional_values["offset_file"]
            additional_request.additional_values["input_mode"] = job_request.additional_values["input_mode"]
            additional_request.additional_values["van_norm"] = job_request.additional_values["van_norm"]
            additional_request.additional_values["do_absorb_corrections"] = job_request.additional_values[
                "do_absorb_corrections"
            ]
            additional_request.additional_values["multiple_scattering"] = job_request.additional_values[
                "multiple_scattering"
            ]
            additional_request.additional_values["rietveldvanrunnumbers"] = job_request.additional_values[
                "rietveldvanrunnumbers"
            ]
            additional_request.additional_values["rietveldemptyrunnumbers"] = job_request.additional_values[
                "rietveldemptyrunnumbers"
            ]
            additional_request.additional_values["pdfvanrunnumbers"] = job_request.additional_values["pdfvanrunnumbers"]
            additional_request.additional_values["pdfemptyrunnumbers"] = job_request.additional_values[
                "pdfemptyrunnumbers"
            ]
            job_request.additional_requests.append(additional_request)


class GEMInputModeRule(Rule[str]):
    """Rule to set the GEM input mode in the job request's additional values."""

    def verify(self, job_request: JobRequest) -> None:
        """
        Verify the rule against the job request. Sets the GEM input mode in the job request's additional values.

        :param job_request: The job request to verify.
        :return: None.
        """
        job_request.additional_values["input_mode"] = self._value


class GEMVanNormRule(Rule[bool]):
    """Rule to set the GEM vanadium normalization flag in the job request's additional values."""

    def verify(self, job_request: JobRequest) -> None:
        """
        Verify the rule against the job request.
        Sets the GEM vanadium normalization flag in the job request's additional values.

        :param job_request: The job request to verify.
        :return: None.
        """
        job_request.additional_values["van_norm"] = self._value


class GEMDoAbsorbCorrectionsRule(Rule[bool]):
    """Rule to set the GEM absorb corrections flag in the job request's additional values."""

    def verify(self, job_request: JobRequest) -> None:
        """
        Verify the rule against the job request.
        Sets the GEM absorb corrections flag in the job request's additional values.

        :param job_request: The job request to verify.
        :return: None.
        """
        job_request.additional_values["do_absorb_corrections"] = self._value


class GEMMultipleScatteringRule(Rule[bool]):
    """Rule to set the GEM multiple scattering flag in the job request's additional values."""

    def verify(self, job_request: JobRequest) -> None:
        """
        Verify the rule against the job request.
        Sets the GEM multiple scattering flag in the job request's additional values.

        :param job_request: The job request to verify.
        :return: None.
        """
        job_request.additional_values["multiple_scattering"] = self._value


class GEMRietveldPDFVanEmptyRule(Rule[dict[str, dict[str, str]]]):
    """Rule to set the GEM Rietveld PDF vanadium and empty run numbers in the job request's additional values."""

    def verify(self, job_request: JobRequest) -> None:
        """
        Verify the rule against the job request.
        Sets the GEM Rietveld PDF vanadium and empty run numbers in the job request's additional values.

        :param job_request: The job request to verify.
        :return: None.
        """
        job_request.additional_values["rietveldvanrunnumbers"] = self._value["rietveld"]["vanadium_run_numbers"]
        job_request.additional_values["rietveldemptyrunnumbers"] = self._value["rietveld"]["empty_run_numbers"]
        job_request.additional_values["pdfvanrunnumbers"] = self._value["pdf"]["vanadium_run_numbers"]
        job_request.additional_values["pdfemptyrunnumbers"] = self._value["pdf"]["empty_run_numbers"]


class GEMOffsetFileRule(Rule[str]):
    """Rule to set the GEM offset file in the job request's additional values."""

    def verify(self, job_request: JobRequest) -> None:
        """
        Verify the rule against the job request.
        Sets the GEM offset file in the job request's additional values.

        :param job_request: The job request to verify.
        :return: None.
        """
        job_request.additional_values["offset_file"] = self._value
