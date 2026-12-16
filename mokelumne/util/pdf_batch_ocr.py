"""Persist Quiabo submissions and enforce their deadlines across Airflow retries."""

import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, cast

from airflow.providers.http.hooks.http import HttpHook
from airflow.sdk import Context, PokeReturnValue
from airflow.sdk.exceptions import AirflowException, AirflowFailException, AirflowSensorTimeout
from requests import RequestException  # type: ignore[import-untyped]

from mokelumne.util import pdf_batch, pdf_utils

RECEIPT = "ocr-job.json"


def receipt_path(workspace: Path) -> Path:
    """Return the canonical location of the submission receipt."""
    return pdf_batch.canonical(workspace / RECEIPT)


def job_endpoint(job: dict) -> str:
    """Validate the status endpoint against the accepted Quiabo job ID."""
    job_id = pdf_batch.path_component(job["job_id"])
    endpoint = job["job_status"]
    if not re.fullmatch(r"[A-Za-z0-9_-]+", job_id) or endpoint not in (
        f"jobs/{job_id}", f"/jobs/{job_id}",
    ):
        raise ValueError("Unexpected Quiabo job status endpoint.")
    return cast(str, endpoint)


# These are extensions of Airflow's HTTP operators.
# pylint: disable-next=too-many-ancestors
class BatchSubmitOcrJobOperator(pdf_utils.SubmitOcrJobOperator):
    """Submit once per workspace and reuse the receipt on retries or clears."""

    def execute(self, context: Context) -> dict[str, Any]:
        """Resume a known job or submit through the ordinary PDF workflow."""
        receipt = receipt_path(Path(self.file_list_path).parent)
        if receipt.exists():
            job: dict = pdf_batch.read_json(receipt)
            if "job_id" not in job:
                raise AirflowFailException("Could not confirm the previous Quiabo submission.")
            return job
        return super().execute(context)

    def _submit(self, context: Context) -> dict[str, Any]:
        """Record a submission intent before contacting Quiabo."""
        receipt = receipt_path(Path(self.file_list_path).parent)
        started = datetime.now(timezone.utc).isoformat()
        intent = {"submitted_at": started}
        if not pdf_batch.write_atomic(receipt, json.dumps(intent)):
            raise AirflowFailException("A Quiabo submission is already recorded for this document.")
        # Batch ordinals disambiguate reused map indexes across iterations.
        self.request_kwargs["json"]["correlation_id"] += f"/batch-{context['loop'].index}"
        response = super()._submit(context)
        job_endpoint(response)
        job = intent | {
            key: response[key] for key in ("job_id", "job_status", "estimated_processing_seconds")
        }
        pdf_batch.write_atomic(receipt, json.dumps(job), replace=True)
        return job


class BatchOcrJobSensor(pdf_utils.OcrJobSensor):  # pylint: disable=too-many-ancestors
    """Poll a job against its original submission time, including Quiabo queue time."""

    template_fields = (
        *pdf_utils.OcrJobSensor.template_fields, "max_total_poll_time", "file_list_path",
    )

    def __init__(self, *, max_total_poll_time: int, file_list_path: str, **kwargs: Any) -> None:
        """Configure the cap in seconds alongside the existing estimate-based timeout."""
        super().__init__(**kwargs)
        self.max_total_poll_time = max_total_poll_time
        self.file_list_path = file_list_path

    def remaining_seconds(self) -> float:
        """Return the remaining time against the immutable submission deadline."""
        submitted = datetime.fromisoformat(self.job["submitted_at"])
        cap = min(
            self.max_total_poll_time,
            float(self.job["estimated_processing_seconds"]) * float(self.timeout_scaling_factor),
        )
        return cap - (datetime.now(timezone.utc) - submitted).total_seconds()

    def pre_execute(self, context: Context) -> None:
        """Clamp the next polling interval to the remaining time."""
        super().pre_execute(context)
        self.max_wait = timedelta(seconds=max(1, min(3600, self.remaining_seconds())))

    def poke(self, context: Context) -> bool | PokeReturnValue:
        """Fail expired jobs before issuing or accepting a status check."""
        receipt = receipt_path(Path(self.file_list_path).parent)
        if receipt.exists():
            saved = pdf_batch.read_json(receipt)
            if "terminal_result" in saved:
                return PokeReturnValue(is_done=True, xcom_value=saved["terminal_result"])
        remaining = self.remaining_seconds()
        if remaining <= 0:
            raise AirflowSensorTimeout("Quiabo polling deadline expired.")
        self.extra_options = {**self.extra_options, "timeout": min(remaining, 60)}
        result = super().poke(context)
        expired = self.remaining_seconds() <= 0
        if isinstance(result, PokeReturnValue) and result:
            saved = self.job | {"terminal": True}
            if not expired:
                payload = result.xcom_value
                if not isinstance(payload, dict):
                    raise AirflowFailException("Quiabo returned an invalid terminal job result.")
                terminal_result = {
                    key: payload[key] for key in ("id", "status", "date_done") if key in payload
                }
                if payload["status"] == "SUCCESS":
                    terminal_result["result"] = {
                        key: payload["result"][key] for key in ("output_path", "sha256")
                    }
                saved["terminal_result"] = terminal_result
            pdf_batch.write_atomic(receipt, json.dumps(saved), replace=True)
        if expired:
            raise AirflowSensorTimeout("Quiabo polling deadline expired.")
        return result


def jobs_are_terminal(directory: Path) -> bool:
    """Confirm every recorded submission is finished before scratch removal."""
    hook = HttpHook(method="GET", http_conn_id=pdf_utils.QUIABO_CONN_ID)
    workspaces = directory.glob("batches/*/work/*")
    for workspace in workspaces:
        receipt = receipt_path(workspace)
        if not receipt.exists():
            continue
        try:
            job = pdf_batch.read_json(receipt)
            if job.get("terminal") is True:
                continue
            if "job_id" not in job:
                return False
            response = hook.run(job_endpoint(job), extra_options={"timeout": 15})
            if not pdf_utils.OcrJobSensor.check_job_completion(response):
                return False
        except (
            AirflowException, RequestException, ValueError, KeyError, TypeError, AttributeError,
        ):
            return False
    return True
