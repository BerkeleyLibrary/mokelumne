# Create searchable PDFs

Trigger `create_pdfs` with the source and destination volumes and relative subdirectories. Each immediate source directory containing TIFF or JPEG pages becomes a document. The Dag scans the source once, sorts directories by name and saves that order in batch manifests. Existing destination PDFs are skipped. Language selection, resolution and per-document OCR processing follow the same rules for every batch.

`batch_size` defaults to 100 documents, or the configured map limit if smaller. The ceiling is the lower of 1,024 and Airflow's `[core] max_map_length`. A 10,000-document request at the default size produces 100 child runs. One parent runs at a time. Its dispatcher defers while waiting for each `_create_pdfs__process_batch` run, and the child Dag also allows one active run across parents.

## Timeouts and retries

`max_total_poll_time` is measured in days from submission to Quiabo, including queue time. Its default and maximum are two days. `max_poll_interval` is measured in hours. The child has a 72-hour run timeout for image preparation, OCR and publication. The parent allows 144 hours per batch including time queued in Airflow. These initial limits require validation with representative staging documents.

A dispatch retry looks up the same child ID and retains the original manifest and deadline. A confirmed failed child, including a child that Airflow timed out, allows the next batch to start. If the parent cannot confirm a terminal state by its deadline, it stops dispatching.

## Reports and scratch

Open the parent run's **Files** tab for the combined report. It identifies published, skipped and failed documents, batch failures, unknown outcomes and documents never dispatched. The parent fails after publishing the report if any work failed or remains unresolved.

`pdf_creation_scratch_base` must be mounted at the same absolute path on workers and Quiabo. Each batch lives under `<scratch>/<parent run ID>/batches/<child run ID>/`. Its manifest, dispatch record, document workspaces and JSON report are retained through aggregation. Successful parents remove their scratch by default. Disable `cleanup_after_successful_run` to retain it. Retained runs can be cleaned by the [cleanup Dag](pdf-creation-cleanup-dag.md).

## Airflow configuration

Provision a FAB role named `PDF Batch Dispatcher` before parsing the child Dag. Assign it to the service account used by the `pdf_batch_api` HTTP connection. Supply the Airflow API host, port when needed, login and password. The child grants this role permission to read and trigger its runs. Grant operators trigger permission on the parent. FAB's global Dag edit and run-create grants also permit direct child triggers, so review role assignments where that distinction is required. The child verifies its run ID, manifest and processing parameters against the parent's dispatch record.

Local Compose creates the role and provisions the service account and connection when `PDF_BATCH_API_PASSWORD` is set. Fresh development environments generate this password with `scripts/setup_dev.py`. For an existing environment, set it in `.env` and run `docker compose run --rm airflow-init`. Keep both Dags unpaused for processing.

The PDF trigger form reads deployment overrides from the Dag processor environment. Existing `AIRFLOW_VAR_PDF_CREATION_<PARAMETER>_TITLE`, `_DESCRIPTION` and JSON-encoded `_DEFAULT` names are supported.
