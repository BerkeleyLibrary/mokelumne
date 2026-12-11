---
ticket: https://ucblib.atlassian.net/browse/AP-948
---

# Spec for PDF Creation Large Batch Refactor

## Goal

Support the creation of very large batches of PDFs from a single DAG run.

## Justification

Digitization workflows require that we support running the PDF creation tasks over a great number of document directories, often numbering into the thousands. (~10,000 is a good limit.) The current `pdf_creation` DAG runs into at least two problems with this:

1. Because it expands over each document, large batches immediately exceed Airflow's default `max_map_length=1024`.
2. If the limit is raised, the generated tens of thousands of Task Instances overwhelm the scheduler, freeze the UI, and require manual intervention to fix.

Other issues may arise when mapping over tens of thousands of documents, however these are two we've encountered in the well-resourced staging environment.

## Implementation PRs

1. [Process one PDF batch end to end](pr-1-process-one-pdf-batch.md). Introduce both new DAGs and use a three-document fixture to verify the manifest and report handoff.
2. [Orchestrate large PDF runs](pr-2-orchestrate-large-pdf-runs.md). Add sequential dispatch, polling and timeouts, and a single run report.
3. [Clean up PDF scratch and switch to `create_pdfs`](pr-3-clean-up-pdf-scratch.md). Apply safe cleanup to the new workflow and switch the production entry point.

The implementation below describes the completed workflow. Keep `mokelumne/dags/pdf_creation.py` in service through the first two PRs.

## Implementation

### Batching and manifests

- Create `create_pdfs` as the user-facing DAG. Validate the source and destination, discover documents once, and partition them in discovery order. Keep the existing PDF creation parameters and pass the processing parameters to the child.
- Add an integer `batch_size` parameter with a default of 100 and a minimum of 1. Enforce a ceiling at or below Airflow's effective `max_map_length`.
- Rename `pdf_creation` to `_create_pdfs__process_batch`.
- Give each child a run directory under the parent run's `batches/` directory on shared scratch storage. Before triggering the child, write its manifest there with one document directory per line. Preserve each manifest's contents and order across dispatch retries.
- Pass the absolute `manifest_file` path to the child. The child derives its expected batch run directory from the configured scratch root and run identifiers. Require the manifest to resolve inside that directory and each entry to resolve to an immediate subdirectory of the validated source. Restrict direct child triggers through Airflow permissions where practical.
- Each child reads its manifest, expanding over the document list when spawning processing tasks. The parent passes batch references such as child run IDs and file paths through XCom but reads per-document results from the children's JSON reports on shared scratch storage (to cut down on XCom activity and database load).

### Child execution and reports

- Set `max_active_runs=1` on `create_pdfs` so subsequent orchestration runs queue. Let `_create_pdfs__process_batch` inherit Airflow's default run limit.
- Derive each child run ID from the parent run ID and batch number. On dispatch retry, look up that ID. Wait for an existing queued or running child, use the result of an existing terminal child, or create the child with the same ID if it is absent.
- Dispatch child runs one at a time in batch order. Use a deferrable wait keyed to the child run ID and dispatch the next batch only after Airflow confirms that the previous child reached a terminal state. A failed child, including one failed by its DAG run timeout, still allows the next batch to run. Keep the parent task graph bounded even when a small `batch_size` produces many batches.
- Before dispatching its first batch, each parent run waits for any child still queued or running from an earlier parent run to reach a confirmed terminal state. Apply the same wait deadline so an unresolved child cannot overlap with a batch from a later parent.
- Set `max_total_poll_time` to default to 48 hours and accept at most 48 hours per document, including time queued in Quiabo. Give the child a separate `dagrun_timeout` with time for image preparation, OCR polling, and publication. Give the parent's wait a deadline that also covers time the child spends queued. If that deadline expires without a confirmed terminal state, stop dispatching and publish a partial report.
- Write each child's JSON report to shared scratch storage. Publish a single user-facing report for the parent with published, skipped, and failed documents. Identify batches with missing results, documents whose outcome is unknown, and work that was never dispatched. Mark the parent run failed after publishing the report if any document or batch failed or work remains unresolved.

### Cleanup

- Apply `cleanup_after_successful_run` in the parent after successful processing and report publication. Keep manifests and child reports through aggregation.
- Rename `pdf_creation_cleanup` to `clean_up_create_pdfs`. Apply retention and dry-run behavior to parent run directories. Only remove scratch after the parent and its children are terminal and outstanding Quiabo jobs have finished.

## Verification

### Development checks

- Use small fixtures to verify that a dispatch retry reuses the existing child, a child that fails or reaches its DAG run timeout allows later batches to run, and a parent wait that expires before the child is terminal yields a partial report. Verify that cleanup preserves scratch used by active children or outstanding OCR jobs.
- Trigger two parent runs to verify that the second queues while the first is active. Verify that child runs are dispatched in batch order and that a later parent waits for an earlier parent's queued or running child before dispatching its own first batch.

### Staging acceptance

- Run the 10,000-document workload only in staging and only with explicit developer authorization for that run. Confirm that only one child batch is active at a time and check scheduler heartbeat, UI responsiveness, and batch completion times.
- Use representative 100-document batches in staging, including long documents, to evaluate the initial timeout limits.
