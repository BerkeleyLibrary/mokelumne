# Orchestrate large PDF runs

Parent issue [AP-948](https://ucblib.atlassian.net/browse/AP-948) · [Large batch refactor spec](pdf-creation-large-batch-refactor.md)

Depends on [Process one PDF batch end to end](pr-1-process-one-pdf-batch.md).

## Goal

Run an ordered series of batches from one `create_pdfs` run and publish a single report that accounts for the whole input, even if dispatch stops early.

## Scope

- Discover documents once and partition them in discovery order. Add `batch_size` with a default of 100, a minimum of 1, and a ceiling at or below Airflow's effective mapping limit. Preserve each manifest across dispatch retries.
- Limit the parent to one active run and use Airflow's default active-run limit for the child. Give batches deterministic child run IDs and wait deferrably for the exact child. Attach to existing children on retry and confirm that any queued or running child from an earlier parent has reached a terminal state before launching a new batch.
- Define and document the polling intervals and maximum waits for OCR jobs and child DAG runs. Add `max_total_poll_time` with a default and maximum of 48 hours per document, measured from submission so Quiabo queue time counts. Apply it as a cap on the existing estimate-based timeout. Set a separate child `dagrun_timeout` for preparation, OCR, and publication, and a parent wait deadline that also covers time queued in Airflow.
- Publish the parent report from the manifests and child reports on shared scratch. Include published, skipped, failed, unknown, and never-dispatched documents, and identify batches with missing results. Fail the parent after publishing if any work failed or remains unresolved.

## Acceptance criteria

- A small Compose run shows that batches run in order with at most one child active. Retrying dispatch reuses the child and its manifest. A confirmed failed or timed-out child allows the next batch to run.
- A second parent queues behind the first. If the first parent times out while a child is still queued or running, it publishes a partial report and stops dispatching. The second waits for that child's confirmed terminal state under the same wait policy.
- Tests verify that the parent task graph stays the same size as the number of batches grows. Timing tests verify that elapsed queue time counts toward the applicable deadline and retries preserve the deadline.
