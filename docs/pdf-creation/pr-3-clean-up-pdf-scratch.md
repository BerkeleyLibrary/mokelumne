# Clean up PDF scratch and switch to `create_pdfs`

Parent issue [AP-948](https://ucblib.atlassian.net/browse/AP-948) · [Large batch refactor spec](pdf-creation-large-batch-refactor.md)

Depends on [Orchestrate large PDF runs](pr-2-orchestrate-large-pdf-runs.md).

## Goal

Make the batched workflow ready for production by deleting scratch only when the parent, its children, and any outstanding OCR jobs are finished.

## Scope

- Have `create_pdfs` record the request for `cleanup_after_successful_run` after successful processing and report publication. Honor it after the parent reaches a terminal state.
- Introduce `clean_up_create_pdfs` with the existing retention, lookback, and dry-run behavior applied to parent run directories. Use the same deletion checks for requested success cleanup and retention cleanup. Record enough about OCR submissions to preserve scratch when a submission's outcome is uncertain.
- Document the production switch to `create_pdfs`, including how to finish in-flight legacy runs and handle scratch from `pdf_creation` before retiring the legacy workflow.

## Acceptance criteria

- Cleanup preserves scratch while the parent or any child is queued or running, while Quiabo still has work outstanding, or when completion cannot be confirmed. Revalidate eligibility and the scratch path before deletion.
- Verify that dry run leaves eligible directories in place, that retention honors both age boundaries, and that success cleanup runs after report publication without removing the published report.
- Follow the staging acceptance checks in the spec before switching production. Validate representative 100-document batches, including long documents. Run the 10,000-document test only in staging and with explicit developer authorization.
