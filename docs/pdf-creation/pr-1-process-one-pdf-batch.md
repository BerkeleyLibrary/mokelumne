# Process one PDF batch end to end

Parent issue [AP-948](https://ucblib.atlassian.net/browse/AP-948) · [Large batch refactor spec](pdf-creation-large-batch-refactor.md)

## Goal

Run a three-document fixture through `create_pdfs` and `_create_pdfs__process_batch`. Verify that the parent can hand off one ordered manifest and read the child's document results from shared scratch.

## Scope

- Add both DAGs alongside `mokelumne/dags/pdf_creation.py`, which continues to serve production. Base the child's mapped document processing on the current DAG and reuse the existing PDF helpers.
- Have `create_pdfs` validate the source and destination, discover documents in order, and write one manifest under the parent run's `batches/` directory. Pass the absolute manifest path, run identifiers, and existing processing parameters to the child.
- Have the child validate the manifest and process only its listed documents. Write a JSON report on shared scratch for the parent to read. Restrict direct child triggers through Airflow permissions where practical. Use the existing OCR polling and timeout behavior for this fixture run.

## Acceptance criteria

- A Compose run with three documents produces one child run and a JSON report with a published, skipped, and failed result. The parent reads the report from shared scratch. The document results stay out of cross-DAG XCom.
- The child rejects a manifest outside its expected batch directory or a document outside the validated source's immediate subdirectories. It processes the manifest entries in their listed order.
- The existing `pdf_creation` DAG still passes its focused DAG tests. Add fixture coverage for the two new DAGs and the single-batch handoff.
