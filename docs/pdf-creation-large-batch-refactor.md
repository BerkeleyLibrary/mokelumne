---
ticket: https://ucblib.atlassian.net/browse/AP-948
---

# Spec for PDF Creation Large Batch Refactor

## Goal

Support the creation of very large batches of PDFs from a single DAG run.

## Justification

Digitization workflows require that we support running the PDF creation tasks over very many document directories, often numbers into the thousands. (~10,000 is a good limit.) The current `pdf_creation` DAG runs into at least two problems with this:

1. First, because it expands over each document, large batches immediately exceed Airflow's default `max_map_length=1024`.
2. Second, even with the limit raised, the generated tens of thousands of Task Instances overwhelm the scheduler, freeze the UI, and require manual intervention to fix.

Other issues may arise when mapping over tens of thousands of documents, however these are two we've encountered in the well-resourced staging environment.

## Implementation

- Create a new `create_pdfs` DAG to orchestrate the processing of manageable batches of documents:
  - Support all existing `pdf_creation` params (to be tunneled to the child DAG).
  - Additionally, support setting the `batch_size` (default: 100).
  - Handle document discovery. Pass batches to child runs via the `manifest_file` param described below.
  - Execute child DAGs sequentially: ensure each batch finishes before moving onto the next one.
  - Collate the results of child DAG runs into a single easy-to-read summary for the user.
- Rename the existing `pdf_creation` DAG to `_create_pdfs__process_batch` and refactor it to support being called by `create_pdfs`.
  - Replace document discovery with a new `manifest_file` parameter containing the absolute path to a text file containing the documents for this run to process (newline-separated: one document directory per line).
  - Refactor the summary to a machine-readable (JSON) format to facilitate collation by the parent DAG.
  - Ensure that child runs can easily be associated with the parent run that triggered them.
  - If possible, prevent this from being run manually. It should only be triggered by the `create_pdfs` DAG.
- Rename the existing `pdf_creation_cleanup` DAG to `clean_up_create_pdfs` and refactor to support the above changes.

## Guidelines

- Minimize the size and quantity of data pushed via XCom. (E.g. this is the motivation behind the `manifest_file` param rather than passing a list.)
- Ensure `_create_pdfs__process_batch` run directory is a subdirectory of the parent run directory's `./batches`.
