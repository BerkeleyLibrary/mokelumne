# Spec for PDF Creation Large Batch Refactor
## Justification
Given some of our very large preservation asset directories, a single PDF Creation DAG run can be expected to process thousands of document directories into pdfs.  The current pdf_creation DAG performs some validation, then spreads out all image directories into their own processing task group. This is well over the default, suggested maximum task mapping limit of 1,024.

[linked Jira ticket](https://ucblib.atlassian.net/browse/AP-948)

## Goal
Refactor out the preflight tasks from the current PDF Creation DAG to create a new orchestrator/initiator DAG called `create_pdfs` that will 
 - validate the initial DAG runtime params
 - discover documents
 - chunk the discovered documents into managable batches
 - write these batches into manifest files
 - sequentially run a modified pdf creation DAG with a reference to the orchestrator's run ID to process each batch.
 - collect a modified, machine readable summary from all the batch runs

The current `pdf_creation` DAG should be renamed and refactored to `_create_pdfs__process_batch`. It will now accept a reference ID to the orchestration run, the runtime params, and a path to the batch manifest. It will process the batch and return a machine readable summary.


## Refactor requirement spec
  - use Airflow v3.3+ patterns
  - all batch processor runs should be run sequentially, not in parallel
  - the discover documents task should be refactored to chunk discovered documents into batches that are then written to manifest files.
  - a manifest file should be a basic txt file with each line representing one 'document' (a directory path containing images that will be processed into a pdf)
  - the number of documents in a batch should be a new configurable param with a default value
  - Since one manually triggered orchestrator DAG run could encompass numerous follow on processor runs, all runs that are part of a single manual trigger should share workspace, manifest files, and overall job summary
  - the html job summary in the current create pdf DAG should be refactored to be a machine readable format (json) that can be read by the orchestrator and ultimately formatted as an html output for all runs after all manifests have been processed
  - refactor the cleanup to handle the scratch files as well as the manifest files



