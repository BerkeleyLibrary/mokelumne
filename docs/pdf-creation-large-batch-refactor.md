# Spec for PDF Creation Large Batch Refactor
## Justification
Given some of our very large preservation asset directories, a single PDF Creation DAG run can be expected to process more than 7,000 image directories into pdfs.  The current pdf_creation DAG performs some validation, then spreads out all image directories into their own processing task group. This is well over the default, suggested maximum task mapping limit of 1,024.

Using this post (https://www.datalane-data.blog/blog/airflow-dynamic-task-mapping/) as a guide to a better DAG, the PDF Creation DAG should be minimally refactored to chunk the discovered documents into managable batches, write these batches into manifest files, then continually run to process them all.

## Refactor requirement spec
  - use Airflow v3.3+ patterns
  - the refactored DAG should work as a controller or orchestrator, creating manifests on the first run, and if manifests exist, processing one manifest each run until finished
  - assume that each subsequent run of the DAG will run sequentially, not in parrallel
  - the discover documents task should be refactored to chunk discovered documents into batches that are then written to manifest files.
  - a manifest file should be something like a basic txt file or a csv with each line representing one 'document' (a directory containing images that will be processed into a pdf)
  - the number of documents in a batch should be a new default param that can be overridden by an airflow variable
  - Since one manually triggered DAG run could encompass numerous follow on runs, all runs that are part of a single manual trigger should share workspace, manifest files, and overall job summary
  - One manually triggered series of DAG runs should have a stable job ID, with an static configuration snapshot and ordered set of batches
  - the html job summary should be refactored to be a machine readable format that can be read by internal runs and ultimately formatted as an html output for all runs after all manifests have been processed

## Discussion cases - what should happen if ...
 - there are less documents than the configured default batch size?  
*a single manifest is created and the dag is rerun with that manifest*
 -  an error happens in the discovery task  
*DAG stops iterating; ends with error*
 - filesystem changes invalidate the 3rd batch run
*DAG stops iterating; ends with error*  
*What about the summary?*
 - a single batch fails completely
*DAG stops iterating; ends with error

## Open questions
 - should the discover documents task also look for completed pdfs in the destination path, or keep that as part of the process document task group?
 - Is an overall manual run summary considered an asset that gets updated in individual batch runs?
 - Do we need to flesh out the manifest contract?
 - Should any scratch cleanup be in scope for this refactor?
 - Should there be a way to pause remaining batches in a run or a way to resume a stalled overall job?


