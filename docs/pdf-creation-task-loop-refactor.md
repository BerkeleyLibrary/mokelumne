# PDF creation Task Loop refactor

Keep `pdf_creation` as a single Dag that can process 10,000 document directories in one run. The current Dag expands the entire discovery result at once, which can exceed Airflow’s mapping limit and overwhelm the scheduler and UI. A Task Loop creates each batch after the previous batch finishes. The run still accumulates task history, so staging should measure performance as the run progresses. [Large batch specification](https://github.com/BerkeleyLibrary/mokelumne/pull/131) · [Airflow Task Loops](https://airflow.apache.org/docs/apache-airflow/3.4.1/authoring-and-scheduling/loops.html)

## Manifest and batching

1. Validate the inputs and prepare the shared scratch directory. During discovery, reuse that run’s `manifest.txt` if it exists. Otherwise, discover documents in the existing sorted order and atomically publish a UTF-8 manifest with one source-relative directory name per line. Reject empty manifests, duplicate directory names, and unsafe paths. New runs discover their own documents. [Manifest example](https://github.com/BerkeleyLibrary/mokelumne/pull/136)
2. Add an integer `batch_size` Dag parameter with a starting default of 25 and a minimum of 1. Validate it against Airflow’s configured mapping limit. Set the loop cap to 10,000 iterations and reject work that would exceed it before mapping begins. Discovery sends the manifest path and document count to downstream tasks.
3. Wrap the existing mapped `process_document` group in a `process_batch` Task Loop. Each iteration reads up to `batch_size` entries from the byte offset returned by the previous iteration. The existing tasks prepare images, determine the document language, submit and poll the Quiabo job, validate the PDF, and publish it. Keep the once-per-run OCR language lookup and allow every already-published document to record its skip even when the lookup is unnecessary. Include the iteration in Quiabo correlation IDs.
4. End each iteration with a task that waits for the document statuses and returns the next offset and whether the batch reached EOF. The gate stops at EOF, including when the final batch is full. Document errors are recorded as outcomes so later batches still run. A manifest read error stops the loop.
5. After the loop, collect one outcome per manifest entry and render the existing HTML report. Failed entries include concise exception details and links to the failed mapped-task logs when available. Fail the Dag after publishing the report if any document failed or an outcome is missing. An existing PDF counts as a successful skip. Apply the existing successful-run scratch cleanup policy.

## Verification

- In the Docker Compose Airflow environment, exercise five documents at batch size two with a stubbed Quiabo response, an existing output, and an early document failure. Verify all three iterations run, repeated map indexes resolve to the correct outcomes, and the HTML report is written before the Dag fails.
- Cover manifest reuse, invalid entries, and EOF on an exact batch boundary with focused regression tests. Run the PDF refactor’s Dag and utility checks in Docker Compose.
- Validate the 10,000-document target in staging with stubbed OCR. Check the number of active batches, scheduler heartbeat, and Grid responsiveness near the end of the run.
