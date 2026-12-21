"""PyTest cases for the mokelumne.templates and pdf_report modules."""

from mokelumne.util import pdf_report


def published(
    job_id: str = "job-1",
    output: str = "/dest/a.pdf",
    language: str = "eng",
) -> dict:
    """Build a published result."""
    return {
        "job_id": job_id,
        "status": "PUBLISHED",
        "output_path": output,
        "date_done": "2026-11-04T00:00:00+00:00",
        "error": None,
        "language": language,
    }


class TestRenderResultsHtml:
    """Tests for render_results_html."""

    def render(self, results):
        """Render with fixed directories."""
        return pdf_report.render_results_html("/src", "/dest", "eng", results)

    def test_mixed_counts(self):
        """Count published, skipped, and failed results separately, ignoring missing entries."""
        failed = {**published("job-2"), "status": "PUBLISH_FAILED", "error": "disk full"}
        skipped = {
            **published("job-3", "/dest/skipped.pdf"),
            "document": {"source": "/src/skipped", "output": "skipped.pdf"},
            "status": "PDF_ALREADY_EXISTS",
            "language": None,
        }
        html = self.render([published(), failed, skipped, None])
        assert "3 total: 1 published, 1 skipped, 1 failed" in html
        assert "Skipped (1)" in html
        assert "Failed (1)" in html
        assert "Published (1)" in html
        assert "disk full" in html

    def test_skipped_document_is_not_reported_as_an_error(self):
        """Show an existing PDF only in the skipped section with its document path."""
        skipped = {
            **published(output="/dest/skipped.pdf"),
            "document": {"source": "/src/skipped", "output": "skipped.pdf"},
            "status": "PDF_ALREADY_EXISTS",
            "language": None,
            "job_id": None,
        }
        html = self.render([skipped])

        assert "1 total: 0 published, 1 skipped, 0 failed" in html
        assert "Skipped (1)" in html
        assert "/src/skipped" in html
        assert "/dest/skipped.pdf" in html
        assert "Failed (" not in html
        assert "Published (" not in html

    def test_empty(self):
        """Say so when no jobs ran."""
        html = self.render([])
        assert "No jobs were run." in html
        assert "Failed (" not in html

    def test_escapes_html(self):
        """Escape markup in paths and errors."""
        bad = {**published(), "status": "PUBLISH_FAILED", "error": "<script>x</script>"}
        html = self.render([bad])
        assert "<script>" not in html
        assert "&lt;script&gt;" in html

    def test_blank_language_is_automatic(self):
        """Show automatic when no language is set."""
        html = pdf_report.render_results_html("/src", "/dest", "", [])
        assert "automatic" in html

    def test_published_document_languages(self):
        """Show the resolved OCR language for each published document."""
        html = self.render([
            published("job-1", "/dest/a.pdf", "fra"),
            published("job-2", "/dest/b.pdf", "eng+spa"),
        ])

        assert "<dt>Requested OCR language</dt>" in html
        assert "<dd>eng</dd>" in html
        assert "<th>OCR Language</th>" in html

        assert "<td>job-1</td><td>fra</td>" in "".join(html.split())
        assert "<td>job-2</td><td>eng+spa</td>" in "".join(html.split())

    def test_failed_document_languages(self):
        """Show the resolved language when available for failed documents."""
        failed = {
            **published("job-1", language="spa"),
            "document": {"source": "/src/failed-document", "output": "failed.pdf"},
            "status": "OCR_JOB_FAILED",
            "error": "OCR failed",
        }
        unknown = {
            **published("job-2"),
            "status": "PROCESSING_FAILED",
            "language": None,
            "error": "Processing failed",
        }

        html = "".join(self.render([failed, unknown]).split())

        assert "<td>/src/failed-document</td><td>job-1</td>" in html
        assert "<td>job-1</td><td>OCR_JOB_FAILED</td><td>spa</td>" in html
        assert "<td>N/A</td><td>job-2</td><td>PROCESSING_FAILED</td><td>N/A</td>" in html

    def test_failure_details_include_exception_and_airflow_log_link(self):
        """Render captured task exceptions with a link to their Airflow logs."""
        failed = {
            **published("job-1"),
            "status": "PROCESSING_FAILED",
            "error": "One or more processing tasks failed; see failure details.",
            "failure_details": [
                {
                    "task_id": "process_document.await_job_completion",
                    "exception": "AirflowSensorTimeout: Sensor timed out",
                    "log_url": "https://airflow.example/task-log",
                },
            ],
        }

        html = self.render([failed])

        assert "AirflowSensorTimeout: Sensor timed out" in html
        assert (
            '<ahref="https://airflow.example/task-log">ViewAirflowtasklog</a>'
            in "".join(html.split())
        )

    def test_skipped_document_language(self):
        """Show N/A when OCR language was not determined for a skipped document."""
        skipped = {
            **published(output="/dest/skipped.pdf"),
            "document": {"source": "/src/skipped", "output": "skipped.pdf"},
            "status": "PDF_ALREADY_EXISTS",
            "job_id": None,
            "language": None,
        }

        html = "".join(self.render([skipped]).split())

        assert "<td>/dest/skipped.pdf</td><td>N/A</td>" in html


class TestRenderEmailHtml:
    """Tests for render_email_html."""

    def render(self, results):
        """Render an email with fixed directories and report URL."""
        counts = (
            pdf_report.count_results(results)
            if results is not None
            else None
        )

        return pdf_report.render_email_html(
            "/src",
            "/dest",
            counts,
            "https://mokelumne.example.com/results",
        )

    def test_mixed_counts(self):
        """Show counts for published, skipped, and failed documents."""
        failed = {
            **published("job-2"),
            "status": "PUBLISH_FAILED",
            "error": "disk full",
        }
        skipped = {
            **published("job-3"),
            "status": "PDF_ALREADY_EXISTS",
        }

        html = "".join(self.render([
            published(), failed, skipped, None,
        ]).split())

        assert '<thscope="row">Totaldocuments</th><td>3</td>' in html
        assert '<thscope="row">Published</th><td>1</td>' in html
        assert '<thscope="row">Skipped</th><td>1</td>' in html
        assert '<thscope="row">Failed</th><td>1</td>' in html

    def test_failed_documents(self):
        """Notify the user when documents fail to process."""
        failed = {
            **published(),
            "status": "PUBLISH_FAILED",
        }

        html = self.render([failed])

        assert "One or more documents failed to process." in html

    def test_empty_results(self):
        """Report when no documents were processed."""
        html = self.render([])

        assert "No documents were processed." in html

    def test_unavailable_results(self):
        """Do not report misleading counts when results are unavailable."""
        html = self.render(None)

        assert "Document processing results are unavailable." in html
        assert "<table" not in html

    def test_report_link(self):
        """Include a link to the results in Mokelumne."""
        html = self.render([published()])

        assert 'href="https://mokelumne.example.com/results"' in html
        assert "View results in Mokelumne" in html

    def test_source_and_destination(self):
        """Include the source and destination directories."""
        html = self.render([published()])

        assert "/src" in html
        assert "/dest" in html

    def test_escapes_html(self):
        """Escape markup in directory paths."""
        html = pdf_report.render_email_html(
            "/src/<script>x</script>",
            "/dest",
            pdf_report.count_results([]),
            "https://mokelumne.example.com/results",
        )

        assert "<script>" not in html
        assert "&lt;script&gt;" in html


def test_count_results():
    """Count published, skipped, and failed documents separately."""
    results = [
        published(),
        {**published("job-2"), "status": "PDF_ALREADY_EXISTS"},
        {**published("job-3"), "status": "PUBLISH_FAILED"},
        None,
    ]

    assert pdf_report.count_results(results) == {
        "total": 3,
        "published": 1,
        "skipped": 1,
        "failed": 1,
    }


def test_count_results_empty():
    """Return zero counts when no document results exist."""
    assert pdf_report.count_results([]) == {
        "total": 0,
        "published": 0,
        "skipped": 0,
        "failed": 0,
    }
