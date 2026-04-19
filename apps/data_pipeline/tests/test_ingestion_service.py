from apps.data_pipeline.ingestion.service import run_ingestion


def test_run_ingestion_returns_summary() -> None:
    out = run_ingestion()
    assert out["stage"] == "ingestion"
    assert "emails_fetched" in out
    assert "files_written" in out
