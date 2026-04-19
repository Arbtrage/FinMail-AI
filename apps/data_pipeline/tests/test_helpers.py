from apps.data_pipeline.common.utils.helpers import chunked


def test_chunked_yields_batches() -> None:
    assert list(chunked([1, 2, 3, 4], 2)) == [[1, 2], [3, 4]]


def test_chunked_last_partial() -> None:
    assert list(chunked([1, 2, 3], 2)) == [[1, 2], [3]]
