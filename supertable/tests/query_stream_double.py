"""Reusable Arrow-stream test double for query_sql's public contract."""

from __future__ import annotations


class QueryStream:
    def __init__(self, table, failure=None):
        self.schema_as_read = table.schema
        self.schema = table.schema
        self.unsigned = ()
        self.unsigned_inside = ()
        self._table = table
        self._failure = failure
        self.closed = 0
        self._closed = False

    def batches_as_read(self):
        try:
            for batch in self._table.to_batches(max_chunksize=2):
                yield batch
            if self._failure is not None:
                raise self._failure
        finally:
            self.close()

    def batches(self):
        return self.batches_as_read()

    def close(self):
        if not self._closed:
            self.closed = 1
            self._closed = True


def set_query_result(reader, frame, status=None, message=None, failure=None):
    """Configure a mocked DataReader with the stream query_sql consumes."""
    from supertable.data_reader import Status

    status = Status.OK if status is None else status
    if status is Status.OK:
        reader.stream.return_value = QueryStream(frame.to_arrow(), failure=failure)
    else:
        reader.stream.side_effect = RuntimeError(f"stream failed: {message}")
    return reader.stream.return_value
