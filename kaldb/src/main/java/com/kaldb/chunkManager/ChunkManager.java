package com.kaldb.chunkManager;

import com.kaldb.logstore.search.SearchQuery;
import com.kaldb.logstore.search.SearchResult;
import com.kaldb.metadata.schema.FieldType;
import com.kaldb.proto.trace.Trace;
import java.io.IOException;
import java.time.Duration;
import java.util.Map;

public interface ChunkManager<T> {
  void addMessage(Trace.Span message, long msgSize, String kafkaPartitionId, long offset)
      throws IOException;

  SearchResult<T> query(SearchQuery query, Duration queryTimeout);

  Map<String, FieldType> getSchema();
}
