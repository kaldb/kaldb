package com.slack.astra.bulkIngestApi;

import com.slack.service.murron.trace.Trace;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/**
 * Wrapper object to enable building a bulk request and awaiting on an asynchronous response to be
 * populated. Completion is retained even when the producer finishes before the caller starts
 * waiting.
 */
public class BulkIngestRequest {
  private final Map<String, List<Trace.Span>> inputDocs;
  private final CompletableFuture<BulkIngestResponse> internalResponse = new CompletableFuture<>();

  protected BulkIngestRequest(Map<String, List<Trace.Span>> inputDocs) {
    this.inputDocs = inputDocs;
  }

  Map<String, List<Trace.Span>> getInputDocs() {
    return inputDocs;
  }

  boolean setResponse(BulkIngestResponse response) {
    return internalResponse.complete(response);
  }

  /** Waits interruptibly for the producer's response, including an already completed response. */
  public BulkIngestResponse getResponse() throws InterruptedException {
    try {
      return internalResponse.get();
    } catch (ExecutionException e) {
      throw new CompletionException(e.getCause());
    }
  }
}
