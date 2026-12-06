package com.kaldb.logstore.opensearch;

import static java.util.Collections.emptyMap;

import org.opensearch.index.similarity.SimilarityService;

public class KaldbSimilarityService {
  private static SimilarityService similarityService = null;

  private KaldbSimilarityService() {}

  public static SimilarityService getInstance() {
    if (similarityService == null) {
      similarityService = new SimilarityService(KaldbIndexSettings.getInstance(), null, emptyMap());
    }
    return similarityService;
  }
}
