package com.kaldb.testlib;

import static com.kaldb.testlib.MessageUtil.TEST_SOURCE_STRING_PROPERTY;

import com.google.common.io.Files;
import com.kaldb.logstore.LogMessage;
import com.kaldb.logstore.LuceneIndexStoreConfig;
import com.kaldb.logstore.LuceneIndexStoreImpl;
import com.kaldb.logstore.schema.SchemaAwareLogDocumentBuilderImpl;
import com.kaldb.logstore.search.LogIndexSearcherImpl;
import com.kaldb.logstore.search.SearchQuery;
import com.kaldb.logstore.search.SearchResult;
import com.kaldb.logstore.search.SourceFieldFilter;
import com.kaldb.metadata.schema.FieldType;
import com.kaldb.metadata.schema.LuceneFieldDef;
import com.kaldb.proto.trace.Trace;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryStringQueryBuilder;
import org.opensearch.search.aggregations.AggregatorFactories;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramAggregationBuilder;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramInterval;

public class TemporaryLogStoreAndSearcherExtension implements AfterEachCallback {

  public static final long MAX_TIME = Long.MAX_VALUE;

  public static void addMessages(
      LuceneIndexStoreImpl logStore, int low, int high, boolean requireCommit) {

    for (Trace.Span m : SpanUtil.makeSpansWithTimeDifference(low, high, 1, Instant.now())) {
      logStore.addMessage(m);
    }
    if (requireCommit) {
      logStore.commit();
      logStore.refresh();
    }
  }

  public static List<LogMessage> findAllMessages(
      LogIndexSearcherImpl searcher, String dataset, String query, int howMany) {
    return findAllMessages(searcher, dataset, howMany, new QueryStringQueryBuilder(query));
  }

  public static List<LogMessage> findAllMessages(
      LogIndexSearcherImpl searcher, String dataset, int howMany, QueryBuilder queryBuilder) {
    DateHistogramAggregationBuilder dateHistogramAggregationBuilder =
        new DateHistogramAggregationBuilder("1");
    dateHistogramAggregationBuilder
        .field(LogMessage.SystemField.TIME_SINCE_EPOCH.fieldName)
        .fixedInterval(new DateHistogramInterval("1s"));

    SearchResult<LogMessage> results =
        search(
            searcher,
            dataset,
            howMany,
            queryBuilder,
            null,
            new AggregatorFactories.Builder().addAggregator(dateHistogramAggregationBuilder));
    return results.messages();
  }

  /** Runs a local test search using KalDB's default hit ordering. */
  public static SearchResult<LogMessage> search(
      LogIndexSearcherImpl searcher,
      String dataset,
      int howMany,
      QueryBuilder queryBuilder,
      SourceFieldFilter sourceFieldFilter,
      AggregatorFactories.Builder aggregatorFactoriesBuilder) {
    return searcher.search(
        new SearchQuery(
            dataset,
            0L,
            MAX_TIME,
            howMany,
            0,
            List.of(),
            queryBuilder,
            sourceFieldFilter,
            aggregatorFactoriesBuilder));
  }

  public final SimpleMeterRegistry metricsRegistry;
  public LuceneIndexStoreImpl logStore;
  public LogIndexSearcherImpl logSearcher;
  public final File tempFolder;

  // use this method if you do not want to include zookeeper setup or redaction in your tests
  public TemporaryLogStoreAndSearcherExtension(boolean enableFullTextSearch) throws IOException {
    this(
        Duration.of(5, ChronoUnit.MINUTES),
        Duration.of(5, ChronoUnit.MINUTES),
        enableFullTextSearch,
        SchemaAwareLogDocumentBuilderImpl.FieldConflictPolicy.CONVERT_VALUE_AND_DUPLICATE_FIELD);
  }

  public TemporaryLogStoreAndSearcherExtension(
      Duration commitInterval,
      Duration refreshInterval,
      boolean enableFullTextSearch,
      SchemaAwareLogDocumentBuilderImpl.FieldConflictPolicy fieldConflictPolicy)
      throws IOException {
    this.metricsRegistry = new SimpleMeterRegistry();
    this.tempFolder = Files.createTempDir(); // TODO: don't use beta func.
    LuceneIndexStoreConfig indexStoreCfg =
        getIndexStoreConfig(commitInterval, refreshInterval, tempFolder);

    logStore =
        new LuceneIndexStoreImpl(
            indexStoreCfg,
            SchemaAwareLogDocumentBuilderImpl.build(
                fieldConflictPolicy, enableFullTextSearch, metricsRegistry),
            metricsRegistry);

    ConcurrentHashMap<String, LuceneFieldDef> schema = logStore.getSchema();

    // add schema definition for our string property
    schema.put(
        TEST_SOURCE_STRING_PROPERTY,
        new LuceneFieldDef(TEST_SOURCE_STRING_PROPERTY, FieldType.STRING.name, false, true, true));

    logSearcher = new LogIndexSearcherImpl(logStore.getKaldbSearcherManager(), schema);
  }

  public static LuceneIndexStoreConfig getIndexStoreConfig(
      Duration commitInterval, Duration refreshInterval, File tempFolder) throws IOException {
    return new LuceneIndexStoreConfig(
        commitInterval, refreshInterval, tempFolder.getCanonicalPath(), false);
  }

  // Provide a helper to automatically close everything for folks after each test run
  @Override
  public void afterEach(ExtensionContext context) throws Exception {
    this.closeAll();
  }

  public void closeAll() throws Exception {
    if (logStore != null) {
      logStore.close();
    }
    if (logSearcher != null) {
      logSearcher.close();
    }
    FileUtils.deleteDirectory(tempFolder);
    metricsRegistry.close();
  }
}
