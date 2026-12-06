package com.kaldb.logstore.opensearch;

import static com.kaldb.chunkManager.IndexingChunkManager.LIVE_BYTES_INDEXED;
import static com.kaldb.chunkManager.IndexingChunkManager.LIVE_MESSAGES_INDEXED;
import static com.kaldb.logstore.LuceneIndexStoreImpl.MESSAGES_FAILED_COUNTER;
import static com.kaldb.logstore.LuceneIndexStoreImpl.MESSAGES_RECEIVED_COUNTER;
import static com.kaldb.server.KaldbConfig.DEFAULT_START_STOP_DURATION;
import static com.kaldb.testlib.ChunkManagerUtil.TEST_HOST;
import static com.kaldb.testlib.ChunkManagerUtil.TEST_PORT;
import static com.kaldb.testlib.MetricsUtil.getCount;
import static com.kaldb.testlib.MetricsUtil.getValue;
import static com.kaldb.testlib.TemporaryLogStoreAndSearcherExtension.MAX_TIME;
import static com.kaldb.util.AggregatorFactoriesUtil.createTermsAggregatorFactoriesBuilder;
import static org.assertj.core.api.Assertions.assertThat;

import brave.Tracing;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import com.kaldb.blobfs.BlobStore;
import com.kaldb.chunk.SearchContext;
import com.kaldb.chunkManager.IndexingChunkManager;
import com.kaldb.chunkrollover.ChunkRollOverStrategy;
import com.kaldb.chunkrollover.DiskOrMessageCountBasedRolloverStrategy;
import com.kaldb.logstore.LogMessage;
import com.kaldb.logstore.search.SearchQuery;
import com.kaldb.logstore.search.SearchResult;
import com.kaldb.metadata.core.CuratorBuilder;
import com.kaldb.proto.config.KaldbConfigs;
import com.kaldb.proto.trace.Trace;
import com.kaldb.testlib.KaldbConfigUtil;
import com.kaldb.testlib.MessageUtil;
import com.kaldb.testlib.SpanUtil;
import com.kaldb.util.QueryBuilderUtil;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import org.apache.curator.test.TestingServer;
import org.apache.curator.x.async.AsyncCuratorFramework;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.opensearch.search.aggregations.bucket.terms.StringTerms;
import org.opensearch.search.aggregations.bucket.terms.UnmappedTerms;

public class ObjectMapperTest {

  private static final String TEST_KAFKA_PARTITION_ID = "10";
  @TempDir private Path tmpPath;

  private IndexingChunkManager<LogMessage> chunkManager = null;

  private SimpleMeterRegistry metricsRegistry;

  private static final String ZK_PATH_PREFIX = "testZK";
  private BlobStore blobStore;
  private TestingServer localZkServer;
  private AsyncCuratorFramework curatorFramework;

  @BeforeEach
  public void setUp() throws Exception {
    Tracing.newBuilder().build();
    metricsRegistry = new SimpleMeterRegistry();

    localZkServer = new TestingServer();
    localZkServer.start();

    KaldbConfigs.ZookeeperConfig zkConfig =
        KaldbConfigs.ZookeeperConfig.newBuilder()
            .setZkConnectString(localZkServer.getConnectString())
            .setZkPathPrefix(ZK_PATH_PREFIX)
            .setZkSessionTimeoutMs(15000)
            .setZkConnectionTimeoutMs(1500)
            .setSleepBetweenRetriesMs(1000)
            .build();

    curatorFramework = CuratorBuilder.build(metricsRegistry, zkConfig);
  }

  @AfterEach
  public void tearDown() throws TimeoutException, IOException {
    metricsRegistry.close();
    if (chunkManager != null) {
      chunkManager.stopAsync();
      chunkManager.awaitTerminated(DEFAULT_START_STOP_DURATION);
    }
    curatorFramework.unwrap().close();
    localZkServer.stop();
  }

  private void initChunkManager(
      ChunkRollOverStrategy chunkRollOverStrategy,
      BlobStore blobStore,
      ListeningExecutorService listeningExecutorService)
      throws IOException, TimeoutException {
    KaldbConfigs.MetadataStoreConfig metadataStoreConfig =
        KaldbConfigs.MetadataStoreConfig.newBuilder()
            .setMode(KaldbConfigs.MetadataStoreMode.ZOOKEEPER_EXCLUSIVE)
            .setZookeeperConfig(
                KaldbConfigs.ZookeeperConfig.newBuilder()
                    .setZkConnectString(localZkServer.getConnectString())
                    .setZkPathPrefix(ZK_PATH_PREFIX)
                    .setZkSessionTimeoutMs(15000)
                    .setZkConnectionTimeoutMs(1500)
                    .setSleepBetweenRetriesMs(1000)
                    .setZkCacheInitTimeoutMs(1000)
                    .build())
            .build();
    SearchContext searchContext = new SearchContext(TEST_HOST, TEST_PORT);
    chunkManager =
        new IndexingChunkManager<>(
            "testData",
            tmpPath.toFile().getAbsolutePath(),
            chunkRollOverStrategy,
            metricsRegistry,
            blobStore,
            listeningExecutorService,
            curatorFramework,
            searchContext,
            KaldbConfigUtil.makeIndexerConfig(TEST_PORT, 1000, 100),
            metadataStoreConfig);
    chunkManager.startAsync();
    chunkManager.awaitRunning(DEFAULT_START_STOP_DURATION);
  }

  private SearchQuery newTermsAggregatorCountSearchQuery(String name, String fieldName)
      throws IOException {
    return new SearchQuery(
        MessageUtil.TEST_DATASET_NAME,
        0,
        MAX_TIME,
        10,
        0,
        Collections.emptyList(),
        QueryBuilderUtil.generateQueryBuilder("", 0L, MAX_TIME),
        null,
        createTermsAggregatorFactoriesBuilder(
            name, List.of(), fieldName, null, 1, 1, Map.of("_count", "asc")));
  }

  // Error doing map update errorMsg=can't merge a non object mapping [alerts] with an object
  // mapping
  @Test
  public void testAddMessageChildBeforeParent() throws Exception {
    ChunkRollOverStrategy chunkRollOverStrategy =
        new DiskOrMessageCountBasedRolloverStrategy(
            metricsRegistry, 10 * 1024 * 1024 * 1024L, 1000000L);

    initChunkManager(chunkRollOverStrategy, blobStore, MoreExecutors.newDirectExecutorService());

    // child span encountered before the parent.
    List<Trace.Span> messages =
        Arrays.asList(
            SpanUtil.makeSpansCustomKeywordTags("alerts.count", "1", 1),
            SpanUtil.makeSpansCustomKeywordTags("alerts", "1", 2));

    int actualChunkSize = 0;
    int offset = 1;
    for (Trace.Span m : messages) {
      final int msgSize = m.toString().length();
      chunkManager.addMessage(m, msgSize, TEST_KAFKA_PARTITION_ID, offset);
      actualChunkSize += msgSize;
      offset++;

      chunkManager.getActiveChunk().commit();
    }

    // error will be thrown, but ingestion works fine.
    assertThat(getCount(MESSAGES_RECEIVED_COUNTER, metricsRegistry)).isEqualTo(2);
    assertThat(getCount(MESSAGES_FAILED_COUNTER, metricsRegistry)).isEqualTo(0);
    assertThat(getValue(LIVE_MESSAGES_INDEXED, metricsRegistry)).isEqualTo(2);
    assertThat(getValue(LIVE_BYTES_INDEXED, metricsRegistry)).isEqualTo(actualChunkSize);

    // aggregation on alerts.count (child) works but fails for alerts (parents)

    SearchQuery searchQuery = newTermsAggregatorCountSearchQuery("test1", "alerts.count");
    SearchResult<LogMessage> results = chunkManager.query(searchQuery, Duration.ofMillis(3000));
    assertThat(results.hits.size()).isEqualTo(2);
    StringTerms childTerms = (StringTerms) results.internalAggregations.get("test1");
    assertThat(childTerms).isNotNull();
    assertThat(childTerms.getBuckets().size()).isEqualTo(1);

    searchQuery = newTermsAggregatorCountSearchQuery("test1", "alerts");
    results = chunkManager.query(searchQuery, Duration.ofMillis(3000));
    assertThat(results.hits.size()).isEqualTo(2);
    UnmappedTerms parentTerms = (UnmappedTerms) results.internalAggregations.get("test1");
    assertThat(parentTerms).isNotNull();
    assertThat(parentTerms.getBuckets().size()).isEqualTo(0);
  }

  @Test
  public void testAddMessageParentdBeforeChild() throws Exception {
    ChunkRollOverStrategy chunkRollOverStrategy =
        new DiskOrMessageCountBasedRolloverStrategy(
            metricsRegistry, 10 * 1024 * 1024 * 1024L, 1000000L);

    initChunkManager(chunkRollOverStrategy, blobStore, MoreExecutors.newDirectExecutorService());

    // parent span before child span
    List<Trace.Span> messages =
        Arrays.asList(
            SpanUtil.makeSpansCustomKeywordTags("alerts", "1", 1),
            SpanUtil.makeSpansCustomKeywordTags("alerts.count", "1", 2));

    int actualChunkSize = 0;
    int offset = 1;
    for (Trace.Span m : messages) {
      final int msgSize = m.toString().length();
      chunkManager.addMessage(m, msgSize, TEST_KAFKA_PARTITION_ID, offset);
      actualChunkSize += msgSize;
      offset++;

      chunkManager.getActiveChunk().commit();
    }

    // ingestion works fine.
    assertThat(getCount(MESSAGES_RECEIVED_COUNTER, metricsRegistry)).isEqualTo(2);
    assertThat(getCount(MESSAGES_FAILED_COUNTER, metricsRegistry)).isEqualTo(0);
    assertThat(getValue(LIVE_MESSAGES_INDEXED, metricsRegistry)).isEqualTo(2);
    assertThat(getValue(LIVE_BYTES_INDEXED, metricsRegistry)).isEqualTo(actualChunkSize);

    // aggregation on works for both; parent and child

    SearchQuery searchQuery = newTermsAggregatorCountSearchQuery("test1", "alerts.count");
    SearchResult<LogMessage> results = chunkManager.query(searchQuery, Duration.ofMillis(3000));
    assertThat(results.hits.size()).isEqualTo(2);
    StringTerms childTerms = (StringTerms) results.internalAggregations.get("test1");
    assertThat(childTerms).isNotNull();
    assertThat(childTerms.getBuckets().size()).isEqualTo(1);

    searchQuery = newTermsAggregatorCountSearchQuery("test1", "alerts");
    results = chunkManager.query(searchQuery, Duration.ofMillis(3000));
    assertThat(results.hits.size()).isEqualTo(2);
    StringTerms parentTerms = (StringTerms) results.internalAggregations.get("test1");
    assertThat(parentTerms).isNotNull();
    assertThat(parentTerms.getBuckets().size()).isEqualTo(1);
  }
}
