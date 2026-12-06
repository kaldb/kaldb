package com.kaldb.server;

import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.Service;
import com.google.common.util.concurrent.ServiceManager;
import com.kaldb.blobfs.BlobStore;
import com.kaldb.blobfs.S3AsyncUtil;
import com.kaldb.bulkIngestApi.BulkIngestApi;
import com.kaldb.bulkIngestApi.BulkIngestKafkaProducer;
import com.kaldb.bulkIngestApi.DatasetRateLimitingService;
import com.kaldb.chunkManager.CachingChunkManager;
import com.kaldb.chunkManager.IndexingChunkManager;
import com.kaldb.clusterManager.CacheNodeAssignmentService;
import com.kaldb.clusterManager.CacheNodeSearchabilityService;
import com.kaldb.clusterManager.ClusterHpaMetricService;
import com.kaldb.clusterManager.ClusterMonitorService;
import com.kaldb.clusterManager.RecoveryTaskAssignmentService;
import com.kaldb.clusterManager.RedactionUpdateService;
import com.kaldb.clusterManager.ReplicaAssignmentService;
import com.kaldb.clusterManager.ReplicaCreationService;
import com.kaldb.clusterManager.ReplicaDeletionService;
import com.kaldb.clusterManager.ReplicaEvictionService;
import com.kaldb.clusterManager.ReplicaRestoreService;
import com.kaldb.clusterManager.SnapshotDeletionService;
import com.kaldb.elasticsearchApi.ElasticsearchApiService;
import com.kaldb.graphApi.GraphConfig;
import com.kaldb.graphApi.GraphService;
import com.kaldb.logstore.LogMessage;
import com.kaldb.logstore.schema.ReservedFields;
import com.kaldb.logstore.search.KaldbDistributedQueryService;
import com.kaldb.logstore.search.KaldbLocalQueryService;
import com.kaldb.metadata.cache.CacheNodeAssignmentStore;
import com.kaldb.metadata.cache.CacheNodeMetadataStore;
import com.kaldb.metadata.cache.CacheSlotMetadataStore;
import com.kaldb.metadata.core.CloseableLifecycleManager;
import com.kaldb.metadata.core.CuratorBuilder;
import com.kaldb.metadata.dataset.DatasetMetadataStore;
import com.kaldb.metadata.fieldredaction.FieldRedactionMetadataStore;
import com.kaldb.metadata.hpa.HpaMetricMetadataStore;
import com.kaldb.metadata.partition.PartitionMetadataStore;
import com.kaldb.metadata.preprocessor.PreprocessorMetadataStore;
import com.kaldb.metadata.recovery.RecoveryNodeMetadataStore;
import com.kaldb.metadata.recovery.RecoveryTaskMetadataStore;
import com.kaldb.metadata.replica.ReplicaMetadataStore;
import com.kaldb.metadata.schema.SchemaUtil;
import com.kaldb.metadata.search.SearchMetadataStore;
import com.kaldb.metadata.snapshot.SnapshotMetadataStore;
import com.kaldb.otlp.OtlpTraceIngestApi;
import com.kaldb.proto.config.KaldbConfigs;
import com.kaldb.proto.metadata.Metadata;
import com.kaldb.proto.schema.Schema;
import com.kaldb.recovery.RecoveryService;
import com.kaldb.util.RuntimeHalterImpl;
import com.kaldb.zipkinApi.TraceFetcher;
import com.kaldb.zipkinApi.ZipkinService;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.binder.jvm.ClassLoaderMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.core.instrument.binder.system.ProcessorMetrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.curator.x.async.AsyncCuratorFramework;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.util.Strings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.s3.S3AsyncClient;

/**
 * Main class of Kaldb that sets up the basic infra needed for all the other end points like an a
 * http server, register monitoring libraries, create config manager etc..
 */
public class Kaldb {
  private static final Logger LOG = LoggerFactory.getLogger(Kaldb.class);

  private final PrometheusMeterRegistry prometheusMeterRegistry;

  private final KaldbConfigs.KaldbConfig kaldbConfig;
  private final S3AsyncClient s3Client;
  protected ServiceManager serviceManager;
  protected AsyncCuratorFramework curatorFramework;

  Kaldb(
      KaldbConfigs.KaldbConfig kaldbConfig,
      S3AsyncClient s3Client,
      PrometheusMeterRegistry prometheusMeterRegistry) {
    this.prometheusMeterRegistry = prometheusMeterRegistry;
    this.kaldbConfig = kaldbConfig;
    this.s3Client = s3Client;
    Metrics.addRegistry(prometheusMeterRegistry);
    LOG.info("Started KalDB process with config: {}", kaldbConfig);
  }

  Kaldb(KaldbConfigs.KaldbConfig kaldbConfig, PrometheusMeterRegistry prometheusMeterRegistry) {
    this(kaldbConfig, S3AsyncUtil.initS3Client(kaldbConfig.getS3Config()), prometheusMeterRegistry);
  }

  public static void main(String[] args) throws Exception {
    if (args.length == 0) {
      LOG.info("Config file is needed a first argument");
    }
    Path configFilePath = Path.of(args[0]);

    KaldbConfig.initFromFile(configFilePath);
    KaldbConfigs.KaldbConfig config = KaldbConfig.get();
    Kaldb kaldb = new Kaldb(KaldbConfig.get(), initPrometheusMeterRegistry(config));
    kaldb.start();
  }

  static PrometheusMeterRegistry initPrometheusMeterRegistry(KaldbConfigs.KaldbConfig config) {
    PrometheusMeterRegistry prometheusMeterRegistry =
        new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    prometheusMeterRegistry
        .config()
        .commonTags(
            "kaldb_cluster_name",
            config.getClusterConfig().getClusterName(),
            "kaldb_env",
            config.getClusterConfig().getEnv(),
            "kaldb_component",
            getComponentTag(config));
    return prometheusMeterRegistry;
  }

  private static String getComponentTag(KaldbConfigs.KaldbConfig config) {
    String component;
    if (config.getNodeRolesList().size() == 1) {
      component = config.getNodeRolesList().get(0).toString();
    } else {
      component = Strings.join(config.getNodeRolesList(), '-');
    }
    return Strings.toRootLowerCase(component);
  }

  public void start() throws Exception {
    setupSystemMetrics(prometheusMeterRegistry);
    addShutdownHook();

    curatorFramework =
        CuratorBuilder.build(
            prometheusMeterRegistry, kaldbConfig.getMetadataStoreConfig().getZookeeperConfig());
    BlobStore blobStore =
        new BlobStore(
            s3Client,
            kaldbConfig.getS3Config().getS3Bucket(),
            kaldbConfig.getS3Config().getS3PathPrefix());

    Set<Service> services =
        getServices(curatorFramework, kaldbConfig, blobStore, prometheusMeterRegistry);
    serviceManager = new ServiceManager(services);
    serviceManager.addListener(getServiceManagerListener(), MoreExecutors.directExecutor());

    serviceManager.startAsync();
  }

  private static Set<Service> getServices(
      AsyncCuratorFramework curatorFramework,
      KaldbConfigs.KaldbConfig kaldbConfig,
      BlobStore blobStore,
      PrometheusMeterRegistry meterRegistry)
      throws Exception {
    Set<Service> services = new HashSet<>();

    HashSet<KaldbConfigs.NodeRole> roles = new HashSet<>(kaldbConfig.getNodeRolesList());

    if (roles.contains(KaldbConfigs.NodeRole.INDEX)) {
      IndexingChunkManager<LogMessage> chunkManager =
          IndexingChunkManager.fromConfig(
              meterRegistry,
              curatorFramework,
              kaldbConfig.getIndexerConfig(),
              kaldbConfig.getMetadataStoreConfig(),
              blobStore,
              kaldbConfig.getS3Config());
      services.add(chunkManager);

      KaldbIndexer indexer =
          new KaldbIndexer(
              chunkManager,
              curatorFramework,
              kaldbConfig.getMetadataStoreConfig(),
              kaldbConfig.getIndexerConfig(),
              kaldbConfig.getIndexerConfig().getKafkaConfig(),
              meterRegistry);
      services.add(indexer);

      KaldbLocalQueryService<LogMessage> searcher =
          new KaldbLocalQueryService<>(
              chunkManager,
              Duration.ofMillis(kaldbConfig.getIndexerConfig().getDefaultQueryTimeoutMs()));
      final int serverPort = kaldbConfig.getIndexerConfig().getServerConfig().getServerPort();
      Duration requestTimeout =
          Duration.ofMillis(kaldbConfig.getIndexerConfig().getServerConfig().getRequestTimeoutMs());

      FieldRedactionMetadataStore fieldRedactionMetadataStore =
          new FieldRedactionMetadataStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry, true);
      RedactionUpdateService redactionUpdateService =
          new RedactionUpdateService(
              fieldRedactionMetadataStore, kaldbConfig.getRedactionUpdateServiceConfig());
      services.add(redactionUpdateService);

      ArmeriaService armeriaService =
          new ArmeriaService.Builder(serverPort, "kaldbIndex", meterRegistry)
              .withRequestTimeout(requestTimeout)
              .withTracing(kaldbConfig.getTracingConfig())
              .withGrpcService(searcher)
              .build();
      services.add(armeriaService);
    }

    if (roles.contains(KaldbConfigs.NodeRole.QUERY)) {
      SearchMetadataStore searchMetadataStore =
          new SearchMetadataStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry, true);
      SnapshotMetadataStore snapshotMetadataStore =
          new SnapshotMetadataStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry);
      DatasetMetadataStore datasetMetadataStore =
          new DatasetMetadataStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry, true);

      services.add(
          new CloseableLifecycleManager(
              KaldbConfigs.NodeRole.QUERY,
              List.of(searchMetadataStore, snapshotMetadataStore, datasetMetadataStore)));

      Duration requestTimeout =
          Duration.ofMillis(kaldbConfig.getQueryConfig().getServerConfig().getRequestTimeoutMs());
      KaldbDistributedQueryService kaldbDistributedQueryService =
          new KaldbDistributedQueryService(
              searchMetadataStore,
              snapshotMetadataStore,
              datasetMetadataStore,
              meterRegistry,
              requestTimeout,
              Duration.ofMillis(kaldbConfig.getQueryConfig().getDefaultQueryTimeoutMs()));
      // TODO: register kaldbDistributedQueryService with CloseableLifecycleManager so shutdown
      // removes its search metadata listener. Generic Closeable support is already available.
      final int serverPort = kaldbConfig.getQueryConfig().getServerConfig().getServerPort();

      GraphConfig graphConfig = GraphConfig.DEFAULT;
      String depGraphConfigFile = kaldbConfig.getQueryConfig().getDepGraphConfigFile();

      if (!depGraphConfigFile.isEmpty()) {
        LOG.info("Loading dependency graph config file: {}", depGraphConfigFile);
        graphConfig = GraphConfig.load(Path.of(depGraphConfigFile));
      } else {
        LOG.info("No dependency graph config file provided, using empty config");
      }

      TraceFetcher tf =
          new TraceFetcher(
              kaldbDistributedQueryService,
              blobStore,
              kaldbConfig.getQueryConfig().getZipkinDefaultMaxSpans(),
              kaldbConfig.getQueryConfig().getZipkinDefaultLookbackMins(),
              kaldbConfig.getQueryConfig().getZipkinDefaultDataFreshnessSecs());

      ArmeriaService armeriaService =
          new ArmeriaService.Builder(serverPort, "kaldbQuery", meterRegistry)
              .withRequestTimeout(requestTimeout)
              .withTracing(kaldbConfig.getTracingConfig())
              .withAnnotatedService(
                  new ElasticsearchApiService(
                      kaldbDistributedQueryService,
                      kaldbConfig.getClusterConfig().getClusterName(),
                      kaldbConfig.getQueryConfig().getServerConfig().getServerAddress(),
                      kaldbConfig.getQueryConfig().getServerConfig().getServerPort(),
                      datasetMetadataStore))
              .withAnnotatedService(new ZipkinService(tf))
              .withAnnotatedService(new GraphService(tf, graphConfig, meterRegistry))
              .withGrpcService(kaldbDistributedQueryService)
              .build();
      services.add(armeriaService);
    }

    if (roles.contains(KaldbConfigs.NodeRole.CACHE)) {
      CachingChunkManager<LogMessage> chunkManager =
          CachingChunkManager.fromConfig(
              meterRegistry,
              curatorFramework,
              kaldbConfig.getMetadataStoreConfig(),
              kaldbConfig.getS3Config(),
              kaldbConfig.getCacheConfig(),
              blobStore);
      services.add(chunkManager);

      HpaMetricMetadataStore hpaMetricMetadataStore =
          new HpaMetricMetadataStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry, true);
      FieldRedactionMetadataStore fieldRedactionMetadataStore =
          new FieldRedactionMetadataStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry, true);

      services.add(
          new CloseableLifecycleManager(
              KaldbConfigs.NodeRole.CACHE, List.of(hpaMetricMetadataStore)));
      HpaMetricPublisherService hpaMetricPublisherService =
          new HpaMetricPublisherService(
              hpaMetricMetadataStore, meterRegistry, Metadata.HpaMetricMetadata.NodeRole.CACHE);
      services.add(hpaMetricPublisherService);
      RedactionUpdateService redactionUpdateService =
          new RedactionUpdateService(
              fieldRedactionMetadataStore, kaldbConfig.getRedactionUpdateServiceConfig());
      services.add(redactionUpdateService);

      KaldbLocalQueryService<LogMessage> searcher =
          new KaldbLocalQueryService<>(
              chunkManager,
              Duration.ofMillis(kaldbConfig.getCacheConfig().getDefaultQueryTimeoutMs()));
      final int serverPort = kaldbConfig.getCacheConfig().getServerConfig().getServerPort();
      Duration requestTimeout =
          Duration.ofMillis(kaldbConfig.getCacheConfig().getServerConfig().getRequestTimeoutMs());
      ArmeriaService armeriaService =
          new ArmeriaService.Builder(serverPort, "kaldbCache", meterRegistry)
              .withRequestTimeout(requestTimeout)
              .withTracing(kaldbConfig.getTracingConfig())
              .withGrpcService(searcher)
              .build();
      services.add(armeriaService);
    }

    if (roles.contains(KaldbConfigs.NodeRole.MANAGER)) {
      final KaldbConfigs.ManagerConfig managerConfig = kaldbConfig.getManagerConfig();
      final int serverPort = managerConfig.getServerConfig().getServerPort();

      ReplicaMetadataStore replicaMetadataStore =
          new ReplicaMetadataStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry);
      SnapshotMetadataStore snapshotMetadataStore =
          new SnapshotMetadataStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry);
      RecoveryTaskMetadataStore recoveryTaskMetadataStore =
          new RecoveryTaskMetadataStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry, true);
      RecoveryNodeMetadataStore recoveryNodeMetadataStore =
          new RecoveryNodeMetadataStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry, true);
      CacheSlotMetadataStore cacheSlotMetadataStore =
          new CacheSlotMetadataStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry);
      DatasetMetadataStore datasetMetadataStore =
          new DatasetMetadataStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry, true);
      PartitionMetadataStore partitionMetadataStore =
          new PartitionMetadataStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry, true);
      HpaMetricMetadataStore hpaMetricMetadataStore =
          new HpaMetricMetadataStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry, true);
      FieldRedactionMetadataStore fieldRedactionMetadataStore =
          new FieldRedactionMetadataStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry, true);

      Duration requestTimeout =
          Duration.ofMillis(kaldbConfig.getManagerConfig().getServerConfig().getRequestTimeoutMs());
      ReplicaRestoreService replicaRestoreService =
          new ReplicaRestoreService(replicaMetadataStore, meterRegistry, managerConfig);
      services.add(replicaRestoreService);

      ArmeriaService armeriaService =
          new ArmeriaService.Builder(serverPort, "kaldbManager", meterRegistry)
              .withRequestTimeout(requestTimeout)
              .withTracing(kaldbConfig.getTracingConfig())
              .withGrpcService(
                  new ManagerApiGrpc(
                      datasetMetadataStore,
                      partitionMetadataStore,
                      snapshotMetadataStore,
                      replicaRestoreService,
                      fieldRedactionMetadataStore,
                      managerConfig.getPartitionAssignmentConfig().getMinNumberOfPartitions()))
              .withStaticFiles("/admin", "admin-ui/")
              .build();
      services.add(armeriaService);

      services.add(
          new CloseableLifecycleManager(
              KaldbConfigs.NodeRole.MANAGER,
              List.of(
                  replicaMetadataStore,
                  snapshotMetadataStore,
                  recoveryTaskMetadataStore,
                  recoveryNodeMetadataStore,
                  cacheSlotMetadataStore,
                  datasetMetadataStore,
                  partitionMetadataStore,
                  hpaMetricMetadataStore)));

      ReplicaCreationService replicaCreationService =
          new ReplicaCreationService(
              replicaMetadataStore, snapshotMetadataStore, managerConfig, meterRegistry);
      services.add(replicaCreationService);

      ReplicaEvictionService replicaEvictionService =
          new ReplicaEvictionService(
              cacheSlotMetadataStore, replicaMetadataStore, managerConfig, meterRegistry);
      services.add(replicaEvictionService);

      RecoveryTaskAssignmentService recoveryTaskAssignmentService =
          new RecoveryTaskAssignmentService(
              recoveryTaskMetadataStore, recoveryNodeMetadataStore, managerConfig, meterRegistry);
      services.add(recoveryTaskAssignmentService);

      ReplicaAssignmentService replicaAssignmentService =
          new ReplicaAssignmentService(
              cacheSlotMetadataStore, replicaMetadataStore, managerConfig, meterRegistry);
      services.add(replicaAssignmentService);

      SnapshotDeletionService snapshotDeletionService =
          new SnapshotDeletionService(
              replicaMetadataStore, snapshotMetadataStore, blobStore, managerConfig, meterRegistry);
      services.add(snapshotDeletionService);

      CacheNodeMetadataStore cacheNodeMetadataStore =
          new CacheNodeMetadataStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry);
      CacheNodeAssignmentStore cacheNodeAssignmentStore =
          new CacheNodeAssignmentStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry);

      ClusterHpaMetricService clusterHpaMetricService =
          new ClusterHpaMetricService(
              replicaMetadataStore,
              cacheSlotMetadataStore,
              hpaMetricMetadataStore,
              cacheNodeMetadataStore,
              snapshotMetadataStore);
      services.add(clusterHpaMetricService);

      ClusterMonitorService clusterMonitorService =
          new ClusterMonitorService(
              replicaMetadataStore,
              snapshotMetadataStore,
              recoveryTaskMetadataStore,
              recoveryNodeMetadataStore,
              cacheSlotMetadataStore,
              datasetMetadataStore,
              cacheNodeAssignmentStore,
              cacheNodeMetadataStore,
              managerConfig,
              meterRegistry);
      services.add(clusterMonitorService);

      ReplicaDeletionService replicaDeletionService =
          new ReplicaDeletionService(
              cacheSlotMetadataStore,
              replicaMetadataStore,
              cacheNodeAssignmentStore,
              managerConfig,
              meterRegistry);
      services.add(replicaDeletionService);

      CacheNodeAssignmentService cacheNodeAssignmentService =
          new CacheNodeAssignmentService(
              meterRegistry,
              managerConfig,
              replicaMetadataStore,
              cacheNodeMetadataStore,
              snapshotMetadataStore,
              cacheNodeAssignmentStore);
      services.add(cacheNodeAssignmentService);

      RedactionUpdateService redactionUpdateService =
          new RedactionUpdateService(
              fieldRedactionMetadataStore, kaldbConfig.getRedactionUpdateServiceConfig());
      services.add(redactionUpdateService);

      SearchMetadataStore searchMetadataStore =
          new SearchMetadataStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry, true);
      CacheNodeSearchabilityService cacheNodeSearchabilityService =
          new CacheNodeSearchabilityService(
              meterRegistry,
              cacheNodeMetadataStore,
              managerConfig,
              cacheNodeAssignmentStore,
              searchMetadataStore,
              snapshotMetadataStore);
      services.add(cacheNodeSearchabilityService);
    }

    if (roles.contains(KaldbConfigs.NodeRole.RECOVERY)) {
      final KaldbConfigs.RecoveryConfig recoveryConfig = kaldbConfig.getRecoveryConfig();
      final int serverPort = recoveryConfig.getServerConfig().getServerPort();

      Duration requestTimeout =
          Duration.ofMillis(
              kaldbConfig.getRecoveryConfig().getServerConfig().getRequestTimeoutMs());
      ArmeriaService armeriaService =
          new ArmeriaService.Builder(serverPort, "kaldbRecovery", meterRegistry)
              .withRequestTimeout(requestTimeout)
              .withTracing(kaldbConfig.getTracingConfig())
              .build();
      services.add(armeriaService);

      RecoveryService recoveryService =
          new RecoveryService(kaldbConfig, curatorFramework, meterRegistry, blobStore);
      services.add(recoveryService);
    }

    if (roles.contains(KaldbConfigs.NodeRole.PREPROCESSOR)) {
      DatasetMetadataStore datasetMetadataStore =
          new DatasetMetadataStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry, true);

      PreprocessorMetadataStore preprocessorMetadataStore =
          new PreprocessorMetadataStore(
              curatorFramework, kaldbConfig.getMetadataStoreConfig(), meterRegistry, true);

      final KaldbConfigs.PreprocessorConfig preprocessorConfig =
          kaldbConfig.getPreprocessorConfig();
      final int serverPort = preprocessorConfig.getServerConfig().getServerPort();

      Duration requestTimeout =
          Duration.ofMillis(
              kaldbConfig.getPreprocessorConfig().getServerConfig().getRequestTimeoutMs());
      ArmeriaService.Builder armeriaServiceBuilder =
          new ArmeriaService.Builder(serverPort, "kaldbPreprocessor", meterRegistry)
              .withRequestTimeout(requestTimeout)
              .withTracing(kaldbConfig.getTracingConfig());

      services.add(
          new CloseableLifecycleManager(
              KaldbConfigs.NodeRole.PREPROCESSOR,
              List.of(datasetMetadataStore, preprocessorMetadataStore)));

      BulkIngestKafkaProducer bulkIngestKafkaProducer =
          new BulkIngestKafkaProducer(datasetMetadataStore, preprocessorConfig, meterRegistry);
      services.add(bulkIngestKafkaProducer);

      DatasetRateLimitingService datasetRateLimitingService =
          new DatasetRateLimitingService(
              datasetMetadataStore, preprocessorMetadataStore, preprocessorConfig, meterRegistry);
      services.add(datasetRateLimitingService);

      Schema.IngestSchema schema = Schema.IngestSchema.getDefaultInstance();
      if (!preprocessorConfig.getSchemaFile().isEmpty()) {
        LOG.info("Loading schema file: {}", preprocessorConfig.getSchemaFile());
        schema = SchemaUtil.parseSchema(Path.of(preprocessorConfig.getSchemaFile()));
        LOG.info(
            "Loaded schema with fields count: {}, defaults count: {}",
            schema.getFieldsCount(),
            schema.getDefaultsCount());
      } else {
        LOG.info("No schema file provided, using default schema");
      }
      schema = ReservedFields.addPredefinedFields(schema);
      BulkIngestApi openSearchBulkApiService =
          new BulkIngestApi(
              bulkIngestKafkaProducer,
              datasetRateLimitingService,
              meterRegistry,
              preprocessorConfig.getRateLimitExceededErrorCode(),
              schema);
      armeriaServiceBuilder.withAnnotatedService(openSearchBulkApiService);
      OtlpTraceIngestApi otlpTraceIngestApi =
          new OtlpTraceIngestApi(
              bulkIngestKafkaProducer,
              datasetRateLimitingService,
              meterRegistry,
              preprocessorConfig.getRateLimitExceededErrorCode(),
              preprocessorConfig.getOtlpTraceDatasetName(),
              schema);
      armeriaServiceBuilder.withAnnotatedService(otlpTraceIngestApi);
      services.add(armeriaServiceBuilder.build());
    }

    return services;
  }

  private static ServiceManager.Listener getServiceManagerListener() {
    return new ServiceManager.Listener() {
      @Override
      public void failure(Service service) {
        LOG.error(
            String.format("Service %s failed with cause ", service.getClass().toString()),
            service.failureCause());
        // shutdown if any services enters failure state
        new RuntimeHalterImpl()
            .handleFatal(new Throwable("Shutting down KalDB due to failed service"));
      }
    };
  }

  void shutdown() {
    LOG.info("Running shutdown hook.");
    try {
      serviceManager.stopAsync().awaitStopped(30, TimeUnit.SECONDS);
    } catch (Exception e) {
      // stopping timed out
      LOG.error("ServiceManager shutdown timed out", e);
    }
    try {
      curatorFramework.unwrap().close();
    } catch (Exception e) {
      LOG.error("Error while closing curatorFramework ", e);
    }
    LOG.info("Shutting down LogManager");
    LogManager.shutdown();
  }

  private void addShutdownHook() {
    Runtime.getRuntime().addShutdownHook(new Thread(this::shutdown));
  }

  private static void setupSystemMetrics(MeterRegistry prometheusMeterRegistry) {
    // Expose JVM metrics.
    new ClassLoaderMetrics().bindTo(prometheusMeterRegistry);
    new JvmMemoryMetrics().bindTo(prometheusMeterRegistry);
    new JvmGcMetrics().bindTo(prometheusMeterRegistry);
    new ProcessorMetrics().bindTo(prometheusMeterRegistry);
    new JvmThreadMetrics().bindTo(prometheusMeterRegistry);

    LOG.info("Done registering standard JVM metrics for indexer service");
  }
}
