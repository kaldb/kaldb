package com.kaldb.metadata.hpa;

import com.kaldb.metadata.core.KaldbMetadataStore;
import com.kaldb.metadata.core.ZookeeperMetadataStore;
import com.kaldb.proto.config.KaldbConfigs;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.curator.x.async.AsyncCuratorFramework;
import org.apache.zookeeper.CreateMode;

public class HpaMetricMetadataStore extends KaldbMetadataStore<HpaMetricMetadata> {
  public static final String AUTOSCALER_METADATA_STORE_ZK_PATH = "/hpa_metrics";

  public HpaMetricMetadataStore(
      AsyncCuratorFramework curator,
      KaldbConfigs.MetadataStoreConfig metadataStoreConfig,
      MeterRegistry meterRegistry,
      boolean shouldCache) {
    super(
        new ZookeeperMetadataStore<>(
            curator,
            metadataStoreConfig.getZookeeperConfig(),
            CreateMode.EPHEMERAL,
            shouldCache,
            new HpaMetricMetadataSerializer().toModelSerializer(),
            AUTOSCALER_METADATA_STORE_ZK_PATH,
            meterRegistry),
        null, // Not using etcdStore for now
        metadataStoreConfig.getMode(),
        meterRegistry);
  }
}
