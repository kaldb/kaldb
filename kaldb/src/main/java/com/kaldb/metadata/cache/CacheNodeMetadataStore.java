package com.kaldb.metadata.cache;

import com.kaldb.metadata.core.KaldbMetadataStore;
import com.kaldb.metadata.core.ZookeeperMetadataStore;
import com.kaldb.proto.config.KaldbConfigs;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.curator.x.async.AsyncCuratorFramework;
import org.apache.zookeeper.CreateMode;

public class CacheNodeMetadataStore extends KaldbMetadataStore<CacheNodeMetadata> {
  public static final String CACHE_NODE_METADATA_STORE_ZK_PATH = "/cacheNodes";

  public CacheNodeMetadataStore(
      AsyncCuratorFramework curator,
      KaldbConfigs.MetadataStoreConfig metadataStoreConfig,
      MeterRegistry meterRegistry) {
    super(
        new ZookeeperMetadataStore<>(
            curator,
            metadataStoreConfig.getZookeeperConfig(),
            CreateMode.EPHEMERAL,
            true,
            new CacheNodeMetadataSerializer().toModelSerializer(),
            CACHE_NODE_METADATA_STORE_ZK_PATH,
            meterRegistry),
        null, // Not using etcdStore for now
        metadataStoreConfig.getMode(),
        meterRegistry);
  }
}
