package com.kaldb.metadata.replica;

import com.kaldb.metadata.core.KaldbPartitioningMetadataStore;
import com.kaldb.metadata.core.ZookeeperPartitioningMetadataStore;
import com.kaldb.proto.config.KaldbConfigs;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.curator.x.async.AsyncCuratorFramework;
import org.apache.zookeeper.CreateMode;

public class ReplicaMetadataStore extends KaldbPartitioningMetadataStore<ReplicaMetadata> {
  public static final String REPLICA_STORE_ZK_PATH = "/partitioned_replica";

  public ReplicaMetadataStore(
      AsyncCuratorFramework curatorFramework,
      KaldbConfigs.MetadataStoreConfig metadataStoreConfig,
      MeterRegistry meterRegistry)
      throws Exception {
    super(
        new ZookeeperPartitioningMetadataStore<>(
            curatorFramework,
            metadataStoreConfig.getZookeeperConfig(),
            meterRegistry,
            CreateMode.PERSISTENT,
            new ReplicaMetadataSerializer().toModelSerializer(),
            REPLICA_STORE_ZK_PATH),
        null, // Not using etcdStore for now
        metadataStoreConfig.getMode(),
        meterRegistry);
  }
}
