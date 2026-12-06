package com.kaldb.metadata.recovery;

import com.kaldb.metadata.core.KaldbMetadataStore;
import com.kaldb.metadata.core.ZookeeperMetadataStore;
import com.kaldb.proto.config.KaldbConfigs;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.curator.x.async.AsyncCuratorFramework;
import org.apache.zookeeper.CreateMode;

public class RecoveryTaskMetadataStore extends KaldbMetadataStore<RecoveryTaskMetadata> {
  public static final String RECOVERY_TASK_ZK_PATH = "/recoveryTask";

  public RecoveryTaskMetadataStore(
      AsyncCuratorFramework curatorFramework,
      KaldbConfigs.MetadataStoreConfig metadataStoreConfig,
      MeterRegistry meterRegistry,
      boolean shouldCache)
      throws Exception {
    super(
        new ZookeeperMetadataStore<>(
            curatorFramework,
            metadataStoreConfig.getZookeeperConfig(),
            CreateMode.PERSISTENT,
            shouldCache,
            new RecoveryTaskMetadataSerializer().toModelSerializer(),
            RECOVERY_TASK_ZK_PATH,
            meterRegistry),
        null, // Not using etcdStore for now
        metadataStoreConfig.getMode(),
        meterRegistry);
  }
}
