package com.kaldb.metadata.partition;

import static com.google.common.base.Preconditions.checkArgument;

import com.kaldb.metadata.core.KaldbMetadata;
import com.kaldb.server.partitionassignment.PartitionIdOrdering;
import java.util.Objects;

/** Tracks the maximum provisionable capacity of a Kafka partition. */
public class PartitionMetadata extends KaldbMetadata {
  public final String partitionId;
  public final long maxCapacity;

  public PartitionMetadata(String partitionId, long maxCapacity) {
    super(partitionId);
    PartitionIdOrdering.parseNumericPartitionId(partitionId);
    checkArgument(maxCapacity > 0, "maxCapacity must be greater than 0");
    this.partitionId = partitionId;
    this.maxCapacity = maxCapacity;
  }

  public String getPartitionId() {
    return partitionId;
  }

  public long getMaxCapacity() {
    return maxCapacity;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (!(o instanceof PartitionMetadata that)) return false;
    if (!super.equals(o)) return false;
    return maxCapacity == that.maxCapacity;
  }

  @Override
  public int hashCode() {
    return Objects.hash(super.hashCode(), maxCapacity);
  }

  @Override
  public String toString() {
    return "PartitionMetadata{"
        + "partitionId='"
        + partitionId
        + '\''
        + ", maxCapacity="
        + maxCapacity
        + '}';
  }
}
