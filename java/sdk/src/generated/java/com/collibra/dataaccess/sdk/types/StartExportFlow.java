package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class StartExportFlow implements StartExportFlowResult {
  private UUID flowId;

  private int lastSequenceId;

  private Instant startTime;

  private ExportAccessControlCounts accessControlCounts;

  public StartExportFlow() {
  }

  public StartExportFlow(UUID flowId, int lastSequenceId, Instant startTime,
      ExportAccessControlCounts accessControlCounts) {
    this.flowId = flowId;
    this.lastSequenceId = lastSequenceId;
    this.startTime = startTime;
    this.accessControlCounts = accessControlCounts;
  }

  public UUID getFlowId() {
    return flowId;
  }

  public void setFlowId(UUID flowId) {
    this.flowId = flowId;
  }

  public int getLastSequenceId() {
    return lastSequenceId;
  }

  public void setLastSequenceId(int lastSequenceId) {
    this.lastSequenceId = lastSequenceId;
  }

  public Instant getStartTime() {
    return startTime;
  }

  public void setStartTime(Instant startTime) {
    this.startTime = startTime;
  }

  public ExportAccessControlCounts getAccessControlCounts() {
    return accessControlCounts;
  }

  public void setAccessControlCounts(ExportAccessControlCounts accessControlCounts) {
    this.accessControlCounts = accessControlCounts;
  }

  @Override
  public String toString() {
    return "StartExportFlow{flowId='" + flowId + "', lastSequenceId='" + lastSequenceId + "', startTime='" + startTime + "', accessControlCounts='" + accessControlCounts + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    StartExportFlow that = (StartExportFlow) o;
    return Objects.equals(flowId, that.flowId) &&
        lastSequenceId == that.lastSequenceId &&
        Objects.equals(startTime, that.startTime) &&
        Objects.equals(accessControlCounts, that.accessControlCounts);
  }

  @Override
  public int hashCode() {
    return Objects.hash(flowId, lastSequenceId, startTime, accessControlCounts);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private UUID flowId;

    private int lastSequenceId;

    private Instant startTime;

    private ExportAccessControlCounts accessControlCounts;

    public StartExportFlow build() {
      StartExportFlow result = new StartExportFlow();
      result.flowId = this.flowId;
      result.lastSequenceId = this.lastSequenceId;
      result.startTime = this.startTime;
      result.accessControlCounts = this.accessControlCounts;
      return result;
    }

    public Builder flowId(UUID flowId) {
      this.flowId = flowId;
      return this;
    }

    public Builder lastSequenceId(int lastSequenceId) {
      this.lastSequenceId = lastSequenceId;
      return this;
    }

    public Builder startTime(Instant startTime) {
      this.startTime = startTime;
      return this;
    }

    public Builder accessControlCounts(ExportAccessControlCounts accessControlCounts) {
      this.accessControlCounts = accessControlCounts;
      return this;
    }
  }
}
