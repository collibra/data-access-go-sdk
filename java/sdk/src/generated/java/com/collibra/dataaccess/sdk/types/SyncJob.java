package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class SyncJob implements SyncJobResult {
  private DataSourceResult dataSource;

  private boolean triggered;

  private JobResult job;

  private Instant createdAt;

  private Instant modifiedAt;

  private SyncConfiguration configuration;

  public SyncJob() {
  }

  public SyncJob(DataSourceResult dataSource, boolean triggered, JobResult job, Instant createdAt,
      Instant modifiedAt, SyncConfiguration configuration) {
    this.dataSource = dataSource;
    this.triggered = triggered;
    this.job = job;
    this.createdAt = createdAt;
    this.modifiedAt = modifiedAt;
    this.configuration = configuration;
  }

  public DataSourceResult getDataSource() {
    return dataSource;
  }

  public void setDataSource(DataSourceResult dataSource) {
    this.dataSource = dataSource;
  }

  public boolean getTriggered() {
    return triggered;
  }

  public void setTriggered(boolean triggered) {
    this.triggered = triggered;
  }

  public JobResult getJob() {
    return job;
  }

  public void setJob(JobResult job) {
    this.job = job;
  }

  public Instant getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Instant createdAt) {
    this.createdAt = createdAt;
  }

  public Instant getModifiedAt() {
    return modifiedAt;
  }

  public void setModifiedAt(Instant modifiedAt) {
    this.modifiedAt = modifiedAt;
  }

  public SyncConfiguration getConfiguration() {
    return configuration;
  }

  public void setConfiguration(SyncConfiguration configuration) {
    this.configuration = configuration;
  }

  @Override
  public String toString() {
    return "SyncJob{dataSource='" + dataSource + "', triggered='" + triggered + "', job='" + job + "', createdAt='" + createdAt + "', modifiedAt='" + modifiedAt + "', configuration='" + configuration + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    SyncJob that = (SyncJob) o;
    return Objects.equals(dataSource, that.dataSource) &&
        triggered == that.triggered &&
        Objects.equals(job, that.job) &&
        Objects.equals(createdAt, that.createdAt) &&
        Objects.equals(modifiedAt, that.modifiedAt) &&
        Objects.equals(configuration, that.configuration);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSource, triggered, job, createdAt, modifiedAt, configuration);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private DataSourceResult dataSource;

    private boolean triggered;

    private JobResult job;

    private Instant createdAt;

    private Instant modifiedAt;

    private SyncConfiguration configuration;

    public SyncJob build() {
      SyncJob result = new SyncJob();
      result.dataSource = this.dataSource;
      result.triggered = this.triggered;
      result.job = this.job;
      result.createdAt = this.createdAt;
      result.modifiedAt = this.modifiedAt;
      result.configuration = this.configuration;
      return result;
    }

    public Builder dataSource(DataSourceResult dataSource) {
      this.dataSource = dataSource;
      return this;
    }

    public Builder triggered(boolean triggered) {
      this.triggered = triggered;
      return this;
    }

    public Builder job(JobResult job) {
      this.job = job;
      return this;
    }

    public Builder createdAt(Instant createdAt) {
      this.createdAt = createdAt;
      return this;
    }

    public Builder modifiedAt(Instant modifiedAt) {
      this.modifiedAt = modifiedAt;
      return this;
    }

    public Builder configuration(SyncConfiguration configuration) {
      this.configuration = configuration;
      return this;
    }
  }
}
