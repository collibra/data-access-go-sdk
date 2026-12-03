package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * A data source a delegated role reaches but cannot be exported to.
 */
@Generated
public class DroppedDataSource {
  /**
   * The data source the role cannot be exported to.
   */
  private DataSource dataSource;

  private DataSourceDropReason reason;

  public DroppedDataSource() {
  }

  public DroppedDataSource(DataSource dataSource, DataSourceDropReason reason) {
    this.dataSource = dataSource;
    this.reason = reason;
  }

  /**
   * The data source the role cannot be exported to.
   */
  public DataSource getDataSource() {
    return dataSource;
  }

  public void setDataSource(DataSource dataSource) {
    this.dataSource = dataSource;
  }

  public DataSourceDropReason getReason() {
    return reason;
  }

  public void setReason(DataSourceDropReason reason) {
    this.reason = reason;
  }

  @Override
  public String toString() {
    return "DroppedDataSource{dataSource='" + dataSource + "', reason='" + reason + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DroppedDataSource that = (DroppedDataSource) o;
    return Objects.equals(dataSource, that.dataSource) &&
        Objects.equals(reason, that.reason);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSource, reason);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The data source the role cannot be exported to.
     */
    private DataSource dataSource;

    private DataSourceDropReason reason;

    public DroppedDataSource build() {
      DroppedDataSource result = new DroppedDataSource();
      result.dataSource = this.dataSource;
      result.reason = this.reason;
      return result;
    }

    /**
     * The data source the role cannot be exported to.
     */
    public Builder dataSource(DataSource dataSource) {
      this.dataSource = dataSource;
      return this;
    }

    public Builder reason(DataSourceDropReason reason) {
      this.reason = reason;
      return this;
    }
  }
}
