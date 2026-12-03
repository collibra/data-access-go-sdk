package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

@Generated
public class DataSourceShare {
  private DataSource dataSource;

  private DataObject sharedObject;

  private Instant expiresAt;

  public DataSourceShare() {
  }

  public DataSourceShare(DataSource dataSource, DataObject sharedObject, Instant expiresAt) {
    this.dataSource = dataSource;
    this.sharedObject = sharedObject;
    this.expiresAt = expiresAt;
  }

  public DataSource getDataSource() {
    return dataSource;
  }

  public void setDataSource(DataSource dataSource) {
    this.dataSource = dataSource;
  }

  public DataObject getSharedObject() {
    return sharedObject;
  }

  public void setSharedObject(DataObject sharedObject) {
    this.sharedObject = sharedObject;
  }

  public Instant getExpiresAt() {
    return expiresAt;
  }

  public void setExpiresAt(Instant expiresAt) {
    this.expiresAt = expiresAt;
  }

  @Override
  public String toString() {
    return "DataSourceShare{dataSource='" + dataSource + "', sharedObject='" + sharedObject + "', expiresAt='" + expiresAt + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataSourceShare that = (DataSourceShare) o;
    return Objects.equals(dataSource, that.dataSource) &&
        Objects.equals(sharedObject, that.sharedObject) &&
        Objects.equals(expiresAt, that.expiresAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSource, sharedObject, expiresAt);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private DataSource dataSource;

    private DataObject sharedObject;

    private Instant expiresAt;

    public DataSourceShare build() {
      DataSourceShare result = new DataSourceShare();
      result.dataSource = this.dataSource;
      result.sharedObject = this.sharedObject;
      result.expiresAt = this.expiresAt;
      return result;
    }

    public Builder dataSource(DataSource dataSource) {
      this.dataSource = dataSource;
      return this;
    }

    public Builder sharedObject(DataObject sharedObject) {
      this.sharedObject = sharedObject;
      return this;
    }

    public Builder expiresAt(Instant expiresAt) {
      this.expiresAt = expiresAt;
      return this;
    }
  }
}
