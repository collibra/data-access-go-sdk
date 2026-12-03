package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessControlFilterDetailsOrderByInput {
  private Sort accessControlName;

  private Sort tableName;

  public AccessControlFilterDetailsOrderByInput() {
  }

  public AccessControlFilterDetailsOrderByInput(Sort accessControlName, Sort tableName) {
    this.accessControlName = accessControlName;
    this.tableName = tableName;
  }

  public Sort getAccessControlName() {
    return accessControlName;
  }

  public void setAccessControlName(Sort accessControlName) {
    this.accessControlName = accessControlName;
  }

  public Sort getTableName() {
    return tableName;
  }

  public void setTableName(Sort tableName) {
    this.tableName = tableName;
  }

  @Override
  public String toString() {
    return "AccessControlFilterDetailsOrderByInput{accessControlName='" + accessControlName + "', tableName='" + tableName + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlFilterDetailsOrderByInput that = (AccessControlFilterDetailsOrderByInput) o;
    return Objects.equals(accessControlName, that.accessControlName) &&
        Objects.equals(tableName, that.tableName);
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessControlName, tableName);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort accessControlName;

    private Sort tableName;

    public AccessControlFilterDetailsOrderByInput build() {
      AccessControlFilterDetailsOrderByInput result = new AccessControlFilterDetailsOrderByInput();
      result.accessControlName = this.accessControlName;
      result.tableName = this.tableName;
      return result;
    }

    public Builder accessControlName(Sort accessControlName) {
      this.accessControlName = accessControlName;
      return this;
    }

    public Builder tableName(Sort tableName) {
      this.tableName = tableName;
      return this;
    }
  }
}
