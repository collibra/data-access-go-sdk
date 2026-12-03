package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessControlMaskDetailsOrderByInput {
  private Sort accessControlName;

  private Sort columnName;

  public AccessControlMaskDetailsOrderByInput() {
  }

  public AccessControlMaskDetailsOrderByInput(Sort accessControlName, Sort columnName) {
    this.accessControlName = accessControlName;
    this.columnName = columnName;
  }

  public Sort getAccessControlName() {
    return accessControlName;
  }

  public void setAccessControlName(Sort accessControlName) {
    this.accessControlName = accessControlName;
  }

  public Sort getColumnName() {
    return columnName;
  }

  public void setColumnName(Sort columnName) {
    this.columnName = columnName;
  }

  @Override
  public String toString() {
    return "AccessControlMaskDetailsOrderByInput{accessControlName='" + accessControlName + "', columnName='" + columnName + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlMaskDetailsOrderByInput that = (AccessControlMaskDetailsOrderByInput) o;
    return Objects.equals(accessControlName, that.accessControlName) &&
        Objects.equals(columnName, that.columnName);
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessControlName, columnName);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort accessControlName;

    private Sort columnName;

    public AccessControlMaskDetailsOrderByInput build() {
      AccessControlMaskDetailsOrderByInput result = new AccessControlMaskDetailsOrderByInput();
      result.accessControlName = this.accessControlName;
      result.columnName = this.columnName;
      return result;
    }

    public Builder accessControlName(Sort accessControlName) {
      this.accessControlName = accessControlName;
      return this;
    }

    public Builder columnName(Sort columnName) {
      this.columnName = columnName;
      return this;
    }
  }
}
