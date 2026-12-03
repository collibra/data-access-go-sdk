package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Defines the sorting configuration for access request lists.
 */
@Generated
public class AccessRequestOrderByInput {
  private Sort name;

  private Sort createdAt;

  public AccessRequestOrderByInput() {
  }

  public AccessRequestOrderByInput(Sort name, Sort createdAt) {
    this.name = name;
    this.createdAt = createdAt;
  }

  public Sort getName() {
    return name;
  }

  public void setName(Sort name) {
    this.name = name;
  }

  public Sort getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Sort createdAt) {
    this.createdAt = createdAt;
  }

  @Override
  public String toString() {
    return "AccessRequestOrderByInput{name='" + name + "', createdAt='" + createdAt + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestOrderByInput that = (AccessRequestOrderByInput) o;
    return Objects.equals(name, that.name) &&
        Objects.equals(createdAt, that.createdAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, createdAt);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort name;

    private Sort createdAt;

    public AccessRequestOrderByInput build() {
      AccessRequestOrderByInput result = new AccessRequestOrderByInput();
      result.name = this.name;
      result.createdAt = this.createdAt;
      return result;
    }

    public Builder name(Sort name) {
      this.name = name;
      return this;
    }

    public Builder createdAt(Sort createdAt) {
      this.createdAt = createdAt;
      return this;
    }
  }
}
