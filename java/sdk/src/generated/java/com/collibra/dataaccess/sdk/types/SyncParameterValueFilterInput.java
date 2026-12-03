package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class SyncParameterValueFilterInput {
  private String pathPrefix;

  public SyncParameterValueFilterInput() {
  }

  public SyncParameterValueFilterInput(String pathPrefix) {
    this.pathPrefix = pathPrefix;
  }

  public String getPathPrefix() {
    return pathPrefix;
  }

  public void setPathPrefix(String pathPrefix) {
    this.pathPrefix = pathPrefix;
  }

  @Override
  public String toString() {
    return "SyncParameterValueFilterInput{pathPrefix='" + pathPrefix + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    SyncParameterValueFilterInput that = (SyncParameterValueFilterInput) o;
    return Objects.equals(pathPrefix, that.pathPrefix);
  }

  @Override
  public int hashCode() {
    return Objects.hash(pathPrefix);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String pathPrefix;

    public SyncParameterValueFilterInput build() {
      SyncParameterValueFilterInput result = new SyncParameterValueFilterInput();
      result.pathPrefix = this.pathPrefix;
      return result;
    }

    public Builder pathPrefix(String pathPrefix) {
      this.pathPrefix = pathPrefix;
      return this;
    }
  }
}
