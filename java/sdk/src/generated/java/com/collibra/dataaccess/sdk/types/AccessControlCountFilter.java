package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessControlCountFilter {
  private Boolean includeActive = true;

  private Boolean includePromises;

  public AccessControlCountFilter() {
  }

  public AccessControlCountFilter(Boolean includeActive, Boolean includePromises) {
    this.includeActive = includeActive;
    this.includePromises = includePromises;
  }

  public Boolean getIncludeActive() {
    return includeActive;
  }

  public void setIncludeActive(Boolean includeActive) {
    this.includeActive = includeActive;
  }

  public Boolean getIncludePromises() {
    return includePromises;
  }

  public void setIncludePromises(Boolean includePromises) {
    this.includePromises = includePromises;
  }

  @Override
  public String toString() {
    return "AccessControlCountFilter{includeActive='" + includeActive + "', includePromises='" + includePromises + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlCountFilter that = (AccessControlCountFilter) o;
    return Objects.equals(includeActive, that.includeActive) &&
        Objects.equals(includePromises, that.includePromises);
  }

  @Override
  public int hashCode() {
    return Objects.hash(includeActive, includePromises);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Boolean includeActive = true;

    private Boolean includePromises;

    public AccessControlCountFilter build() {
      AccessControlCountFilter result = new AccessControlCountFilter();
      result.includeActive = this.includeActive;
      result.includePromises = this.includePromises;
      return result;
    }

    public Builder includeActive(Boolean includeActive) {
      this.includeActive = includeActive;
      return this;
    }

    public Builder includePromises(Boolean includePromises) {
      this.includePromises = includePromises;
      return this;
    }
  }
}
