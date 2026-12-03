package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Defines the sorting configuration for access request WHAT items.
 */
@Generated
public class AccessRequestWhatItemFilterByInput {
  private String search;

  public AccessRequestWhatItemFilterByInput() {
  }

  public AccessRequestWhatItemFilterByInput(String search) {
    this.search = search;
  }

  public String getSearch() {
    return search;
  }

  public void setSearch(String search) {
    this.search = search;
  }

  @Override
  public String toString() {
    return "AccessRequestWhatItemFilterByInput{search='" + search + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestWhatItemFilterByInput that = (AccessRequestWhatItemFilterByInput) o;
    return Objects.equals(search, that.search);
  }

  @Override
  public int hashCode() {
    return Objects.hash(search);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String search;

    public AccessRequestWhatItemFilterByInput build() {
      AccessRequestWhatItemFilterByInput result = new AccessRequestWhatItemFilterByInput();
      result.search = this.search;
      return result;
    }

    public Builder search(String search) {
      this.search = search;
      return this;
    }
  }
}
