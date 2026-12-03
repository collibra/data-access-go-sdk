package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Specifies the filter options for the common WHAT columns of an access control.
 */
@Generated
public class CommonWhatColumnFilterInput {
  /**
   * The search string to use (will do a case-insensitive 'contains' on the column name).
   */
  private String search;

  public CommonWhatColumnFilterInput() {
  }

  public CommonWhatColumnFilterInput(String search) {
    this.search = search;
  }

  /**
   * The search string to use (will do a case-insensitive 'contains' on the column name).
   */
  public String getSearch() {
    return search;
  }

  public void setSearch(String search) {
    this.search = search;
  }

  @Override
  public String toString() {
    return "CommonWhatColumnFilterInput{search='" + search + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    CommonWhatColumnFilterInput that = (CommonWhatColumnFilterInput) o;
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
    /**
     * The search string to use (will do a case-insensitive 'contains' on the column name).
     */
    private String search;

    public CommonWhatColumnFilterInput build() {
      CommonWhatColumnFilterInput result = new CommonWhatColumnFilterInput();
      result.search = this.search;
      return result;
    }

    /**
     * The search string to use (will do a case-insensitive 'contains' on the column name).
     */
    public Builder search(String search) {
      this.search = search;
      return this;
    }
  }
}
