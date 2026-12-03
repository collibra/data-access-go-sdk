package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * The meta data about how row-level filtering works in the data source.
 */
@Generated
public class FilterMetadata {
  /**
   * The permissions that allow a user to see all rows.
   */
  private List<String> filterOverridePermissions;

  /**
   * The data object types on which row-level filtering is applicable.
   */
  private List<String> applicableTypes;

  public FilterMetadata() {
  }

  public FilterMetadata(List<String> filterOverridePermissions, List<String> applicableTypes) {
    this.filterOverridePermissions = filterOverridePermissions;
    this.applicableTypes = applicableTypes;
  }

  /**
   * The permissions that allow a user to see all rows.
   */
  public List<String> getFilterOverridePermissions() {
    return filterOverridePermissions;
  }

  public void setFilterOverridePermissions(List<String> filterOverridePermissions) {
    this.filterOverridePermissions = filterOverridePermissions;
  }

  /**
   * The data object types on which row-level filtering is applicable.
   */
  public List<String> getApplicableTypes() {
    return applicableTypes;
  }

  public void setApplicableTypes(List<String> applicableTypes) {
    this.applicableTypes = applicableTypes;
  }

  @Override
  public String toString() {
    return "FilterMetadata{filterOverridePermissions='" + filterOverridePermissions + "', applicableTypes='" + applicableTypes + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    FilterMetadata that = (FilterMetadata) o;
    return Objects.equals(filterOverridePermissions, that.filterOverridePermissions) &&
        Objects.equals(applicableTypes, that.applicableTypes);
  }

  @Override
  public int hashCode() {
    return Objects.hash(filterOverridePermissions, applicableTypes);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The permissions that allow a user to see all rows.
     */
    private List<String> filterOverridePermissions;

    /**
     * The data object types on which row-level filtering is applicable.
     */
    private List<String> applicableTypes;

    public FilterMetadata build() {
      FilterMetadata result = new FilterMetadata();
      result.filterOverridePermissions = this.filterOverridePermissions;
      result.applicableTypes = this.applicableTypes;
      return result;
    }

    /**
     * The permissions that allow a user to see all rows.
     */
    public Builder filterOverridePermissions(List<String> filterOverridePermissions) {
      this.filterOverridePermissions = filterOverridePermissions;
      return this;
    }

    /**
     * The data object types on which row-level filtering is applicable.
     */
    public Builder applicableTypes(List<String> applicableTypes) {
      this.applicableTypes = applicableTypes;
      return this;
    }
  }
}
