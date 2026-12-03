package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class FilterMetadataInput {
  private List<String> filterOverridePermissions;

  private List<String> applicableTypes;

  public FilterMetadataInput() {
  }

  public FilterMetadataInput(List<String> filterOverridePermissions, List<String> applicableTypes) {
    this.filterOverridePermissions = filterOverridePermissions;
    this.applicableTypes = applicableTypes;
  }

  public List<String> getFilterOverridePermissions() {
    return filterOverridePermissions;
  }

  public void setFilterOverridePermissions(List<String> filterOverridePermissions) {
    this.filterOverridePermissions = filterOverridePermissions;
  }

  public List<String> getApplicableTypes() {
    return applicableTypes;
  }

  public void setApplicableTypes(List<String> applicableTypes) {
    this.applicableTypes = applicableTypes;
  }

  @Override
  public String toString() {
    return "FilterMetadataInput{filterOverridePermissions='" + filterOverridePermissions + "', applicableTypes='" + applicableTypes + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    FilterMetadataInput that = (FilterMetadataInput) o;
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
    private List<String> filterOverridePermissions;

    private List<String> applicableTypes;

    public FilterMetadataInput build() {
      FilterMetadataInput result = new FilterMetadataInput();
      result.filterOverridePermissions = this.filterOverridePermissions;
      result.applicableTypes = this.applicableTypes;
      return result;
    }

    public Builder filterOverridePermissions(List<String> filterOverridePermissions) {
      this.filterOverridePermissions = filterOverridePermissions;
      return this;
    }

    public Builder applicableTypes(List<String> applicableTypes) {
      this.applicableTypes = applicableTypes;
      return this;
    }
  }
}
