package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Selects the data sources a user must hold an account in. At least one field is mandatory; when both are set, an account is required in the union of both sets.
 */
@Generated
public class UserHasAccountInAllDataSourcesFilter {
  /**
   * Require an account in each of these data sources.
   */
  private List<String> dataSources;

  /**
   * Require an account in each data source the given access control is deployed to.
   */
  private String accessControl;

  public UserHasAccountInAllDataSourcesFilter() {
  }

  public UserHasAccountInAllDataSourcesFilter(List<String> dataSources, String accessControl) {
    this.dataSources = dataSources;
    this.accessControl = accessControl;
  }

  /**
   * Require an account in each of these data sources.
   */
  public List<String> getDataSources() {
    return dataSources;
  }

  public void setDataSources(List<String> dataSources) {
    this.dataSources = dataSources;
  }

  /**
   * Require an account in each data source the given access control is deployed to.
   */
  public String getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(String accessControl) {
    this.accessControl = accessControl;
  }

  @Override
  public String toString() {
    return "UserHasAccountInAllDataSourcesFilter{dataSources='" + dataSources + "', accessControl='" + accessControl + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UserHasAccountInAllDataSourcesFilter that = (UserHasAccountInAllDataSourcesFilter) o;
    return Objects.equals(dataSources, that.dataSources) &&
        Objects.equals(accessControl, that.accessControl);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSources, accessControl);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Require an account in each of these data sources.
     */
    private List<String> dataSources;

    /**
     * Require an account in each data source the given access control is deployed to.
     */
    private String accessControl;

    public UserHasAccountInAllDataSourcesFilter build() {
      UserHasAccountInAllDataSourcesFilter result = new UserHasAccountInAllDataSourcesFilter();
      result.dataSources = this.dataSources;
      result.accessControl = this.accessControl;
      return result;
    }

    /**
     * Require an account in each of these data sources.
     */
    public Builder dataSources(List<String> dataSources) {
      this.dataSources = dataSources;
      return this;
    }

    /**
     * Require an account in each data source the given access control is deployed to.
     */
    public Builder accessControl(String accessControl) {
      this.accessControl = accessControl;
      return this;
    }
  }
}
