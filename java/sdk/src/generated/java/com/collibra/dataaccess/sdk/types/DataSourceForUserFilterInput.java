package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Defines the filter options for listing the data sources a user has an account in.
 */
@Generated
public class DataSourceForUserFilterInput {
  /**
   * Only return data sources the given access control is deployed to.
   */
  private String accessControl;

  /**
   * Only return data sources of one of the given types.
   */
  private List<String> types;

  /**
   * The search string to use (will do a case-insensitive 'contains').
   */
  private String search;

  /**
   * If false, system data sources are excluded from the results. By default, system data sources are included.
   */
  private Boolean includeSystem;

  public DataSourceForUserFilterInput() {
  }

  public DataSourceForUserFilterInput(String accessControl, List<String> types, String search,
      Boolean includeSystem) {
    this.accessControl = accessControl;
    this.types = types;
    this.search = search;
    this.includeSystem = includeSystem;
  }

  /**
   * Only return data sources the given access control is deployed to.
   */
  public String getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(String accessControl) {
    this.accessControl = accessControl;
  }

  /**
   * Only return data sources of one of the given types.
   */
  public List<String> getTypes() {
    return types;
  }

  public void setTypes(List<String> types) {
    this.types = types;
  }

  /**
   * The search string to use (will do a case-insensitive 'contains').
   */
  public String getSearch() {
    return search;
  }

  public void setSearch(String search) {
    this.search = search;
  }

  /**
   * If false, system data sources are excluded from the results. By default, system data sources are included.
   */
  public Boolean getIncludeSystem() {
    return includeSystem;
  }

  public void setIncludeSystem(Boolean includeSystem) {
    this.includeSystem = includeSystem;
  }

  @Override
  public String toString() {
    return "DataSourceForUserFilterInput{accessControl='" + accessControl + "', types='" + types + "', search='" + search + "', includeSystem='" + includeSystem + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataSourceForUserFilterInput that = (DataSourceForUserFilterInput) o;
    return Objects.equals(accessControl, that.accessControl) &&
        Objects.equals(types, that.types) &&
        Objects.equals(search, that.search) &&
        Objects.equals(includeSystem, that.includeSystem);
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessControl, types, search, includeSystem);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Only return data sources the given access control is deployed to.
     */
    private String accessControl;

    /**
     * Only return data sources of one of the given types.
     */
    private List<String> types;

    /**
     * The search string to use (will do a case-insensitive 'contains').
     */
    private String search;

    /**
     * If false, system data sources are excluded from the results. By default, system data sources are included.
     */
    private Boolean includeSystem;

    public DataSourceForUserFilterInput build() {
      DataSourceForUserFilterInput result = new DataSourceForUserFilterInput();
      result.accessControl = this.accessControl;
      result.types = this.types;
      result.search = this.search;
      result.includeSystem = this.includeSystem;
      return result;
    }

    /**
     * Only return data sources the given access control is deployed to.
     */
    public Builder accessControl(String accessControl) {
      this.accessControl = accessControl;
      return this;
    }

    /**
     * Only return data sources of one of the given types.
     */
    public Builder types(List<String> types) {
      this.types = types;
      return this;
    }

    /**
     * The search string to use (will do a case-insensitive 'contains').
     */
    public Builder search(String search) {
      this.search = search;
      return this;
    }

    /**
     * If false, system data sources are excluded from the results. By default, system data sources are included.
     */
    public Builder includeSystem(Boolean includeSystem) {
      this.includeSystem = includeSystem;
      return this;
    }
  }
}
