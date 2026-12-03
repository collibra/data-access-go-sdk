package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Represents the filter options for listing data sources.
 */
@Generated
public class DataSourceFilterInput {
  private List<String> types;

  /**
   * The search string to use (will do a case-insensitive 'contains').
   */
  private String search;

  /**
   * Only show data sources with a specific parent data source.
   */
  private String _parent;

  /**
   * List of user IDs to filter on who owns the data source.
   */
  private List<String> owners;

  private List<DataSourceFeatures> supportedFeatures;

  /**
   * If false, system data sources are excluded from the results. By default, system data sources are included.
   */
  private Boolean includeSystem;

  public DataSourceFilterInput() {
  }

  public DataSourceFilterInput(List<String> types, String search, String _parent,
      List<String> owners, List<DataSourceFeatures> supportedFeatures, Boolean includeSystem) {
    this.types = types;
    this.search = search;
    this._parent = _parent;
    this.owners = owners;
    this.supportedFeatures = supportedFeatures;
    this.includeSystem = includeSystem;
  }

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
   * Only show data sources with a specific parent data source.
   */
  public String getParent() {
    return _parent;
  }

  public void setParent(String _parent) {
    this._parent = _parent;
  }

  /**
   * List of user IDs to filter on who owns the data source.
   */
  public List<String> getOwners() {
    return owners;
  }

  public void setOwners(List<String> owners) {
    this.owners = owners;
  }

  public List<DataSourceFeatures> getSupportedFeatures() {
    return supportedFeatures;
  }

  public void setSupportedFeatures(List<DataSourceFeatures> supportedFeatures) {
    this.supportedFeatures = supportedFeatures;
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
    return "DataSourceFilterInput{types='" + types + "', search='" + search + "', parent='" + _parent + "', owners='" + owners + "', supportedFeatures='" + supportedFeatures + "', includeSystem='" + includeSystem + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataSourceFilterInput that = (DataSourceFilterInput) o;
    return Objects.equals(types, that.types) &&
        Objects.equals(search, that.search) &&
        Objects.equals(_parent, that._parent) &&
        Objects.equals(owners, that.owners) &&
        Objects.equals(supportedFeatures, that.supportedFeatures) &&
        Objects.equals(includeSystem, that.includeSystem);
  }

  @Override
  public int hashCode() {
    return Objects.hash(types, search, _parent, owners, supportedFeatures, includeSystem);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<String> types;

    /**
     * The search string to use (will do a case-insensitive 'contains').
     */
    private String search;

    /**
     * Only show data sources with a specific parent data source.
     */
    private String _parent;

    /**
     * List of user IDs to filter on who owns the data source.
     */
    private List<String> owners;

    private List<DataSourceFeatures> supportedFeatures;

    /**
     * If false, system data sources are excluded from the results. By default, system data sources are included.
     */
    private Boolean includeSystem;

    public DataSourceFilterInput build() {
      DataSourceFilterInput result = new DataSourceFilterInput();
      result.types = this.types;
      result.search = this.search;
      result._parent = this._parent;
      result.owners = this.owners;
      result.supportedFeatures = this.supportedFeatures;
      result.includeSystem = this.includeSystem;
      return result;
    }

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
     * Only show data sources with a specific parent data source.
     */
    public Builder _parent(String _parent) {
      this._parent = _parent;
      return this;
    }

    /**
     * List of user IDs to filter on who owns the data source.
     */
    public Builder owners(List<String> owners) {
      this.owners = owners;
      return this;
    }

    public Builder supportedFeatures(List<DataSourceFeatures> supportedFeatures) {
      this.supportedFeatures = supportedFeatures;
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
