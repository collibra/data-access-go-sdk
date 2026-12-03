package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class DataObjectInsightsFilterInput {
  private String dataSourceId;

  private String search;

  private GlobalPermission permission;

  private String dataObjectId;

  private String dataObjectType;

  /**
   * Direct children of this object only, not the whole subtree.
   */
  private String _parent;

  public DataObjectInsightsFilterInput() {
  }

  public DataObjectInsightsFilterInput(String dataSourceId, String search,
      GlobalPermission permission, String dataObjectId, String dataObjectType, String _parent) {
    this.dataSourceId = dataSourceId;
    this.search = search;
    this.permission = permission;
    this.dataObjectId = dataObjectId;
    this.dataObjectType = dataObjectType;
    this._parent = _parent;
  }

  public String getDataSourceId() {
    return dataSourceId;
  }

  public void setDataSourceId(String dataSourceId) {
    this.dataSourceId = dataSourceId;
  }

  public String getSearch() {
    return search;
  }

  public void setSearch(String search) {
    this.search = search;
  }

  public GlobalPermission getPermission() {
    return permission;
  }

  public void setPermission(GlobalPermission permission) {
    this.permission = permission;
  }

  public String getDataObjectId() {
    return dataObjectId;
  }

  public void setDataObjectId(String dataObjectId) {
    this.dataObjectId = dataObjectId;
  }

  public String getDataObjectType() {
    return dataObjectType;
  }

  public void setDataObjectType(String dataObjectType) {
    this.dataObjectType = dataObjectType;
  }

  /**
   * Direct children of this object only, not the whole subtree.
   */
  public String getParent() {
    return _parent;
  }

  public void setParent(String _parent) {
    this._parent = _parent;
  }

  @Override
  public String toString() {
    return "DataObjectInsightsFilterInput{dataSourceId='" + dataSourceId + "', search='" + search + "', permission='" + permission + "', dataObjectId='" + dataObjectId + "', dataObjectType='" + dataObjectType + "', parent='" + _parent + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataObjectInsightsFilterInput that = (DataObjectInsightsFilterInput) o;
    return Objects.equals(dataSourceId, that.dataSourceId) &&
        Objects.equals(search, that.search) &&
        Objects.equals(permission, that.permission) &&
        Objects.equals(dataObjectId, that.dataObjectId) &&
        Objects.equals(dataObjectType, that.dataObjectType) &&
        Objects.equals(_parent, that._parent);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSourceId, search, permission, dataObjectId, dataObjectType, _parent);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String dataSourceId;

    private String search;

    private GlobalPermission permission;

    private String dataObjectId;

    private String dataObjectType;

    /**
     * Direct children of this object only, not the whole subtree.
     */
    private String _parent;

    public DataObjectInsightsFilterInput build() {
      DataObjectInsightsFilterInput result = new DataObjectInsightsFilterInput();
      result.dataSourceId = this.dataSourceId;
      result.search = this.search;
      result.permission = this.permission;
      result.dataObjectId = this.dataObjectId;
      result.dataObjectType = this.dataObjectType;
      result._parent = this._parent;
      return result;
    }

    public Builder dataSourceId(String dataSourceId) {
      this.dataSourceId = dataSourceId;
      return this;
    }

    public Builder search(String search) {
      this.search = search;
      return this;
    }

    public Builder permission(GlobalPermission permission) {
      this.permission = permission;
      return this;
    }

    public Builder dataObjectId(String dataObjectId) {
      this.dataObjectId = dataObjectId;
      return this;
    }

    public Builder dataObjectType(String dataObjectType) {
      this.dataObjectType = dataObjectType;
      return this;
    }

    /**
     * Direct children of this object only, not the whole subtree.
     */
    public Builder _parent(String _parent) {
      this._parent = _parent;
      return this;
    }
  }
}
