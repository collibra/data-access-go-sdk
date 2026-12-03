package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessControlInsightsFilterInput {
  private String dataSourceId;

  private String search;

  /**
   * Restricts the counts to grants carrying this permission. It is not a dimension: every metric is
   * stored per permission, so this narrows the same measure rather than selecting a different one.
   * Admin is its own permission and implies neither read nor write, so it means unrestricted.
   */
  private GlobalPermission permission;

  private String accessControlId;

  public AccessControlInsightsFilterInput() {
  }

  public AccessControlInsightsFilterInput(String dataSourceId, String search,
      GlobalPermission permission, String accessControlId) {
    this.dataSourceId = dataSourceId;
    this.search = search;
    this.permission = permission;
    this.accessControlId = accessControlId;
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

  /**
   * Restricts the counts to grants carrying this permission. It is not a dimension: every metric is
   * stored per permission, so this narrows the same measure rather than selecting a different one.
   * Admin is its own permission and implies neither read nor write, so it means unrestricted.
   */
  public GlobalPermission getPermission() {
    return permission;
  }

  public void setPermission(GlobalPermission permission) {
    this.permission = permission;
  }

  public String getAccessControlId() {
    return accessControlId;
  }

  public void setAccessControlId(String accessControlId) {
    this.accessControlId = accessControlId;
  }

  @Override
  public String toString() {
    return "AccessControlInsightsFilterInput{dataSourceId='" + dataSourceId + "', search='" + search + "', permission='" + permission + "', accessControlId='" + accessControlId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlInsightsFilterInput that = (AccessControlInsightsFilterInput) o;
    return Objects.equals(dataSourceId, that.dataSourceId) &&
        Objects.equals(search, that.search) &&
        Objects.equals(permission, that.permission) &&
        Objects.equals(accessControlId, that.accessControlId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSourceId, search, permission, accessControlId);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String dataSourceId;

    private String search;

    /**
     * Restricts the counts to grants carrying this permission. It is not a dimension: every metric is
     * stored per permission, so this narrows the same measure rather than selecting a different one.
     * Admin is its own permission and implies neither read nor write, so it means unrestricted.
     */
    private GlobalPermission permission;

    private String accessControlId;

    public AccessControlInsightsFilterInput build() {
      AccessControlInsightsFilterInput result = new AccessControlInsightsFilterInput();
      result.dataSourceId = this.dataSourceId;
      result.search = this.search;
      result.permission = this.permission;
      result.accessControlId = this.accessControlId;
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

    /**
     * Restricts the counts to grants carrying this permission. It is not a dimension: every metric is
     * stored per permission, so this narrows the same measure rather than selecting a different one.
     * Admin is its own permission and implies neither read nor write, so it means unrestricted.
     */
    public Builder permission(GlobalPermission permission) {
      this.permission = permission;
      return this;
    }

    public Builder accessControlId(String accessControlId) {
      this.accessControlId = accessControlId;
      return this;
    }
  }
}
