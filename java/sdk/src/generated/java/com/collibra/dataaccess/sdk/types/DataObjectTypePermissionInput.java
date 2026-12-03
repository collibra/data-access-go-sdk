package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Input object for a permission on a data object type.
 */
@Generated
public class DataObjectTypePermissionInput {
  /**
   * The permission itself, specific to the data source (e.g. SELECT, INSERT, roles/bigquery.dataViewer...).
   */
  private String permission;

  /**
   * The global permissions under which this permission can be categorized.
   */
  private List<String> globalPermissions;

  private List<String> usageGlobalPermissions;

  /**
   * The description of the permissions.
   */
  private String description;

  /**
   * If true, this permission cannot be set by the user in the user interface.
   */
  private Boolean cannotBeGranted;

  public DataObjectTypePermissionInput() {
  }

  public DataObjectTypePermissionInput(String permission, List<String> globalPermissions,
      List<String> usageGlobalPermissions, String description, Boolean cannotBeGranted) {
    this.permission = permission;
    this.globalPermissions = globalPermissions;
    this.usageGlobalPermissions = usageGlobalPermissions;
    this.description = description;
    this.cannotBeGranted = cannotBeGranted;
  }

  /**
   * The permission itself, specific to the data source (e.g. SELECT, INSERT, roles/bigquery.dataViewer...).
   */
  public String getPermission() {
    return permission;
  }

  public void setPermission(String permission) {
    this.permission = permission;
  }

  /**
   * The global permissions under which this permission can be categorized.
   */
  public List<String> getGlobalPermissions() {
    return globalPermissions;
  }

  public void setGlobalPermissions(List<String> globalPermissions) {
    this.globalPermissions = globalPermissions;
  }

  public List<String> getUsageGlobalPermissions() {
    return usageGlobalPermissions;
  }

  public void setUsageGlobalPermissions(List<String> usageGlobalPermissions) {
    this.usageGlobalPermissions = usageGlobalPermissions;
  }

  /**
   * The description of the permissions.
   */
  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  /**
   * If true, this permission cannot be set by the user in the user interface.
   */
  public Boolean getCannotBeGranted() {
    return cannotBeGranted;
  }

  public void setCannotBeGranted(Boolean cannotBeGranted) {
    this.cannotBeGranted = cannotBeGranted;
  }

  @Override
  public String toString() {
    return "DataObjectTypePermissionInput{permission='" + permission + "', globalPermissions='" + globalPermissions + "', usageGlobalPermissions='" + usageGlobalPermissions + "', description='" + description + "', cannotBeGranted='" + cannotBeGranted + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataObjectTypePermissionInput that = (DataObjectTypePermissionInput) o;
    return Objects.equals(permission, that.permission) &&
        Objects.equals(globalPermissions, that.globalPermissions) &&
        Objects.equals(usageGlobalPermissions, that.usageGlobalPermissions) &&
        Objects.equals(description, that.description) &&
        Objects.equals(cannotBeGranted, that.cannotBeGranted);
  }

  @Override
  public int hashCode() {
    return Objects.hash(permission, globalPermissions, usageGlobalPermissions, description, cannotBeGranted);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The permission itself, specific to the data source (e.g. SELECT, INSERT, roles/bigquery.dataViewer...).
     */
    private String permission;

    /**
     * The global permissions under which this permission can be categorized.
     */
    private List<String> globalPermissions;

    private List<String> usageGlobalPermissions;

    /**
     * The description of the permissions.
     */
    private String description;

    /**
     * If true, this permission cannot be set by the user in the user interface.
     */
    private Boolean cannotBeGranted;

    public DataObjectTypePermissionInput build() {
      DataObjectTypePermissionInput result = new DataObjectTypePermissionInput();
      result.permission = this.permission;
      result.globalPermissions = this.globalPermissions;
      result.usageGlobalPermissions = this.usageGlobalPermissions;
      result.description = this.description;
      result.cannotBeGranted = this.cannotBeGranted;
      return result;
    }

    /**
     * The permission itself, specific to the data source (e.g. SELECT, INSERT, roles/bigquery.dataViewer...).
     */
    public Builder permission(String permission) {
      this.permission = permission;
      return this;
    }

    /**
     * The global permissions under which this permission can be categorized.
     */
    public Builder globalPermissions(List<String> globalPermissions) {
      this.globalPermissions = globalPermissions;
      return this;
    }

    public Builder usageGlobalPermissions(List<String> usageGlobalPermissions) {
      this.usageGlobalPermissions = usageGlobalPermissions;
      return this;
    }

    /**
     * The description of the permissions.
     */
    public Builder description(String description) {
      this.description = description;
      return this;
    }

    /**
     * If true, this permission cannot be set by the user in the user interface.
     */
    public Builder cannotBeGranted(Boolean cannotBeGranted) {
      this.cannotBeGranted = cannotBeGranted;
      return this;
    }
  }
}
