package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * A usable data object that is reachable through one or more access controls, together with the permissions that apply to it.
 */
@Generated
public class UsableAccessItem {
  /**
   * The usable data object.
   */
  private DataObject dataObject;

  /**
   * The connector permissions that give access to the data object. Permissions that do not apply to the type of the data object are left out.
   */
  private List<String> permissions;

  /**
   * The global permissions that apply to the data object, either granted directly or derived from the connector permissions through the data source metadata.
   */
  private List<String> globalPermissions;

  /**
   * The access controls that provide the access to the data object.
   */
  private List<AccessControl> nearestAccessControls;

  public UsableAccessItem() {
  }

  public UsableAccessItem(DataObject dataObject, List<String> permissions,
      List<String> globalPermissions, List<AccessControl> nearestAccessControls) {
    this.dataObject = dataObject;
    this.permissions = permissions;
    this.globalPermissions = globalPermissions;
    this.nearestAccessControls = nearestAccessControls;
  }

  /**
   * The usable data object.
   */
  public DataObject getDataObject() {
    return dataObject;
  }

  public void setDataObject(DataObject dataObject) {
    this.dataObject = dataObject;
  }

  /**
   * The connector permissions that give access to the data object. Permissions that do not apply to the type of the data object are left out.
   */
  public List<String> getPermissions() {
    return permissions;
  }

  public void setPermissions(List<String> permissions) {
    this.permissions = permissions;
  }

  /**
   * The global permissions that apply to the data object, either granted directly or derived from the connector permissions through the data source metadata.
   */
  public List<String> getGlobalPermissions() {
    return globalPermissions;
  }

  public void setGlobalPermissions(List<String> globalPermissions) {
    this.globalPermissions = globalPermissions;
  }

  /**
   * The access controls that provide the access to the data object.
   */
  public List<AccessControl> getNearestAccessControls() {
    return nearestAccessControls;
  }

  public void setNearestAccessControls(List<AccessControl> nearestAccessControls) {
    this.nearestAccessControls = nearestAccessControls;
  }

  @Override
  public String toString() {
    return "UsableAccessItem{dataObject='" + dataObject + "', permissions='" + permissions + "', globalPermissions='" + globalPermissions + "', nearestAccessControls='" + nearestAccessControls + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UsableAccessItem that = (UsableAccessItem) o;
    return Objects.equals(dataObject, that.dataObject) &&
        Objects.equals(permissions, that.permissions) &&
        Objects.equals(globalPermissions, that.globalPermissions) &&
        Objects.equals(nearestAccessControls, that.nearestAccessControls);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataObject, permissions, globalPermissions, nearestAccessControls);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The usable data object.
     */
    private DataObject dataObject;

    /**
     * The connector permissions that give access to the data object. Permissions that do not apply to the type of the data object are left out.
     */
    private List<String> permissions;

    /**
     * The global permissions that apply to the data object, either granted directly or derived from the connector permissions through the data source metadata.
     */
    private List<String> globalPermissions;

    /**
     * The access controls that provide the access to the data object.
     */
    private List<AccessControl> nearestAccessControls;

    public UsableAccessItem build() {
      UsableAccessItem result = new UsableAccessItem();
      result.dataObject = this.dataObject;
      result.permissions = this.permissions;
      result.globalPermissions = this.globalPermissions;
      result.nearestAccessControls = this.nearestAccessControls;
      return result;
    }

    /**
     * The usable data object.
     */
    public Builder dataObject(DataObject dataObject) {
      this.dataObject = dataObject;
      return this;
    }

    /**
     * The connector permissions that give access to the data object. Permissions that do not apply to the type of the data object are left out.
     */
    public Builder permissions(List<String> permissions) {
      this.permissions = permissions;
      return this;
    }

    /**
     * The global permissions that apply to the data object, either granted directly or derived from the connector permissions through the data source metadata.
     */
    public Builder globalPermissions(List<String> globalPermissions) {
      this.globalPermissions = globalPermissions;
      return this;
    }

    /**
     * The access controls that provide the access to the data object.
     */
    public Builder nearestAccessControls(List<AccessControl> nearestAccessControls) {
      this.nearestAccessControls = nearestAccessControls;
      return this;
    }
  }
}
