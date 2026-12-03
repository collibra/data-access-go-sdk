package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Input object to represent a data object WHAT item for the access control.
 */
@Generated
public class AccessControlWhatInputDO {
  /**
   * The permissions to grant on the data object.
   */
  private List<String> permissions;

  /**
   * The global permissions to grant on the data object.
   */
  private List<String> globalPermissions;

  /**
   * The list of data object IDs to provide the access to.  Either this or `dataObjectByName` needs to be specified.
   */
  private List<String> dataObjects;

  /**
   * The reference by name to indicate the data object to provide access to. Either this or `dataObjects` needs to be specified.
   */
  private List<AccessControlWhatDoByNameInput> dataObjectByName;

  /**
   * The time at which this WHAT item will expire. Only used for Direct Access grants.
   */
  private Instant expiresAt;

  public AccessControlWhatInputDO() {
  }

  public AccessControlWhatInputDO(List<String> permissions, List<String> globalPermissions,
      List<String> dataObjects, List<AccessControlWhatDoByNameInput> dataObjectByName,
      Instant expiresAt) {
    this.permissions = permissions;
    this.globalPermissions = globalPermissions;
    this.dataObjects = dataObjects;
    this.dataObjectByName = dataObjectByName;
    this.expiresAt = expiresAt;
  }

  /**
   * The permissions to grant on the data object.
   */
  public List<String> getPermissions() {
    return permissions;
  }

  public void setPermissions(List<String> permissions) {
    this.permissions = permissions;
  }

  /**
   * The global permissions to grant on the data object.
   */
  public List<String> getGlobalPermissions() {
    return globalPermissions;
  }

  public void setGlobalPermissions(List<String> globalPermissions) {
    this.globalPermissions = globalPermissions;
  }

  /**
   * The list of data object IDs to provide the access to.  Either this or `dataObjectByName` needs to be specified.
   */
  public List<String> getDataObjects() {
    return dataObjects;
  }

  public void setDataObjects(List<String> dataObjects) {
    this.dataObjects = dataObjects;
  }

  /**
   * The reference by name to indicate the data object to provide access to. Either this or `dataObjects` needs to be specified.
   */
  public List<AccessControlWhatDoByNameInput> getDataObjectByName() {
    return dataObjectByName;
  }

  public void setDataObjectByName(List<AccessControlWhatDoByNameInput> dataObjectByName) {
    this.dataObjectByName = dataObjectByName;
  }

  /**
   * The time at which this WHAT item will expire. Only used for Direct Access grants.
   */
  public Instant getExpiresAt() {
    return expiresAt;
  }

  public void setExpiresAt(Instant expiresAt) {
    this.expiresAt = expiresAt;
  }

  @Override
  public String toString() {
    return "AccessControlWhatInputDO{permissions='" + permissions + "', globalPermissions='" + globalPermissions + "', dataObjects='" + dataObjects + "', dataObjectByName='" + dataObjectByName + "', expiresAt='" + expiresAt + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlWhatInputDO that = (AccessControlWhatInputDO) o;
    return Objects.equals(permissions, that.permissions) &&
        Objects.equals(globalPermissions, that.globalPermissions) &&
        Objects.equals(dataObjects, that.dataObjects) &&
        Objects.equals(dataObjectByName, that.dataObjectByName) &&
        Objects.equals(expiresAt, that.expiresAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(permissions, globalPermissions, dataObjects, dataObjectByName, expiresAt);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The permissions to grant on the data object.
     */
    private List<String> permissions;

    /**
     * The global permissions to grant on the data object.
     */
    private List<String> globalPermissions;

    /**
     * The list of data object IDs to provide the access to.  Either this or `dataObjectByName` needs to be specified.
     */
    private List<String> dataObjects;

    /**
     * The reference by name to indicate the data object to provide access to. Either this or `dataObjects` needs to be specified.
     */
    private List<AccessControlWhatDoByNameInput> dataObjectByName;

    /**
     * The time at which this WHAT item will expire. Only used for Direct Access grants.
     */
    private Instant expiresAt;

    public AccessControlWhatInputDO build() {
      AccessControlWhatInputDO result = new AccessControlWhatInputDO();
      result.permissions = this.permissions;
      result.globalPermissions = this.globalPermissions;
      result.dataObjects = this.dataObjects;
      result.dataObjectByName = this.dataObjectByName;
      result.expiresAt = this.expiresAt;
      return result;
    }

    /**
     * The permissions to grant on the data object.
     */
    public Builder permissions(List<String> permissions) {
      this.permissions = permissions;
      return this;
    }

    /**
     * The global permissions to grant on the data object.
     */
    public Builder globalPermissions(List<String> globalPermissions) {
      this.globalPermissions = globalPermissions;
      return this;
    }

    /**
     * The list of data object IDs to provide the access to.  Either this or `dataObjectByName` needs to be specified.
     */
    public Builder dataObjects(List<String> dataObjects) {
      this.dataObjects = dataObjects;
      return this;
    }

    /**
     * The reference by name to indicate the data object to provide access to. Either this or `dataObjects` needs to be specified.
     */
    public Builder dataObjectByName(List<AccessControlWhatDoByNameInput> dataObjectByName) {
      this.dataObjectByName = dataObjectByName;
      return this;
    }

    /**
     * The time at which this WHAT item will expire. Only used for Direct Access grants.
     */
    public Builder expiresAt(Instant expiresAt) {
      this.expiresAt = expiresAt;
      return this;
    }
  }
}
