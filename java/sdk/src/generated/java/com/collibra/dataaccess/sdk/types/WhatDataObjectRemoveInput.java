package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Input object to identify a WHAT data object to remove from an access control. When both permissions and globalPermissions are omitted, the entire WHAT link is removed. When specific permissions are provided, only those permissions are subtracted.
 */
@Generated
public class WhatDataObjectRemoveInput {
  /**
   * The ID of the data object to remove or remove permissions from.
   */
  private String dataObject;

  /**
   * Specific permissions to remove. When omitted (together with globalPermissions), removes the entire WHAT link.
   */
  private List<String> permissions;

  /**
   * Specific global permissions to remove. When omitted (together with permissions), removes the entire WHAT link.
   */
  private List<String> globalPermissions;

  public WhatDataObjectRemoveInput() {
  }

  public WhatDataObjectRemoveInput(String dataObject, List<String> permissions,
      List<String> globalPermissions) {
    this.dataObject = dataObject;
    this.permissions = permissions;
    this.globalPermissions = globalPermissions;
  }

  /**
   * The ID of the data object to remove or remove permissions from.
   */
  public String getDataObject() {
    return dataObject;
  }

  public void setDataObject(String dataObject) {
    this.dataObject = dataObject;
  }

  /**
   * Specific permissions to remove. When omitted (together with globalPermissions), removes the entire WHAT link.
   */
  public List<String> getPermissions() {
    return permissions;
  }

  public void setPermissions(List<String> permissions) {
    this.permissions = permissions;
  }

  /**
   * Specific global permissions to remove. When omitted (together with permissions), removes the entire WHAT link.
   */
  public List<String> getGlobalPermissions() {
    return globalPermissions;
  }

  public void setGlobalPermissions(List<String> globalPermissions) {
    this.globalPermissions = globalPermissions;
  }

  @Override
  public String toString() {
    return "WhatDataObjectRemoveInput{dataObject='" + dataObject + "', permissions='" + permissions + "', globalPermissions='" + globalPermissions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    WhatDataObjectRemoveInput that = (WhatDataObjectRemoveInput) o;
    return Objects.equals(dataObject, that.dataObject) &&
        Objects.equals(permissions, that.permissions) &&
        Objects.equals(globalPermissions, that.globalPermissions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataObject, permissions, globalPermissions);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the data object to remove or remove permissions from.
     */
    private String dataObject;

    /**
     * Specific permissions to remove. When omitted (together with globalPermissions), removes the entire WHAT link.
     */
    private List<String> permissions;

    /**
     * Specific global permissions to remove. When omitted (together with permissions), removes the entire WHAT link.
     */
    private List<String> globalPermissions;

    public WhatDataObjectRemoveInput build() {
      WhatDataObjectRemoveInput result = new WhatDataObjectRemoveInput();
      result.dataObject = this.dataObject;
      result.permissions = this.permissions;
      result.globalPermissions = this.globalPermissions;
      return result;
    }

    /**
     * The ID of the data object to remove or remove permissions from.
     */
    public Builder dataObject(String dataObject) {
      this.dataObject = dataObject;
      return this;
    }

    /**
     * Specific permissions to remove. When omitted (together with globalPermissions), removes the entire WHAT link.
     */
    public Builder permissions(List<String> permissions) {
      this.permissions = permissions;
      return this;
    }

    /**
     * Specific global permissions to remove. When omitted (together with permissions), removes the entire WHAT link.
     */
    public Builder globalPermissions(List<String> globalPermissions) {
      this.globalPermissions = globalPermissions;
      return this;
    }
  }
}
