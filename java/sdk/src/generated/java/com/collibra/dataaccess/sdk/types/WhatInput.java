package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class WhatInput {
  private List<String> permissions;

  private List<String> globalPermissions;

  private List<String> dataObjects;

  public WhatInput() {
  }

  public WhatInput(List<String> permissions, List<String> globalPermissions,
      List<String> dataObjects) {
    this.permissions = permissions;
    this.globalPermissions = globalPermissions;
    this.dataObjects = dataObjects;
  }

  public List<String> getPermissions() {
    return permissions;
  }

  public void setPermissions(List<String> permissions) {
    this.permissions = permissions;
  }

  public List<String> getGlobalPermissions() {
    return globalPermissions;
  }

  public void setGlobalPermissions(List<String> globalPermissions) {
    this.globalPermissions = globalPermissions;
  }

  public List<String> getDataObjects() {
    return dataObjects;
  }

  public void setDataObjects(List<String> dataObjects) {
    this.dataObjects = dataObjects;
  }

  @Override
  public String toString() {
    return "WhatInput{permissions='" + permissions + "', globalPermissions='" + globalPermissions + "', dataObjects='" + dataObjects + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    WhatInput that = (WhatInput) o;
    return Objects.equals(permissions, that.permissions) &&
        Objects.equals(globalPermissions, that.globalPermissions) &&
        Objects.equals(dataObjects, that.dataObjects);
  }

  @Override
  public int hashCode() {
    return Objects.hash(permissions, globalPermissions, dataObjects);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<String> permissions;

    private List<String> globalPermissions;

    private List<String> dataObjects;

    public WhatInput build() {
      WhatInput result = new WhatInput();
      result.permissions = this.permissions;
      result.globalPermissions = this.globalPermissions;
      result.dataObjects = this.dataObjects;
      return result;
    }

    public Builder permissions(List<String> permissions) {
      this.permissions = permissions;
      return this;
    }

    public Builder globalPermissions(List<String> globalPermissions) {
      this.globalPermissions = globalPermissions;
      return this;
    }

    public Builder dataObjects(List<String> dataObjects) {
      this.dataObjects = dataObjects;
      return this;
    }
  }
}
