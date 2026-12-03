package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessGraphWhatEdgeProps implements com.collibra.dataaccess.sdk.types.EdgeProps {
  private String edgeName;

  private List<String> permissions;

  private List<String> globalPermissions;

  public AccessGraphWhatEdgeProps() {
  }

  public AccessGraphWhatEdgeProps(String edgeName, List<String> permissions,
      List<String> globalPermissions) {
    this.edgeName = edgeName;
    this.permissions = permissions;
    this.globalPermissions = globalPermissions;
  }

  public String getEdgeName() {
    return edgeName;
  }

  public void setEdgeName(String edgeName) {
    this.edgeName = edgeName;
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

  @Override
  public String toString() {
    return "AccessGraphWhatEdgeProps{edgeName='" + edgeName + "', permissions='" + permissions + "', globalPermissions='" + globalPermissions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessGraphWhatEdgeProps that = (AccessGraphWhatEdgeProps) o;
    return Objects.equals(edgeName, that.edgeName) &&
        Objects.equals(permissions, that.permissions) &&
        Objects.equals(globalPermissions, that.globalPermissions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(edgeName, permissions, globalPermissions);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String edgeName;

    private List<String> permissions;

    private List<String> globalPermissions;

    public AccessGraphWhatEdgeProps build() {
      AccessGraphWhatEdgeProps result = new AccessGraphWhatEdgeProps();
      result.edgeName = this.edgeName;
      result.permissions = this.permissions;
      result.globalPermissions = this.globalPermissions;
      return result;
    }

    public Builder edgeName(String edgeName) {
      this.edgeName = edgeName;
      return this;
    }

    public Builder permissions(List<String> permissions) {
      this.permissions = permissions;
      return this;
    }

    public Builder globalPermissions(List<String> globalPermissions) {
      this.globalPermissions = globalPermissions;
      return this;
    }
  }
}
