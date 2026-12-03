package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessGraphChildEdgeProps implements com.collibra.dataaccess.sdk.types.EdgeProps {
  private String edgeName;

  public AccessGraphChildEdgeProps() {
  }

  public AccessGraphChildEdgeProps(String edgeName) {
    this.edgeName = edgeName;
  }

  public String getEdgeName() {
    return edgeName;
  }

  public void setEdgeName(String edgeName) {
    this.edgeName = edgeName;
  }

  @Override
  public String toString() {
    return "AccessGraphChildEdgeProps{edgeName='" + edgeName + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessGraphChildEdgeProps that = (AccessGraphChildEdgeProps) o;
    return Objects.equals(edgeName, that.edgeName);
  }

  @Override
  public int hashCode() {
    return Objects.hash(edgeName);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String edgeName;

    public AccessGraphChildEdgeProps build() {
      AccessGraphChildEdgeProps result = new AccessGraphChildEdgeProps();
      result.edgeName = this.edgeName;
      return result;
    }

    public Builder edgeName(String edgeName) {
      this.edgeName = edgeName;
      return this;
    }
  }
}
