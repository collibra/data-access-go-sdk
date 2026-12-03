package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessGraphWhoEdgeProps implements com.collibra.dataaccess.sdk.types.EdgeProps {
  private String edgeName;

  private Instant expiresAt;

  public AccessGraphWhoEdgeProps() {
  }

  public AccessGraphWhoEdgeProps(String edgeName, Instant expiresAt) {
    this.edgeName = edgeName;
    this.expiresAt = expiresAt;
  }

  public String getEdgeName() {
    return edgeName;
  }

  public void setEdgeName(String edgeName) {
    this.edgeName = edgeName;
  }

  public Instant getExpiresAt() {
    return expiresAt;
  }

  public void setExpiresAt(Instant expiresAt) {
    this.expiresAt = expiresAt;
  }

  @Override
  public String toString() {
    return "AccessGraphWhoEdgeProps{edgeName='" + edgeName + "', expiresAt='" + expiresAt + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessGraphWhoEdgeProps that = (AccessGraphWhoEdgeProps) o;
    return Objects.equals(edgeName, that.edgeName) &&
        Objects.equals(expiresAt, that.expiresAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(edgeName, expiresAt);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String edgeName;

    private Instant expiresAt;

    public AccessGraphWhoEdgeProps build() {
      AccessGraphWhoEdgeProps result = new AccessGraphWhoEdgeProps();
      result.edgeName = this.edgeName;
      result.expiresAt = this.expiresAt;
      return result;
    }

    public Builder edgeName(String edgeName) {
      this.edgeName = edgeName;
      return this;
    }

    public Builder expiresAt(Instant expiresAt) {
      this.expiresAt = expiresAt;
      return this;
    }
  }
}
