package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class EdgeConnectionType {
  private String id;

  private EdgeConnectionTypeManifest manifest;

  public EdgeConnectionType() {
  }

  public EdgeConnectionType(String id, EdgeConnectionTypeManifest manifest) {
    this.id = id;
    this.manifest = manifest;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  public EdgeConnectionTypeManifest getManifest() {
    return manifest;
  }

  public void setManifest(EdgeConnectionTypeManifest manifest) {
    this.manifest = manifest;
  }

  @Override
  public String toString() {
    return "EdgeConnectionType{id='" + id + "', manifest='" + manifest + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    EdgeConnectionType that = (EdgeConnectionType) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(manifest, that.manifest);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, manifest);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String id;

    private EdgeConnectionTypeManifest manifest;

    public EdgeConnectionType build() {
      EdgeConnectionType result = new EdgeConnectionType();
      result.id = this.id;
      result.manifest = this.manifest;
      return result;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }

    public Builder manifest(EdgeConnectionTypeManifest manifest) {
      this.manifest = manifest;
      return this;
    }
  }
}
