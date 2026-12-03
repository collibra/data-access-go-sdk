package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class EdgeConnectionTypeManifest {
  private String name;

  private String family;

  public EdgeConnectionTypeManifest() {
  }

  public EdgeConnectionTypeManifest(String name, String family) {
    this.name = name;
    this.family = family;
  }

  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  public String getFamily() {
    return family;
  }

  public void setFamily(String family) {
    this.family = family;
  }

  @Override
  public String toString() {
    return "EdgeConnectionTypeManifest{name='" + name + "', family='" + family + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    EdgeConnectionTypeManifest that = (EdgeConnectionTypeManifest) o;
    return Objects.equals(name, that.name) &&
        Objects.equals(family, that.family);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, family);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String name;

    private String family;

    public EdgeConnectionTypeManifest build() {
      EdgeConnectionTypeManifest result = new EdgeConnectionTypeManifest();
      result.name = this.name;
      result.family = this.family;
      return result;
    }

    public Builder name(String name) {
      this.name = name;
      return this;
    }

    public Builder family(String family) {
      this.family = family;
      return this;
    }
  }
}
