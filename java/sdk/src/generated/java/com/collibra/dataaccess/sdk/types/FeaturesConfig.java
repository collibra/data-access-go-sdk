package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class FeaturesConfig {
  private boolean directAccess;

  public FeaturesConfig() {
  }

  public FeaturesConfig(boolean directAccess) {
    this.directAccess = directAccess;
  }

  public boolean getDirectAccess() {
    return directAccess;
  }

  public void setDirectAccess(boolean directAccess) {
    this.directAccess = directAccess;
  }

  @Override
  public String toString() {
    return "FeaturesConfig{directAccess='" + directAccess + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    FeaturesConfig that = (FeaturesConfig) o;
    return directAccess == that.directAccess;
  }

  @Override
  public int hashCode() {
    return Objects.hash(directAccess);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private boolean directAccess;

    public FeaturesConfig build() {
      FeaturesConfig result = new FeaturesConfig();
      result.directAccess = this.directAccess;
      return result;
    }

    public Builder directAccess(boolean directAccess) {
      this.directAccess = directAccess;
      return this;
    }
  }
}
