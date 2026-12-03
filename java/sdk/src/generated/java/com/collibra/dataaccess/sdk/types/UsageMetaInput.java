package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class UsageMetaInput {
  private String defaultLevel;

  private List<UsageMetaInputDetail> levels;

  public UsageMetaInput() {
  }

  public UsageMetaInput(String defaultLevel, List<UsageMetaInputDetail> levels) {
    this.defaultLevel = defaultLevel;
    this.levels = levels;
  }

  public String getDefaultLevel() {
    return defaultLevel;
  }

  public void setDefaultLevel(String defaultLevel) {
    this.defaultLevel = defaultLevel;
  }

  public List<UsageMetaInputDetail> getLevels() {
    return levels;
  }

  public void setLevels(List<UsageMetaInputDetail> levels) {
    this.levels = levels;
  }

  @Override
  public String toString() {
    return "UsageMetaInput{defaultLevel='" + defaultLevel + "', levels='" + levels + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UsageMetaInput that = (UsageMetaInput) o;
    return Objects.equals(defaultLevel, that.defaultLevel) &&
        Objects.equals(levels, that.levels);
  }

  @Override
  public int hashCode() {
    return Objects.hash(defaultLevel, levels);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String defaultLevel;

    private List<UsageMetaInputDetail> levels;

    public UsageMetaInput build() {
      UsageMetaInput result = new UsageMetaInput();
      result.defaultLevel = this.defaultLevel;
      result.levels = this.levels;
      return result;
    }

    public Builder defaultLevel(String defaultLevel) {
      this.defaultLevel = defaultLevel;
      return this;
    }

    public Builder levels(List<UsageMetaInputDetail> levels) {
      this.levels = levels;
      return this;
    }
  }
}
