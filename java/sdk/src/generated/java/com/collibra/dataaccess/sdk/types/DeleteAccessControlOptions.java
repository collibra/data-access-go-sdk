package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class DeleteAccessControlOptions {
  private boolean keepOrphanFilterRules = false;

  public DeleteAccessControlOptions() {
  }

  public DeleteAccessControlOptions(boolean keepOrphanFilterRules) {
    this.keepOrphanFilterRules = keepOrphanFilterRules;
  }

  public boolean getKeepOrphanFilterRules() {
    return keepOrphanFilterRules;
  }

  public void setKeepOrphanFilterRules(boolean keepOrphanFilterRules) {
    this.keepOrphanFilterRules = keepOrphanFilterRules;
  }

  @Override
  public String toString() {
    return "DeleteAccessControlOptions{keepOrphanFilterRules='" + keepOrphanFilterRules + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DeleteAccessControlOptions that = (DeleteAccessControlOptions) o;
    return keepOrphanFilterRules == that.keepOrphanFilterRules;
  }

  @Override
  public int hashCode() {
    return Objects.hash(keepOrphanFilterRules);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private boolean keepOrphanFilterRules = false;

    public DeleteAccessControlOptions build() {
      DeleteAccessControlOptions result = new DeleteAccessControlOptions();
      result.keepOrphanFilterRules = this.keepOrphanFilterRules;
      return result;
    }

    public Builder keepOrphanFilterRules(boolean keepOrphanFilterRules) {
      this.keepOrphanFilterRules = keepOrphanFilterRules;
      return this;
    }
  }
}
