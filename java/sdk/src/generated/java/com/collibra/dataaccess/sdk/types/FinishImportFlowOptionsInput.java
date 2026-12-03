package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class FinishImportFlowOptionsInput {
  private Boolean skipCleanup = false;

  public FinishImportFlowOptionsInput() {
  }

  public FinishImportFlowOptionsInput(Boolean skipCleanup) {
    this.skipCleanup = skipCleanup;
  }

  public Boolean getSkipCleanup() {
    return skipCleanup;
  }

  public void setSkipCleanup(Boolean skipCleanup) {
    this.skipCleanup = skipCleanup;
  }

  @Override
  public String toString() {
    return "FinishImportFlowOptionsInput{skipCleanup='" + skipCleanup + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    FinishImportFlowOptionsInput that = (FinishImportFlowOptionsInput) o;
    return Objects.equals(skipCleanup, that.skipCleanup);
  }

  @Override
  public int hashCode() {
    return Objects.hash(skipCleanup);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Boolean skipCleanup = false;

    public FinishImportFlowOptionsInput build() {
      FinishImportFlowOptionsInput result = new FinishImportFlowOptionsInput();
      result.skipCleanup = this.skipCleanup;
      return result;
    }

    public Builder skipCleanup(Boolean skipCleanup) {
      this.skipCleanup = skipCleanup;
      return this;
    }
  }
}
