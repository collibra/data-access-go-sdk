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
public class SubmittedCommands implements SubmittedCommandsResult {
  private int submitted;

  public SubmittedCommands() {
  }

  public SubmittedCommands(int submitted) {
    this.submitted = submitted;
  }

  public int getSubmitted() {
    return submitted;
  }

  public void setSubmitted(int submitted) {
    this.submitted = submitted;
  }

  @Override
  public String toString() {
    return "SubmittedCommands{submitted='" + submitted + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    SubmittedCommands that = (SubmittedCommands) o;
    return submitted == that.submitted;
  }

  @Override
  public int hashCode() {
    return Objects.hash(submitted);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private int submitted;

    public SubmittedCommands build() {
      SubmittedCommands result = new SubmittedCommands();
      result.submitted = this.submitted;
      return result;
    }

    public Builder submitted(int submitted) {
      this.submitted = submitted;
      return this;
    }
  }
}
