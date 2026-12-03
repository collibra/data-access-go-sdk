package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The result of a delete tag operation.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class DeleteTag implements DeleteTagResult {
  private Boolean success;

  public DeleteTag() {
  }

  public DeleteTag(Boolean success) {
    this.success = success;
  }

  public Boolean getSuccess() {
    return success;
  }

  public void setSuccess(Boolean success) {
    this.success = success;
  }

  @Override
  public String toString() {
    return "DeleteTag{success='" + success + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DeleteTag that = (DeleteTag) o;
    return Objects.equals(success, that.success);
  }

  @Override
  public int hashCode() {
    return Objects.hash(success);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Boolean success;

    public DeleteTag build() {
      DeleteTag result = new DeleteTag();
      result.success = this.success;
      return result;
    }

    public Builder success(Boolean success) {
      this.success = success;
      return this;
    }
  }
}
