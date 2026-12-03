package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The result object when deleting a grant category.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class DeleteGrantCategory implements DeleteGrantCategoryResult {
  private boolean success;

  public DeleteGrantCategory() {
  }

  public DeleteGrantCategory(boolean success) {
    this.success = success;
  }

  public boolean getSuccess() {
    return success;
  }

  public void setSuccess(boolean success) {
    this.success = success;
  }

  @Override
  public String toString() {
    return "DeleteGrantCategory{success='" + success + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DeleteGrantCategory that = (DeleteGrantCategory) o;
    return success == that.success;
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
    private boolean success;

    public DeleteGrantCategory build() {
      DeleteGrantCategory result = new DeleteGrantCategory();
      result.success = this.success;
      return result;
    }

    public Builder success(boolean success) {
      this.success = success;
      return this;
    }
  }
}
