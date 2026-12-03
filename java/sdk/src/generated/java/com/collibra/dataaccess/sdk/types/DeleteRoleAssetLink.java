package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Result of a delete role asset link operation.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class DeleteRoleAssetLink implements DeleteRoleAssetLinkResult {
  /**
   * Whether the delete was successful.
   */
  private boolean success;

  public DeleteRoleAssetLink() {
  }

  public DeleteRoleAssetLink(boolean success) {
    this.success = success;
  }

  /**
   * Whether the delete was successful.
   */
  public boolean getSuccess() {
    return success;
  }

  public void setSuccess(boolean success) {
    this.success = success;
  }

  @Override
  public String toString() {
    return "DeleteRoleAssetLink{success='" + success + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DeleteRoleAssetLink that = (DeleteRoleAssetLink) o;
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
    /**
     * Whether the delete was successful.
     */
    private boolean success;

    public DeleteRoleAssetLink build() {
      DeleteRoleAssetLink result = new DeleteRoleAssetLink();
      result.success = this.success;
      return result;
    }

    /**
     * Whether the delete was successful.
     */
    public Builder success(boolean success) {
      this.success = success;
      return this;
    }
  }
}
