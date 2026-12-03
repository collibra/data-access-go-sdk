package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The result object when deleting an asset type link configuration.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class DeleteAssetTypeLinkConfiguration implements DeleteAssetTypeLinkConfigurationResult {
  private boolean success;

  public DeleteAssetTypeLinkConfiguration() {
  }

  public DeleteAssetTypeLinkConfiguration(boolean success) {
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
    return "DeleteAssetTypeLinkConfiguration{success='" + success + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DeleteAssetTypeLinkConfiguration that = (DeleteAssetTypeLinkConfiguration) o;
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

    public DeleteAssetTypeLinkConfiguration build() {
      DeleteAssetTypeLinkConfiguration result = new DeleteAssetTypeLinkConfiguration();
      result.success = this.success;
      return result;
    }

    public Builder success(boolean success) {
      this.success = success;
      return this;
    }
  }
}
