package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object for updating the linked asset on an access control.
 */
@Generated
public class UpdateRoleAssetLinkInput {
  /**
   * The access control ID whose asset link to update.
   */
  private String accessControlId;

  /**
   * The new Collibra asset ID to link.
   */
  private String assetId;

  public UpdateRoleAssetLinkInput() {
  }

  public UpdateRoleAssetLinkInput(String accessControlId, String assetId) {
    this.accessControlId = accessControlId;
    this.assetId = assetId;
  }

  /**
   * The access control ID whose asset link to update.
   */
  public String getAccessControlId() {
    return accessControlId;
  }

  public void setAccessControlId(String accessControlId) {
    this.accessControlId = accessControlId;
  }

  /**
   * The new Collibra asset ID to link.
   */
  public String getAssetId() {
    return assetId;
  }

  public void setAssetId(String assetId) {
    this.assetId = assetId;
  }

  @Override
  public String toString() {
    return "UpdateRoleAssetLinkInput{accessControlId='" + accessControlId + "', assetId='" + assetId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UpdateRoleAssetLinkInput that = (UpdateRoleAssetLinkInput) o;
    return Objects.equals(accessControlId, that.accessControlId) &&
        Objects.equals(assetId, that.assetId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessControlId, assetId);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The access control ID whose asset link to update.
     */
    private String accessControlId;

    /**
     * The new Collibra asset ID to link.
     */
    private String assetId;

    public UpdateRoleAssetLinkInput build() {
      UpdateRoleAssetLinkInput result = new UpdateRoleAssetLinkInput();
      result.accessControlId = this.accessControlId;
      result.assetId = this.assetId;
      return result;
    }

    /**
     * The access control ID whose asset link to update.
     */
    public Builder accessControlId(String accessControlId) {
      this.accessControlId = accessControlId;
      return this;
    }

    /**
     * The new Collibra asset ID to link.
     */
    public Builder assetId(String assetId) {
      this.assetId = assetId;
      return this;
    }
  }
}
