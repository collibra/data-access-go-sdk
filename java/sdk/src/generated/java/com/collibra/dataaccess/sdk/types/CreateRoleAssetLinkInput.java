package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object for creating a link between an access control and a Collibra asset.
 */
@Generated
public class CreateRoleAssetLinkInput {
  /**
   * The access control ID (a Role or a Group) to link the asset to.
   */
  private String accessControlId;

  /**
   * The Collibra asset ID to link.
   */
  private String assetId;

  public CreateRoleAssetLinkInput() {
  }

  public CreateRoleAssetLinkInput(String accessControlId, String assetId) {
    this.accessControlId = accessControlId;
    this.assetId = assetId;
  }

  /**
   * The access control ID (a Role or a Group) to link the asset to.
   */
  public String getAccessControlId() {
    return accessControlId;
  }

  public void setAccessControlId(String accessControlId) {
    this.accessControlId = accessControlId;
  }

  /**
   * The Collibra asset ID to link.
   */
  public String getAssetId() {
    return assetId;
  }

  public void setAssetId(String assetId) {
    this.assetId = assetId;
  }

  @Override
  public String toString() {
    return "CreateRoleAssetLinkInput{accessControlId='" + accessControlId + "', assetId='" + assetId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    CreateRoleAssetLinkInput that = (CreateRoleAssetLinkInput) o;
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
     * The access control ID (a Role or a Group) to link the asset to.
     */
    private String accessControlId;

    /**
     * The Collibra asset ID to link.
     */
    private String assetId;

    public CreateRoleAssetLinkInput build() {
      CreateRoleAssetLinkInput result = new CreateRoleAssetLinkInput();
      result.accessControlId = this.accessControlId;
      result.assetId = this.assetId;
      return result;
    }

    /**
     * The access control ID (a Role or a Group) to link the asset to.
     */
    public Builder accessControlId(String accessControlId) {
      this.accessControlId = accessControlId;
      return this;
    }

    /**
     * The Collibra asset ID to link.
     */
    public Builder assetId(String assetId) {
      this.assetId = assetId;
      return this;
    }
  }
}
