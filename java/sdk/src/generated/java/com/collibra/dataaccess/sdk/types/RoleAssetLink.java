package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * Represents a link between an access control (Role or Group) and a Collibra asset (e.g. Data Product Port, Data Set).
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class RoleAssetLink implements RoleAssetLinkResult {
  /**
   * Unique identifier of the role asset link.
   */
  private String id;

  /**
   * The Collibra asset ID linked to the access control.
   */
  private String assetId;

  /**
   * The access control (Role or Group) that this link belongs to.
   */
  private AccessControlResult accessControl;

  /**
   * Timestamp when the link was created.
   */
  private Instant createdAt;

  public RoleAssetLink() {
  }

  public RoleAssetLink(String id, String assetId, AccessControlResult accessControl,
      Instant createdAt) {
    this.id = id;
    this.assetId = assetId;
    this.accessControl = accessControl;
    this.createdAt = createdAt;
  }

  /**
   * Unique identifier of the role asset link.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * The Collibra asset ID linked to the access control.
   */
  public String getAssetId() {
    return assetId;
  }

  public void setAssetId(String assetId) {
    this.assetId = assetId;
  }

  /**
   * The access control (Role or Group) that this link belongs to.
   */
  public AccessControlResult getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(AccessControlResult accessControl) {
    this.accessControl = accessControl;
  }

  /**
   * Timestamp when the link was created.
   */
  public Instant getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Instant createdAt) {
    this.createdAt = createdAt;
  }

  @Override
  public String toString() {
    return "RoleAssetLink{id='" + id + "', assetId='" + assetId + "', accessControl='" + accessControl + "', createdAt='" + createdAt + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    RoleAssetLink that = (RoleAssetLink) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(assetId, that.assetId) &&
        Objects.equals(accessControl, that.accessControl) &&
        Objects.equals(createdAt, that.createdAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, assetId, accessControl, createdAt);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Unique identifier of the role asset link.
     */
    private String id;

    /**
     * The Collibra asset ID linked to the access control.
     */
    private String assetId;

    /**
     * The access control (Role or Group) that this link belongs to.
     */
    private AccessControlResult accessControl;

    /**
     * Timestamp when the link was created.
     */
    private Instant createdAt;

    public RoleAssetLink build() {
      RoleAssetLink result = new RoleAssetLink();
      result.id = this.id;
      result.assetId = this.assetId;
      result.accessControl = this.accessControl;
      result.createdAt = this.createdAt;
      return result;
    }

    /**
     * Unique identifier of the role asset link.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * The Collibra asset ID linked to the access control.
     */
    public Builder assetId(String assetId) {
      this.assetId = assetId;
      return this;
    }

    /**
     * The access control (Role or Group) that this link belongs to.
     */
    public Builder accessControl(AccessControlResult accessControl) {
      this.accessControl = accessControl;
      return this;
    }

    /**
     * Timestamp when the link was created.
     */
    public Builder createdAt(Instant createdAt) {
      this.createdAt = createdAt;
      return this;
    }
  }
}
