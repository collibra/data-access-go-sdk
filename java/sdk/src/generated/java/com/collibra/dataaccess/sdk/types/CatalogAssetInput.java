package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;
import java.util.UUID;

@Generated
public class CatalogAssetInput {
  private UUID assetId;

  private UUID assetTypeId;

  public CatalogAssetInput() {
  }

  public CatalogAssetInput(UUID assetId, UUID assetTypeId) {
    this.assetId = assetId;
    this.assetTypeId = assetTypeId;
  }

  public UUID getAssetId() {
    return assetId;
  }

  public void setAssetId(UUID assetId) {
    this.assetId = assetId;
  }

  public UUID getAssetTypeId() {
    return assetTypeId;
  }

  public void setAssetTypeId(UUID assetTypeId) {
    this.assetTypeId = assetTypeId;
  }

  @Override
  public String toString() {
    return "CatalogAssetInput{assetId='" + assetId + "', assetTypeId='" + assetTypeId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    CatalogAssetInput that = (CatalogAssetInput) o;
    return Objects.equals(assetId, that.assetId) &&
        Objects.equals(assetTypeId, that.assetTypeId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(assetId, assetTypeId);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private UUID assetId;

    private UUID assetTypeId;

    public CatalogAssetInput build() {
      CatalogAssetInput result = new CatalogAssetInput();
      result.assetId = this.assetId;
      result.assetTypeId = this.assetTypeId;
      return result;
    }

    public Builder assetId(UUID assetId) {
      this.assetId = assetId;
      return this;
    }

    public Builder assetTypeId(UUID assetTypeId) {
      this.assetTypeId = assetTypeId;
      return this;
    }
  }
}
