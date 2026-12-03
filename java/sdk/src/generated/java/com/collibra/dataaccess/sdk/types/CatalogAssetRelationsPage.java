package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * All assets reached by traversing relations from a source asset, fetched in one call. The traversal stops once it has collected enough data objects or has visited too many assets; limitReached reports whether such a cap was hit.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class CatalogAssetRelationsPage implements CatalogAssetRelationsPageResult {
  /**
   * Related assets reached by the traversal.
   */
  private List<RelatedAsset> assets;

  /**
   * True when a server-side cap (max data objects or max traversed assets) stopped the traversal before it was exhausted, meaning more related assets may exist.
   */
  private boolean limitReached;

  public CatalogAssetRelationsPage() {
  }

  public CatalogAssetRelationsPage(List<RelatedAsset> assets, boolean limitReached) {
    this.assets = assets;
    this.limitReached = limitReached;
  }

  /**
   * Related assets reached by the traversal.
   */
  public List<RelatedAsset> getAssets() {
    return assets;
  }

  public void setAssets(List<RelatedAsset> assets) {
    this.assets = assets;
  }

  /**
   * True when a server-side cap (max data objects or max traversed assets) stopped the traversal before it was exhausted, meaning more related assets may exist.
   */
  public boolean getLimitReached() {
    return limitReached;
  }

  public void setLimitReached(boolean limitReached) {
    this.limitReached = limitReached;
  }

  @Override
  public String toString() {
    return "CatalogAssetRelationsPage{assets='" + assets + "', limitReached='" + limitReached + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    CatalogAssetRelationsPage that = (CatalogAssetRelationsPage) o;
    return Objects.equals(assets, that.assets) &&
        limitReached == that.limitReached;
  }

  @Override
  public int hashCode() {
    return Objects.hash(assets, limitReached);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Related assets reached by the traversal.
     */
    private List<RelatedAsset> assets;

    /**
     * True when a server-side cap (max data objects or max traversed assets) stopped the traversal before it was exhausted, meaning more related assets may exist.
     */
    private boolean limitReached;

    public CatalogAssetRelationsPage build() {
      CatalogAssetRelationsPage result = new CatalogAssetRelationsPage();
      result.assets = this.assets;
      result.limitReached = this.limitReached;
      return result;
    }

    /**
     * Related assets reached by the traversal.
     */
    public Builder assets(List<RelatedAsset> assets) {
      this.assets = assets;
      return this;
    }

    /**
     * True when a server-side cap (max data objects or max traversed assets) stopped the traversal before it was exhausted, meaning more related assets may exist.
     */
    public Builder limitReached(boolean limitReached) {
      this.limitReached = limitReached;
      return this;
    }
  }
}
