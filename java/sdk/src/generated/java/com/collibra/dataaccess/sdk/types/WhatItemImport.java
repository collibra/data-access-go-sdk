package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Integer;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class WhatItemImport {
  private String accessControlExternalId;

  private DataObjectReferenceImport dataObject;

  private List<String> permissions;

  /**
   * The position of the item among the WHAT items of the access control, starting at 0. Required to finish the WHAT with accessControlFinished.
   */
  private Integer chunkIndex;

  public WhatItemImport() {
  }

  public WhatItemImport(String accessControlExternalId, DataObjectReferenceImport dataObject,
      List<String> permissions, Integer chunkIndex) {
    this.accessControlExternalId = accessControlExternalId;
    this.dataObject = dataObject;
    this.permissions = permissions;
    this.chunkIndex = chunkIndex;
  }

  public String getAccessControlExternalId() {
    return accessControlExternalId;
  }

  public void setAccessControlExternalId(String accessControlExternalId) {
    this.accessControlExternalId = accessControlExternalId;
  }

  public DataObjectReferenceImport getDataObject() {
    return dataObject;
  }

  public void setDataObject(DataObjectReferenceImport dataObject) {
    this.dataObject = dataObject;
  }

  public List<String> getPermissions() {
    return permissions;
  }

  public void setPermissions(List<String> permissions) {
    this.permissions = permissions;
  }

  /**
   * The position of the item among the WHAT items of the access control, starting at 0. Required to finish the WHAT with accessControlFinished.
   */
  public Integer getChunkIndex() {
    return chunkIndex;
  }

  public void setChunkIndex(Integer chunkIndex) {
    this.chunkIndex = chunkIndex;
  }

  @Override
  public String toString() {
    return "WhatItemImport{accessControlExternalId='" + accessControlExternalId + "', dataObject='" + dataObject + "', permissions='" + permissions + "', chunkIndex='" + chunkIndex + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    WhatItemImport that = (WhatItemImport) o;
    return Objects.equals(accessControlExternalId, that.accessControlExternalId) &&
        Objects.equals(dataObject, that.dataObject) &&
        Objects.equals(permissions, that.permissions) &&
        Objects.equals(chunkIndex, that.chunkIndex);
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessControlExternalId, dataObject, permissions, chunkIndex);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String accessControlExternalId;

    private DataObjectReferenceImport dataObject;

    private List<String> permissions;

    /**
     * The position of the item among the WHAT items of the access control, starting at 0. Required to finish the WHAT with accessControlFinished.
     */
    private Integer chunkIndex;

    public WhatItemImport build() {
      WhatItemImport result = new WhatItemImport();
      result.accessControlExternalId = this.accessControlExternalId;
      result.dataObject = this.dataObject;
      result.permissions = this.permissions;
      result.chunkIndex = this.chunkIndex;
      return result;
    }

    public Builder accessControlExternalId(String accessControlExternalId) {
      this.accessControlExternalId = accessControlExternalId;
      return this;
    }

    public Builder dataObject(DataObjectReferenceImport dataObject) {
      this.dataObject = dataObject;
      return this;
    }

    public Builder permissions(List<String> permissions) {
      this.permissions = permissions;
      return this;
    }

    /**
     * The position of the item among the WHAT items of the access control, starting at 0. Required to finish the WHAT with accessControlFinished.
     */
    public Builder chunkIndex(Integer chunkIndex) {
      this.chunkIndex = chunkIndex;
      return this;
    }
  }
}
