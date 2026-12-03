package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class DataObjectSharePropertiesInput {
  private List<String> shareablePermissions;

  private List<String> correspondingSharedTypes;

  public DataObjectSharePropertiesInput() {
  }

  public DataObjectSharePropertiesInput(List<String> shareablePermissions,
      List<String> correspondingSharedTypes) {
    this.shareablePermissions = shareablePermissions;
    this.correspondingSharedTypes = correspondingSharedTypes;
  }

  public List<String> getShareablePermissions() {
    return shareablePermissions;
  }

  public void setShareablePermissions(List<String> shareablePermissions) {
    this.shareablePermissions = shareablePermissions;
  }

  public List<String> getCorrespondingSharedTypes() {
    return correspondingSharedTypes;
  }

  public void setCorrespondingSharedTypes(List<String> correspondingSharedTypes) {
    this.correspondingSharedTypes = correspondingSharedTypes;
  }

  @Override
  public String toString() {
    return "DataObjectSharePropertiesInput{shareablePermissions='" + shareablePermissions + "', correspondingSharedTypes='" + correspondingSharedTypes + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataObjectSharePropertiesInput that = (DataObjectSharePropertiesInput) o;
    return Objects.equals(shareablePermissions, that.shareablePermissions) &&
        Objects.equals(correspondingSharedTypes, that.correspondingSharedTypes);
  }

  @Override
  public int hashCode() {
    return Objects.hash(shareablePermissions, correspondingSharedTypes);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<String> shareablePermissions;

    private List<String> correspondingSharedTypes;

    public DataObjectSharePropertiesInput build() {
      DataObjectSharePropertiesInput result = new DataObjectSharePropertiesInput();
      result.shareablePermissions = this.shareablePermissions;
      result.correspondingSharedTypes = this.correspondingSharedTypes;
      return result;
    }

    public Builder shareablePermissions(List<String> shareablePermissions) {
      this.shareablePermissions = shareablePermissions;
      return this;
    }

    public Builder correspondingSharedTypes(List<String> correspondingSharedTypes) {
      this.correspondingSharedTypes = correspondingSharedTypes;
      return this;
    }
  }
}
