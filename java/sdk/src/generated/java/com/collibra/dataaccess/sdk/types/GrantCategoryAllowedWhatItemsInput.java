package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object to specify which WHAT items are allowed for a grant category.
 */
@Generated
public class GrantCategoryAllowedWhatItemsInput {
  /**
   * If true, data objects are allowed in the WHAT list of the access control.
   */
  private boolean dataObject;

  public GrantCategoryAllowedWhatItemsInput() {
  }

  public GrantCategoryAllowedWhatItemsInput(boolean dataObject) {
    this.dataObject = dataObject;
  }

  /**
   * If true, data objects are allowed in the WHAT list of the access control.
   */
  public boolean getDataObject() {
    return dataObject;
  }

  public void setDataObject(boolean dataObject) {
    this.dataObject = dataObject;
  }

  @Override
  public String toString() {
    return "GrantCategoryAllowedWhatItemsInput{dataObject='" + dataObject + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    GrantCategoryAllowedWhatItemsInput that = (GrantCategoryAllowedWhatItemsInput) o;
    return dataObject == that.dataObject;
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataObject);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * If true, data objects are allowed in the WHAT list of the access control.
     */
    private boolean dataObject;

    public GrantCategoryAllowedWhatItemsInput build() {
      GrantCategoryAllowedWhatItemsInput result = new GrantCategoryAllowedWhatItemsInput();
      result.dataObject = this.dataObject;
      return result;
    }

    /**
     * If true, data objects are allowed in the WHAT list of the access control.
     */
    public Builder dataObject(boolean dataObject) {
      this.dataObject = dataObject;
      return this;
    }
  }
}
