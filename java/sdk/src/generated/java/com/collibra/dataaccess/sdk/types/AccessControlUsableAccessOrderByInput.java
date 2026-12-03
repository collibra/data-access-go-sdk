package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessControlUsableAccessOrderByInput {
  private DataObjectOrderByInput dataObject;

  public AccessControlUsableAccessOrderByInput() {
  }

  public AccessControlUsableAccessOrderByInput(DataObjectOrderByInput dataObject) {
    this.dataObject = dataObject;
  }

  public DataObjectOrderByInput getDataObject() {
    return dataObject;
  }

  public void setDataObject(DataObjectOrderByInput dataObject) {
    this.dataObject = dataObject;
  }

  @Override
  public String toString() {
    return "AccessControlUsableAccessOrderByInput{dataObject='" + dataObject + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlUsableAccessOrderByInput that = (AccessControlUsableAccessOrderByInput) o;
    return Objects.equals(dataObject, that.dataObject);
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
    private DataObjectOrderByInput dataObject;

    public AccessControlUsableAccessOrderByInput build() {
      AccessControlUsableAccessOrderByInput result = new AccessControlUsableAccessOrderByInput();
      result.dataObject = this.dataObject;
      return result;
    }

    public Builder dataObject(DataObjectOrderByInput dataObject) {
      this.dataObject = dataObject;
      return this;
    }
  }
}
