package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class UserUsableAccessOrderByInput {
  private DataObjectOrderByInput dataObject;

  public UserUsableAccessOrderByInput() {
  }

  public UserUsableAccessOrderByInput(DataObjectOrderByInput dataObject) {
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
    return "UserUsableAccessOrderByInput{dataObject='" + dataObject + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UserUsableAccessOrderByInput that = (UserUsableAccessOrderByInput) o;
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

    public UserUsableAccessOrderByInput build() {
      UserUsableAccessOrderByInput result = new UserUsableAccessOrderByInput();
      result.dataObject = this.dataObject;
      return result;
    }

    public Builder dataObject(DataObjectOrderByInput dataObject) {
      this.dataObject = dataObject;
      return this;
    }
  }
}
