package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Error when the user tries to create a resource that already exists.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AlreadyExistsError implements DataSourceResult, com.collibra.dataaccess.sdk.types.BaseError {
  private String message;

  private String id;

  public AlreadyExistsError() {
  }

  public AlreadyExistsError(String message, String id) {
    this.message = message;
    this.id = id;
  }

  public String getMessage() {
    return message;
  }

  public void setMessage(String message) {
    this.message = message;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  @Override
  public String toString() {
    return "AlreadyExistsError{message='" + message + "', id='" + id + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AlreadyExistsError that = (AlreadyExistsError) o;
    return Objects.equals(message, that.message) &&
        Objects.equals(id, that.id);
  }

  @Override
  public int hashCode() {
    return Objects.hash(message, id);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String message;

    private String id;

    public AlreadyExistsError build() {
      AlreadyExistsError result = new AlreadyExistsError();
      result.message = this.message;
      result.id = this.id;
      return result;
    }

    public Builder message(String message) {
      this.message = message;
      return this;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }
  }
}
