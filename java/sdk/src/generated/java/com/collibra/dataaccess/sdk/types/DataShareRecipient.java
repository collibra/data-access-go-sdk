package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class DataShareRecipient implements AccessWhoItemItem {
  private String id;

  public DataShareRecipient() {
  }

  public DataShareRecipient(String id) {
    this.id = id;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  @Override
  public String toString() {
    return "DataShareRecipient{id='" + id + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataShareRecipient that = (DataShareRecipient) o;
    return Objects.equals(id, that.id);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String id;

    public DataShareRecipient build() {
      DataShareRecipient result = new DataShareRecipient();
      result.id = this.id;
      return result;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }
  }
}
