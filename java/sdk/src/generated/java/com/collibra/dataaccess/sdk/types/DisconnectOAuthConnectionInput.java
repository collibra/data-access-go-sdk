package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class DisconnectOAuthConnectionInput {
  private String dataSourceId;

  public DisconnectOAuthConnectionInput() {
  }

  public DisconnectOAuthConnectionInput(String dataSourceId) {
    this.dataSourceId = dataSourceId;
  }

  public String getDataSourceId() {
    return dataSourceId;
  }

  public void setDataSourceId(String dataSourceId) {
    this.dataSourceId = dataSourceId;
  }

  @Override
  public String toString() {
    return "DisconnectOAuthConnectionInput{dataSourceId='" + dataSourceId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DisconnectOAuthConnectionInput that = (DisconnectOAuthConnectionInput) o;
    return Objects.equals(dataSourceId, that.dataSourceId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSourceId);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String dataSourceId;

    public DisconnectOAuthConnectionInput build() {
      DisconnectOAuthConnectionInput result = new DisconnectOAuthConnectionInput();
      result.dataSourceId = this.dataSourceId;
      return result;
    }

    public Builder dataSourceId(String dataSourceId) {
      this.dataSourceId = dataSourceId;
      return this;
    }
  }
}
