package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class EdgeConnectorMetadata implements EdgeConnectorMetadataResult {
  private List<String> supportedSyncMethods;

  private Object parameterDefinition;

  public EdgeConnectorMetadata() {
  }

  public EdgeConnectorMetadata(List<String> supportedSyncMethods, Object parameterDefinition) {
    this.supportedSyncMethods = supportedSyncMethods;
    this.parameterDefinition = parameterDefinition;
  }

  public List<String> getSupportedSyncMethods() {
    return supportedSyncMethods;
  }

  public void setSupportedSyncMethods(List<String> supportedSyncMethods) {
    this.supportedSyncMethods = supportedSyncMethods;
  }

  public Object getParameterDefinition() {
    return parameterDefinition;
  }

  public void setParameterDefinition(Object parameterDefinition) {
    this.parameterDefinition = parameterDefinition;
  }

  @Override
  public String toString() {
    return "EdgeConnectorMetadata{supportedSyncMethods='" + supportedSyncMethods + "', parameterDefinition='" + parameterDefinition + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    EdgeConnectorMetadata that = (EdgeConnectorMetadata) o;
    return Objects.equals(supportedSyncMethods, that.supportedSyncMethods) &&
        Objects.equals(parameterDefinition, that.parameterDefinition);
  }

  @Override
  public int hashCode() {
    return Objects.hash(supportedSyncMethods, parameterDefinition);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<String> supportedSyncMethods;

    private Object parameterDefinition;

    public EdgeConnectorMetadata build() {
      EdgeConnectorMetadata result = new EdgeConnectorMetadata();
      result.supportedSyncMethods = this.supportedSyncMethods;
      result.parameterDefinition = this.parameterDefinition;
      return result;
    }

    public Builder supportedSyncMethods(List<String> supportedSyncMethods) {
      this.supportedSyncMethods = supportedSyncMethods;
      return this;
    }

    public Builder parameterDefinition(Object parameterDefinition) {
      this.parameterDefinition = parameterDefinition;
      return this;
    }
  }
}
