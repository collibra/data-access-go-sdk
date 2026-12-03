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
public class EdgeConnectionResponse implements EdgeConnectionResult {
  private List<EdgeConnection> connections;

  public EdgeConnectionResponse() {
  }

  public EdgeConnectionResponse(List<EdgeConnection> connections) {
    this.connections = connections;
  }

  public List<EdgeConnection> getConnections() {
    return connections;
  }

  public void setConnections(List<EdgeConnection> connections) {
    this.connections = connections;
  }

  @Override
  public String toString() {
    return "EdgeConnectionResponse{connections='" + connections + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    EdgeConnectionResponse that = (EdgeConnectionResponse) o;
    return Objects.equals(connections, that.connections);
  }

  @Override
  public int hashCode() {
    return Objects.hash(connections);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<EdgeConnection> connections;

    public EdgeConnectionResponse build() {
      EdgeConnectionResponse result = new EdgeConnectionResponse();
      result.connections = this.connections;
      return result;
    }

    public Builder connections(List<EdgeConnection> connections) {
      this.connections = connections;
      return this;
    }
  }
}
