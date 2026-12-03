package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessGraph implements AccessGraphResult {
  private Instant expiresAt;

  private Graph graph;

  public AccessGraph() {
  }

  public AccessGraph(Instant expiresAt, Graph graph) {
    this.expiresAt = expiresAt;
    this.graph = graph;
  }

  public Instant getExpiresAt() {
    return expiresAt;
  }

  public void setExpiresAt(Instant expiresAt) {
    this.expiresAt = expiresAt;
  }

  public Graph getGraph() {
    return graph;
  }

  public void setGraph(Graph graph) {
    this.graph = graph;
  }

  @Override
  public String toString() {
    return "AccessGraph{expiresAt='" + expiresAt + "', graph='" + graph + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessGraph that = (AccessGraph) o;
    return Objects.equals(expiresAt, that.expiresAt) &&
        Objects.equals(graph, that.graph);
  }

  @Override
  public int hashCode() {
    return Objects.hash(expiresAt, graph);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Instant expiresAt;

    private Graph graph;

    public AccessGraph build() {
      AccessGraph result = new AccessGraph();
      result.expiresAt = this.expiresAt;
      result.graph = this.graph;
      return result;
    }

    public Builder expiresAt(Instant expiresAt) {
      this.expiresAt = expiresAt;
      return this;
    }

    public Builder graph(Graph graph) {
      this.graph = graph;
      return this;
    }
  }
}
