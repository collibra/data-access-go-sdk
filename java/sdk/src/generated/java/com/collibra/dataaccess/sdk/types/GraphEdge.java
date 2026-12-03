package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class GraphEdge {
  private String source;

  private String target;

  private EdgeProps edgeProperties;

  public GraphEdge() {
  }

  public GraphEdge(String source, String target, EdgeProps edgeProperties) {
    this.source = source;
    this.target = target;
    this.edgeProperties = edgeProperties;
  }

  public String getSource() {
    return source;
  }

  public void setSource(String source) {
    this.source = source;
  }

  public String getTarget() {
    return target;
  }

  public void setTarget(String target) {
    this.target = target;
  }

  public EdgeProps getEdgeProperties() {
    return edgeProperties;
  }

  public void setEdgeProperties(EdgeProps edgeProperties) {
    this.edgeProperties = edgeProperties;
  }

  @Override
  public String toString() {
    return "GraphEdge{source='" + source + "', target='" + target + "', edgeProperties='" + edgeProperties + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    GraphEdge that = (GraphEdge) o;
    return Objects.equals(source, that.source) &&
        Objects.equals(target, that.target) &&
        Objects.equals(edgeProperties, that.edgeProperties);
  }

  @Override
  public int hashCode() {
    return Objects.hash(source, target, edgeProperties);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String source;

    private String target;

    private EdgeProps edgeProperties;

    public GraphEdge build() {
      GraphEdge result = new GraphEdge();
      result.source = this.source;
      result.target = this.target;
      result.edgeProperties = this.edgeProperties;
      return result;
    }

    public Builder source(String source) {
      this.source = source;
      return this;
    }

    public Builder target(String target) {
      this.target = target;
      return this;
    }

    public Builder edgeProperties(EdgeProps edgeProperties) {
      this.edgeProperties = edgeProperties;
      return this;
    }
  }
}
