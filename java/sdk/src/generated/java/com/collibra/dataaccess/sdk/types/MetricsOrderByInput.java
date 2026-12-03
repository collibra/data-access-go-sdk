package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class MetricsOrderByInput {
  private Sort hits;

  private Sort lastUsed;

  private Sort actionType;

  public MetricsOrderByInput() {
  }

  public MetricsOrderByInput(Sort hits, Sort lastUsed, Sort actionType) {
    this.hits = hits;
    this.lastUsed = lastUsed;
    this.actionType = actionType;
  }

  public Sort getHits() {
    return hits;
  }

  public void setHits(Sort hits) {
    this.hits = hits;
  }

  public Sort getLastUsed() {
    return lastUsed;
  }

  public void setLastUsed(Sort lastUsed) {
    this.lastUsed = lastUsed;
  }

  public Sort getActionType() {
    return actionType;
  }

  public void setActionType(Sort actionType) {
    this.actionType = actionType;
  }

  @Override
  public String toString() {
    return "MetricsOrderByInput{hits='" + hits + "', lastUsed='" + lastUsed + "', actionType='" + actionType + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    MetricsOrderByInput that = (MetricsOrderByInput) o;
    return Objects.equals(hits, that.hits) &&
        Objects.equals(lastUsed, that.lastUsed) &&
        Objects.equals(actionType, that.actionType);
  }

  @Override
  public int hashCode() {
    return Objects.hash(hits, lastUsed, actionType);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort hits;

    private Sort lastUsed;

    private Sort actionType;

    public MetricsOrderByInput build() {
      MetricsOrderByInput result = new MetricsOrderByInput();
      result.hits = this.hits;
      result.lastUsed = this.lastUsed;
      result.actionType = this.actionType;
      return result;
    }

    public Builder hits(Sort hits) {
      this.hits = hits;
      return this;
    }

    public Builder lastUsed(Sort lastUsed) {
      this.lastUsed = lastUsed;
      return this;
    }

    public Builder actionType(Sort actionType) {
      this.actionType = actionType;
      return this;
    }
  }
}
