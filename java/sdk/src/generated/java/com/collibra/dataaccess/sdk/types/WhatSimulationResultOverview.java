package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class WhatSimulationResultOverview {
  private int dataObjectsUnchanged;

  private int dataObjectsAdded;

  private int dataObjectsRemoved;

  public WhatSimulationResultOverview() {
  }

  public WhatSimulationResultOverview(int dataObjectsUnchanged, int dataObjectsAdded,
      int dataObjectsRemoved) {
    this.dataObjectsUnchanged = dataObjectsUnchanged;
    this.dataObjectsAdded = dataObjectsAdded;
    this.dataObjectsRemoved = dataObjectsRemoved;
  }

  public int getDataObjectsUnchanged() {
    return dataObjectsUnchanged;
  }

  public void setDataObjectsUnchanged(int dataObjectsUnchanged) {
    this.dataObjectsUnchanged = dataObjectsUnchanged;
  }

  public int getDataObjectsAdded() {
    return dataObjectsAdded;
  }

  public void setDataObjectsAdded(int dataObjectsAdded) {
    this.dataObjectsAdded = dataObjectsAdded;
  }

  public int getDataObjectsRemoved() {
    return dataObjectsRemoved;
  }

  public void setDataObjectsRemoved(int dataObjectsRemoved) {
    this.dataObjectsRemoved = dataObjectsRemoved;
  }

  @Override
  public String toString() {
    return "WhatSimulationResultOverview{dataObjectsUnchanged='" + dataObjectsUnchanged + "', dataObjectsAdded='" + dataObjectsAdded + "', dataObjectsRemoved='" + dataObjectsRemoved + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    WhatSimulationResultOverview that = (WhatSimulationResultOverview) o;
    return dataObjectsUnchanged == that.dataObjectsUnchanged &&
        dataObjectsAdded == that.dataObjectsAdded &&
        dataObjectsRemoved == that.dataObjectsRemoved;
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataObjectsUnchanged, dataObjectsAdded, dataObjectsRemoved);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private int dataObjectsUnchanged;

    private int dataObjectsAdded;

    private int dataObjectsRemoved;

    public WhatSimulationResultOverview build() {
      WhatSimulationResultOverview result = new WhatSimulationResultOverview();
      result.dataObjectsUnchanged = this.dataObjectsUnchanged;
      result.dataObjectsAdded = this.dataObjectsAdded;
      result.dataObjectsRemoved = this.dataObjectsRemoved;
      return result;
    }

    public Builder dataObjectsUnchanged(int dataObjectsUnchanged) {
      this.dataObjectsUnchanged = dataObjectsUnchanged;
      return this;
    }

    public Builder dataObjectsAdded(int dataObjectsAdded) {
      this.dataObjectsAdded = dataObjectsAdded;
      return this;
    }

    public Builder dataObjectsRemoved(int dataObjectsRemoved) {
      this.dataObjectsRemoved = dataObjectsRemoved;
      return this;
    }
  }
}
