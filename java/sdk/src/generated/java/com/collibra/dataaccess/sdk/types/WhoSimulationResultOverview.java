package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class WhoSimulationResultOverview {
  private int usersUnchanged;

  private int usersAdded;

  private int usersRemoved;

  public WhoSimulationResultOverview() {
  }

  public WhoSimulationResultOverview(int usersUnchanged, int usersAdded, int usersRemoved) {
    this.usersUnchanged = usersUnchanged;
    this.usersAdded = usersAdded;
    this.usersRemoved = usersRemoved;
  }

  public int getUsersUnchanged() {
    return usersUnchanged;
  }

  public void setUsersUnchanged(int usersUnchanged) {
    this.usersUnchanged = usersUnchanged;
  }

  public int getUsersAdded() {
    return usersAdded;
  }

  public void setUsersAdded(int usersAdded) {
    this.usersAdded = usersAdded;
  }

  public int getUsersRemoved() {
    return usersRemoved;
  }

  public void setUsersRemoved(int usersRemoved) {
    this.usersRemoved = usersRemoved;
  }

  @Override
  public String toString() {
    return "WhoSimulationResultOverview{usersUnchanged='" + usersUnchanged + "', usersAdded='" + usersAdded + "', usersRemoved='" + usersRemoved + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    WhoSimulationResultOverview that = (WhoSimulationResultOverview) o;
    return usersUnchanged == that.usersUnchanged &&
        usersAdded == that.usersAdded &&
        usersRemoved == that.usersRemoved;
  }

  @Override
  public int hashCode() {
    return Objects.hash(usersUnchanged, usersAdded, usersRemoved);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private int usersUnchanged;

    private int usersAdded;

    private int usersRemoved;

    public WhoSimulationResultOverview build() {
      WhoSimulationResultOverview result = new WhoSimulationResultOverview();
      result.usersUnchanged = this.usersUnchanged;
      result.usersAdded = this.usersAdded;
      result.usersRemoved = this.usersRemoved;
      return result;
    }

    public Builder usersUnchanged(int usersUnchanged) {
      this.usersUnchanged = usersUnchanged;
      return this;
    }

    public Builder usersAdded(int usersAdded) {
      this.usersAdded = usersAdded;
      return this;
    }

    public Builder usersRemoved(int usersRemoved) {
      this.usersRemoved = usersRemoved;
      return this;
    }
  }
}
