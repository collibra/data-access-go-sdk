package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class DirectAccessRemoveInput {
  private List<String> users;

  private List<String> dataObjects;

  public DirectAccessRemoveInput() {
  }

  public DirectAccessRemoveInput(List<String> users, List<String> dataObjects) {
    this.users = users;
    this.dataObjects = dataObjects;
  }

  public List<String> getUsers() {
    return users;
  }

  public void setUsers(List<String> users) {
    this.users = users;
  }

  public List<String> getDataObjects() {
    return dataObjects;
  }

  public void setDataObjects(List<String> dataObjects) {
    this.dataObjects = dataObjects;
  }

  @Override
  public String toString() {
    return "DirectAccessRemoveInput{users='" + users + "', dataObjects='" + dataObjects + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DirectAccessRemoveInput that = (DirectAccessRemoveInput) o;
    return Objects.equals(users, that.users) &&
        Objects.equals(dataObjects, that.dataObjects);
  }

  @Override
  public int hashCode() {
    return Objects.hash(users, dataObjects);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<String> users;

    private List<String> dataObjects;

    public DirectAccessRemoveInput build() {
      DirectAccessRemoveInput result = new DirectAccessRemoveInput();
      result.users = this.users;
      result.dataObjects = this.dataObjects;
      return result;
    }

    public Builder users(List<String> users) {
      this.users = users;
      return this;
    }

    public Builder dataObjects(List<String> dataObjects) {
      this.dataObjects = dataObjects;
      return this;
    }
  }
}
