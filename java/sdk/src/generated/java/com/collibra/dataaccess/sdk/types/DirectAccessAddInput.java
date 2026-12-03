package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class DirectAccessAddInput {
  private List<String> users;

  private List<AccessControlWhatInputDO> dataObjects;

  private Boolean overridePermissions;

  public DirectAccessAddInput() {
  }

  public DirectAccessAddInput(List<String> users, List<AccessControlWhatInputDO> dataObjects,
      Boolean overridePermissions) {
    this.users = users;
    this.dataObjects = dataObjects;
    this.overridePermissions = overridePermissions;
  }

  public List<String> getUsers() {
    return users;
  }

  public void setUsers(List<String> users) {
    this.users = users;
  }

  public List<AccessControlWhatInputDO> getDataObjects() {
    return dataObjects;
  }

  public void setDataObjects(List<AccessControlWhatInputDO> dataObjects) {
    this.dataObjects = dataObjects;
  }

  public Boolean getOverridePermissions() {
    return overridePermissions;
  }

  public void setOverridePermissions(Boolean overridePermissions) {
    this.overridePermissions = overridePermissions;
  }

  @Override
  public String toString() {
    return "DirectAccessAddInput{users='" + users + "', dataObjects='" + dataObjects + "', overridePermissions='" + overridePermissions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DirectAccessAddInput that = (DirectAccessAddInput) o;
    return Objects.equals(users, that.users) &&
        Objects.equals(dataObjects, that.dataObjects) &&
        Objects.equals(overridePermissions, that.overridePermissions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(users, dataObjects, overridePermissions);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<String> users;

    private List<AccessControlWhatInputDO> dataObjects;

    private Boolean overridePermissions;

    public DirectAccessAddInput build() {
      DirectAccessAddInput result = new DirectAccessAddInput();
      result.users = this.users;
      result.dataObjects = this.dataObjects;
      result.overridePermissions = this.overridePermissions;
      return result;
    }

    public Builder users(List<String> users) {
      this.users = users;
      return this;
    }

    public Builder dataObjects(List<AccessControlWhatInputDO> dataObjects) {
      this.dataObjects = dataObjects;
      return this;
    }

    public Builder overridePermissions(Boolean overridePermissions) {
      this.overridePermissions = overridePermissions;
      return this;
    }
  }
}
