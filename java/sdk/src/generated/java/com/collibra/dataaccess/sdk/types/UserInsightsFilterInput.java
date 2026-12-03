package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class UserInsightsFilterInput {
  private String dataSourceId;

  private String search;

  private GlobalPermission permission;

  private String userId;

  private UserType userType;

  public UserInsightsFilterInput() {
  }

  public UserInsightsFilterInput(String dataSourceId, String search, GlobalPermission permission,
      String userId, UserType userType) {
    this.dataSourceId = dataSourceId;
    this.search = search;
    this.permission = permission;
    this.userId = userId;
    this.userType = userType;
  }

  public String getDataSourceId() {
    return dataSourceId;
  }

  public void setDataSourceId(String dataSourceId) {
    this.dataSourceId = dataSourceId;
  }

  public String getSearch() {
    return search;
  }

  public void setSearch(String search) {
    this.search = search;
  }

  public GlobalPermission getPermission() {
    return permission;
  }

  public void setPermission(GlobalPermission permission) {
    this.permission = permission;
  }

  public String getUserId() {
    return userId;
  }

  public void setUserId(String userId) {
    this.userId = userId;
  }

  public UserType getUserType() {
    return userType;
  }

  public void setUserType(UserType userType) {
    this.userType = userType;
  }

  @Override
  public String toString() {
    return "UserInsightsFilterInput{dataSourceId='" + dataSourceId + "', search='" + search + "', permission='" + permission + "', userId='" + userId + "', userType='" + userType + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UserInsightsFilterInput that = (UserInsightsFilterInput) o;
    return Objects.equals(dataSourceId, that.dataSourceId) &&
        Objects.equals(search, that.search) &&
        Objects.equals(permission, that.permission) &&
        Objects.equals(userId, that.userId) &&
        Objects.equals(userType, that.userType);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSourceId, search, permission, userId, userType);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String dataSourceId;

    private String search;

    private GlobalPermission permission;

    private String userId;

    private UserType userType;

    public UserInsightsFilterInput build() {
      UserInsightsFilterInput result = new UserInsightsFilterInput();
      result.dataSourceId = this.dataSourceId;
      result.search = this.search;
      result.permission = this.permission;
      result.userId = this.userId;
      result.userType = this.userType;
      return result;
    }

    public Builder dataSourceId(String dataSourceId) {
      this.dataSourceId = dataSourceId;
      return this;
    }

    public Builder search(String search) {
      this.search = search;
      return this;
    }

    public Builder permission(GlobalPermission permission) {
      this.permission = permission;
      return this;
    }

    public Builder userId(String userId) {
      this.userId = userId;
      return this;
    }

    public Builder userType(UserType userType) {
      this.userType = userType;
      return this;
    }
  }
}
