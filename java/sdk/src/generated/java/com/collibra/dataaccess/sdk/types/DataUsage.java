package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

@Generated
public class DataUsage {
  private String userId;

  private User user;

  private String dataObjectId;

  private DataObject dataObject;

  private String dataSourceId;

  private DataSource dataSource;

  private String accessControlId;

  private AccessControlResult accessControl;

  private String whoItemId;

  private String whoItemType;

  private AccessWhoItem whoItem;

  private String operation;

  private int hits;

  private Instant lastUsed;

  public DataUsage() {
  }

  public DataUsage(String userId, User user, String dataObjectId, DataObject dataObject,
      String dataSourceId, DataSource dataSource, String accessControlId,
      AccessControlResult accessControl, String whoItemId, String whoItemType,
      AccessWhoItem whoItem, String operation, int hits, Instant lastUsed) {
    this.userId = userId;
    this.user = user;
    this.dataObjectId = dataObjectId;
    this.dataObject = dataObject;
    this.dataSourceId = dataSourceId;
    this.dataSource = dataSource;
    this.accessControlId = accessControlId;
    this.accessControl = accessControl;
    this.whoItemId = whoItemId;
    this.whoItemType = whoItemType;
    this.whoItem = whoItem;
    this.operation = operation;
    this.hits = hits;
    this.lastUsed = lastUsed;
  }

  public String getUserId() {
    return userId;
  }

  public void setUserId(String userId) {
    this.userId = userId;
  }

  public User getUser() {
    return user;
  }

  public void setUser(User user) {
    this.user = user;
  }

  public String getDataObjectId() {
    return dataObjectId;
  }

  public void setDataObjectId(String dataObjectId) {
    this.dataObjectId = dataObjectId;
  }

  public DataObject getDataObject() {
    return dataObject;
  }

  public void setDataObject(DataObject dataObject) {
    this.dataObject = dataObject;
  }

  public String getDataSourceId() {
    return dataSourceId;
  }

  public void setDataSourceId(String dataSourceId) {
    this.dataSourceId = dataSourceId;
  }

  public DataSource getDataSource() {
    return dataSource;
  }

  public void setDataSource(DataSource dataSource) {
    this.dataSource = dataSource;
  }

  public String getAccessControlId() {
    return accessControlId;
  }

  public void setAccessControlId(String accessControlId) {
    this.accessControlId = accessControlId;
  }

  public AccessControlResult getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(AccessControlResult accessControl) {
    this.accessControl = accessControl;
  }

  public String getWhoItemId() {
    return whoItemId;
  }

  public void setWhoItemId(String whoItemId) {
    this.whoItemId = whoItemId;
  }

  public String getWhoItemType() {
    return whoItemType;
  }

  public void setWhoItemType(String whoItemType) {
    this.whoItemType = whoItemType;
  }

  public AccessWhoItem getWhoItem() {
    return whoItem;
  }

  public void setWhoItem(AccessWhoItem whoItem) {
    this.whoItem = whoItem;
  }

  public String getOperation() {
    return operation;
  }

  public void setOperation(String operation) {
    this.operation = operation;
  }

  public int getHits() {
    return hits;
  }

  public void setHits(int hits) {
    this.hits = hits;
  }

  public Instant getLastUsed() {
    return lastUsed;
  }

  public void setLastUsed(Instant lastUsed) {
    this.lastUsed = lastUsed;
  }

  @Override
  public String toString() {
    return "DataUsage{userId='" + userId + "', user='" + user + "', dataObjectId='" + dataObjectId + "', dataObject='" + dataObject + "', dataSourceId='" + dataSourceId + "', dataSource='" + dataSource + "', accessControlId='" + accessControlId + "', accessControl='" + accessControl + "', whoItemId='" + whoItemId + "', whoItemType='" + whoItemType + "', whoItem='" + whoItem + "', operation='" + operation + "', hits='" + hits + "', lastUsed='" + lastUsed + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataUsage that = (DataUsage) o;
    return Objects.equals(userId, that.userId) &&
        Objects.equals(user, that.user) &&
        Objects.equals(dataObjectId, that.dataObjectId) &&
        Objects.equals(dataObject, that.dataObject) &&
        Objects.equals(dataSourceId, that.dataSourceId) &&
        Objects.equals(dataSource, that.dataSource) &&
        Objects.equals(accessControlId, that.accessControlId) &&
        Objects.equals(accessControl, that.accessControl) &&
        Objects.equals(whoItemId, that.whoItemId) &&
        Objects.equals(whoItemType, that.whoItemType) &&
        Objects.equals(whoItem, that.whoItem) &&
        Objects.equals(operation, that.operation) &&
        hits == that.hits &&
        Objects.equals(lastUsed, that.lastUsed);
  }

  @Override
  public int hashCode() {
    return Objects.hash(userId, user, dataObjectId, dataObject, dataSourceId, dataSource, accessControlId, accessControl, whoItemId, whoItemType, whoItem, operation, hits, lastUsed);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String userId;

    private User user;

    private String dataObjectId;

    private DataObject dataObject;

    private String dataSourceId;

    private DataSource dataSource;

    private String accessControlId;

    private AccessControlResult accessControl;

    private String whoItemId;

    private String whoItemType;

    private AccessWhoItem whoItem;

    private String operation;

    private int hits;

    private Instant lastUsed;

    public DataUsage build() {
      DataUsage result = new DataUsage();
      result.userId = this.userId;
      result.user = this.user;
      result.dataObjectId = this.dataObjectId;
      result.dataObject = this.dataObject;
      result.dataSourceId = this.dataSourceId;
      result.dataSource = this.dataSource;
      result.accessControlId = this.accessControlId;
      result.accessControl = this.accessControl;
      result.whoItemId = this.whoItemId;
      result.whoItemType = this.whoItemType;
      result.whoItem = this.whoItem;
      result.operation = this.operation;
      result.hits = this.hits;
      result.lastUsed = this.lastUsed;
      return result;
    }

    public Builder userId(String userId) {
      this.userId = userId;
      return this;
    }

    public Builder user(User user) {
      this.user = user;
      return this;
    }

    public Builder dataObjectId(String dataObjectId) {
      this.dataObjectId = dataObjectId;
      return this;
    }

    public Builder dataObject(DataObject dataObject) {
      this.dataObject = dataObject;
      return this;
    }

    public Builder dataSourceId(String dataSourceId) {
      this.dataSourceId = dataSourceId;
      return this;
    }

    public Builder dataSource(DataSource dataSource) {
      this.dataSource = dataSource;
      return this;
    }

    public Builder accessControlId(String accessControlId) {
      this.accessControlId = accessControlId;
      return this;
    }

    public Builder accessControl(AccessControlResult accessControl) {
      this.accessControl = accessControl;
      return this;
    }

    public Builder whoItemId(String whoItemId) {
      this.whoItemId = whoItemId;
      return this;
    }

    public Builder whoItemType(String whoItemType) {
      this.whoItemType = whoItemType;
      return this;
    }

    public Builder whoItem(AccessWhoItem whoItem) {
      this.whoItem = whoItem;
      return this;
    }

    public Builder operation(String operation) {
      this.operation = operation;
      return this;
    }

    public Builder hits(int hits) {
      this.hits = hits;
      return this;
    }

    public Builder lastUsed(Instant lastUsed) {
      this.lastUsed = lastUsed;
      return this;
    }
  }
}
