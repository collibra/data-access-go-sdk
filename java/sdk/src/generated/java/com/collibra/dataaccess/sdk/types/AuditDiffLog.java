package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Represents a single audit log item.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AuditDiffLog implements AuditDiffLogResult {
  /**
   * The unique identifier of the change.
   */
  private String revisionId;

  /**
   * The time at which the change happened.
   */
  private Instant timestamp;

  /**
   * The main action that happened (create, update, delete).
   */
  private ObjectAction action;

  /**
   * The (optional) ID of the user that triggered the change.
   */
  private String userId;

  /**
   * The (optional) user that triggered the change.
   */
  private UserResult user;

  private UserRevision userLastRevision;

  /**
   * General meta data about the change
   */
  private AuditRequestMetadata metadata;

  /**
   * The actual change details.
   */
  private List<AuditDiffCollectionItem> items;

  public AuditDiffLog() {
  }

  public AuditDiffLog(String revisionId, Instant timestamp, ObjectAction action, String userId,
      UserResult user, UserRevision userLastRevision, AuditRequestMetadata metadata,
      List<AuditDiffCollectionItem> items) {
    this.revisionId = revisionId;
    this.timestamp = timestamp;
    this.action = action;
    this.userId = userId;
    this.user = user;
    this.userLastRevision = userLastRevision;
    this.metadata = metadata;
    this.items = items;
  }

  /**
   * The unique identifier of the change.
   */
  public String getRevisionId() {
    return revisionId;
  }

  public void setRevisionId(String revisionId) {
    this.revisionId = revisionId;
  }

  /**
   * The time at which the change happened.
   */
  public Instant getTimestamp() {
    return timestamp;
  }

  public void setTimestamp(Instant timestamp) {
    this.timestamp = timestamp;
  }

  /**
   * The main action that happened (create, update, delete).
   */
  public ObjectAction getAction() {
    return action;
  }

  public void setAction(ObjectAction action) {
    this.action = action;
  }

  /**
   * The (optional) ID of the user that triggered the change.
   */
  public String getUserId() {
    return userId;
  }

  public void setUserId(String userId) {
    this.userId = userId;
  }

  /**
   * The (optional) user that triggered the change.
   */
  public UserResult getUser() {
    return user;
  }

  public void setUser(UserResult user) {
    this.user = user;
  }

  public UserRevision getUserLastRevision() {
    return userLastRevision;
  }

  public void setUserLastRevision(UserRevision userLastRevision) {
    this.userLastRevision = userLastRevision;
  }

  /**
   * General meta data about the change
   */
  public AuditRequestMetadata getMetadata() {
    return metadata;
  }

  public void setMetadata(AuditRequestMetadata metadata) {
    this.metadata = metadata;
  }

  /**
   * The actual change details.
   */
  public List<AuditDiffCollectionItem> getItems() {
    return items;
  }

  public void setItems(List<AuditDiffCollectionItem> items) {
    this.items = items;
  }

  @Override
  public String toString() {
    return "AuditDiffLog{revisionId='" + revisionId + "', timestamp='" + timestamp + "', action='" + action + "', userId='" + userId + "', user='" + user + "', userLastRevision='" + userLastRevision + "', metadata='" + metadata + "', items='" + items + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AuditDiffLog that = (AuditDiffLog) o;
    return Objects.equals(revisionId, that.revisionId) &&
        Objects.equals(timestamp, that.timestamp) &&
        Objects.equals(action, that.action) &&
        Objects.equals(userId, that.userId) &&
        Objects.equals(user, that.user) &&
        Objects.equals(userLastRevision, that.userLastRevision) &&
        Objects.equals(metadata, that.metadata) &&
        Objects.equals(items, that.items);
  }

  @Override
  public int hashCode() {
    return Objects.hash(revisionId, timestamp, action, userId, user, userLastRevision, metadata, items);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The unique identifier of the change.
     */
    private String revisionId;

    /**
     * The time at which the change happened.
     */
    private Instant timestamp;

    /**
     * The main action that happened (create, update, delete).
     */
    private ObjectAction action;

    /**
     * The (optional) ID of the user that triggered the change.
     */
    private String userId;

    /**
     * The (optional) user that triggered the change.
     */
    private UserResult user;

    private UserRevision userLastRevision;

    /**
     * General meta data about the change
     */
    private AuditRequestMetadata metadata;

    /**
     * The actual change details.
     */
    private List<AuditDiffCollectionItem> items;

    public AuditDiffLog build() {
      AuditDiffLog result = new AuditDiffLog();
      result.revisionId = this.revisionId;
      result.timestamp = this.timestamp;
      result.action = this.action;
      result.userId = this.userId;
      result.user = this.user;
      result.userLastRevision = this.userLastRevision;
      result.metadata = this.metadata;
      result.items = this.items;
      return result;
    }

    /**
     * The unique identifier of the change.
     */
    public Builder revisionId(String revisionId) {
      this.revisionId = revisionId;
      return this;
    }

    /**
     * The time at which the change happened.
     */
    public Builder timestamp(Instant timestamp) {
      this.timestamp = timestamp;
      return this;
    }

    /**
     * The main action that happened (create, update, delete).
     */
    public Builder action(ObjectAction action) {
      this.action = action;
      return this;
    }

    /**
     * The (optional) ID of the user that triggered the change.
     */
    public Builder userId(String userId) {
      this.userId = userId;
      return this;
    }

    /**
     * The (optional) user that triggered the change.
     */
    public Builder user(UserResult user) {
      this.user = user;
      return this;
    }

    public Builder userLastRevision(UserRevision userLastRevision) {
      this.userLastRevision = userLastRevision;
      return this;
    }

    /**
     * General meta data about the change
     */
    public Builder metadata(AuditRequestMetadata metadata) {
      this.metadata = metadata;
      return this;
    }

    /**
     * The actual change details.
     */
    public Builder items(List<AuditDiffCollectionItem> items) {
      this.items = items;
      return this;
    }
  }
}
