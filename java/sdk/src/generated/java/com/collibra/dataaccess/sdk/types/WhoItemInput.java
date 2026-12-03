package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Long;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * Input object to represent a WHO item for the access control. Only one of `user`, `accessControl`, `dataSource` or `recipient` should be filled in, depending on the type of the WHO item.
 */
@Generated
public class WhoItemInput {
  /**
   * The ID of the user for the WHO item.
   */
  private String user;

  /**
   * The ID of the access control for the WHO item.
   */
  private String accessControl;

  /**
   * The ID of the data source for the WHO item (for shares).
   */
  private String dataSource;

  /**
   * The identifier of the recipient account (for shares).
   */
  private String recipient;

  /**
   * The time at which this WHO item will expire.
   */
  private Instant expiresAt;

  /**
   * Defines if the users that are matched by this ABAC rule will get the access granted directly or as a promise (pre-approval).
   */
  private AccessWhoItemType type;

  /**
   * In case `type=whoPromise`, this indicates for how long the promise will provide access when requested.
   */
  private Long promiseDuration;

  public WhoItemInput() {
  }

  public WhoItemInput(String user, String accessControl, String dataSource, String recipient,
      Instant expiresAt, AccessWhoItemType type, Long promiseDuration) {
    this.user = user;
    this.accessControl = accessControl;
    this.dataSource = dataSource;
    this.recipient = recipient;
    this.expiresAt = expiresAt;
    this.type = type;
    this.promiseDuration = promiseDuration;
  }

  /**
   * The ID of the user for the WHO item.
   */
  public String getUser() {
    return user;
  }

  public void setUser(String user) {
    this.user = user;
  }

  /**
   * The ID of the access control for the WHO item.
   */
  public String getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(String accessControl) {
    this.accessControl = accessControl;
  }

  /**
   * The ID of the data source for the WHO item (for shares).
   */
  public String getDataSource() {
    return dataSource;
  }

  public void setDataSource(String dataSource) {
    this.dataSource = dataSource;
  }

  /**
   * The identifier of the recipient account (for shares).
   */
  public String getRecipient() {
    return recipient;
  }

  public void setRecipient(String recipient) {
    this.recipient = recipient;
  }

  /**
   * The time at which this WHO item will expire.
   */
  public Instant getExpiresAt() {
    return expiresAt;
  }

  public void setExpiresAt(Instant expiresAt) {
    this.expiresAt = expiresAt;
  }

  /**
   * Defines if the users that are matched by this ABAC rule will get the access granted directly or as a promise (pre-approval).
   */
  public AccessWhoItemType getType() {
    return type;
  }

  public void setType(AccessWhoItemType type) {
    this.type = type;
  }

  /**
   * In case `type=whoPromise`, this indicates for how long the promise will provide access when requested.
   */
  public Long getPromiseDuration() {
    return promiseDuration;
  }

  public void setPromiseDuration(Long promiseDuration) {
    this.promiseDuration = promiseDuration;
  }

  @Override
  public String toString() {
    return "WhoItemInput{user='" + user + "', accessControl='" + accessControl + "', dataSource='" + dataSource + "', recipient='" + recipient + "', expiresAt='" + expiresAt + "', type='" + type + "', promiseDuration='" + promiseDuration + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    WhoItemInput that = (WhoItemInput) o;
    return Objects.equals(user, that.user) &&
        Objects.equals(accessControl, that.accessControl) &&
        Objects.equals(dataSource, that.dataSource) &&
        Objects.equals(recipient, that.recipient) &&
        Objects.equals(expiresAt, that.expiresAt) &&
        Objects.equals(type, that.type) &&
        Objects.equals(promiseDuration, that.promiseDuration);
  }

  @Override
  public int hashCode() {
    return Objects.hash(user, accessControl, dataSource, recipient, expiresAt, type, promiseDuration);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the user for the WHO item.
     */
    private String user;

    /**
     * The ID of the access control for the WHO item.
     */
    private String accessControl;

    /**
     * The ID of the data source for the WHO item (for shares).
     */
    private String dataSource;

    /**
     * The identifier of the recipient account (for shares).
     */
    private String recipient;

    /**
     * The time at which this WHO item will expire.
     */
    private Instant expiresAt;

    /**
     * Defines if the users that are matched by this ABAC rule will get the access granted directly or as a promise (pre-approval).
     */
    private AccessWhoItemType type;

    /**
     * In case `type=whoPromise`, this indicates for how long the promise will provide access when requested.
     */
    private Long promiseDuration;

    public WhoItemInput build() {
      WhoItemInput result = new WhoItemInput();
      result.user = this.user;
      result.accessControl = this.accessControl;
      result.dataSource = this.dataSource;
      result.recipient = this.recipient;
      result.expiresAt = this.expiresAt;
      result.type = this.type;
      result.promiseDuration = this.promiseDuration;
      return result;
    }

    /**
     * The ID of the user for the WHO item.
     */
    public Builder user(String user) {
      this.user = user;
      return this;
    }

    /**
     * The ID of the access control for the WHO item.
     */
    public Builder accessControl(String accessControl) {
      this.accessControl = accessControl;
      return this;
    }

    /**
     * The ID of the data source for the WHO item (for shares).
     */
    public Builder dataSource(String dataSource) {
      this.dataSource = dataSource;
      return this;
    }

    /**
     * The identifier of the recipient account (for shares).
     */
    public Builder recipient(String recipient) {
      this.recipient = recipient;
      return this;
    }

    /**
     * The time at which this WHO item will expire.
     */
    public Builder expiresAt(Instant expiresAt) {
      this.expiresAt = expiresAt;
      return this;
    }

    /**
     * Defines if the users that are matched by this ABAC rule will get the access granted directly or as a promise (pre-approval).
     */
    public Builder type(AccessWhoItemType type) {
      this.type = type;
      return this;
    }

    /**
     * In case `type=whoPromise`, this indicates for how long the promise will provide access when requested.
     */
    public Builder promiseDuration(Long promiseDuration) {
      this.promiseDuration = promiseDuration;
      return this;
    }
  }
}
