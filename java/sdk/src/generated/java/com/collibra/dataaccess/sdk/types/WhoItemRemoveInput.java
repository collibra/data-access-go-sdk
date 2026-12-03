package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object to identify a WHO item to remove from an access control. Only one of `user`, `accessControl`, `dataSource` or `recipient` should be filled in.
 */
@Generated
public class WhoItemRemoveInput {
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
   * Defines if the WHO item is a grant or promise.
   */
  private AccessWhoItemType type;

  public WhoItemRemoveInput() {
  }

  public WhoItemRemoveInput(String user, String accessControl, String dataSource, String recipient,
      AccessWhoItemType type) {
    this.user = user;
    this.accessControl = accessControl;
    this.dataSource = dataSource;
    this.recipient = recipient;
    this.type = type;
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
   * Defines if the WHO item is a grant or promise.
   */
  public AccessWhoItemType getType() {
    return type;
  }

  public void setType(AccessWhoItemType type) {
    this.type = type;
  }

  @Override
  public String toString() {
    return "WhoItemRemoveInput{user='" + user + "', accessControl='" + accessControl + "', dataSource='" + dataSource + "', recipient='" + recipient + "', type='" + type + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    WhoItemRemoveInput that = (WhoItemRemoveInput) o;
    return Objects.equals(user, that.user) &&
        Objects.equals(accessControl, that.accessControl) &&
        Objects.equals(dataSource, that.dataSource) &&
        Objects.equals(recipient, that.recipient) &&
        Objects.equals(type, that.type);
  }

  @Override
  public int hashCode() {
    return Objects.hash(user, accessControl, dataSource, recipient, type);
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
     * Defines if the WHO item is a grant or promise.
     */
    private AccessWhoItemType type;

    public WhoItemRemoveInput build() {
      WhoItemRemoveInput result = new WhoItemRemoveInput();
      result.user = this.user;
      result.accessControl = this.accessControl;
      result.dataSource = this.dataSource;
      result.recipient = this.recipient;
      result.type = this.type;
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
     * Defines if the WHO item is a grant or promise.
     */
    public Builder type(AccessWhoItemType type) {
      this.type = type;
      return this;
    }
  }
}
