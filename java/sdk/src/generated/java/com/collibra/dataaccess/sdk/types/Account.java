package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * Represents an account (in a single data source) of a user.
 */
@Generated
public class Account {
  /**
   * The unique identifier of the account.
   */
  private String id;

  /**
   * The account name.
   */
  private String accountName;

  /**
   * The display name.
   */
  private String name;

  /**
   * The email address.
   */
  private String email;

  /**
   * The time this account was first created.
   */
  private Instant createdAt;

  /**
   * The time this account was last modified.
   */
  private Instant modifiedAt;

  /**
   * Indicates if this account is deleted or not.
   */
  private boolean deleted;

  /**
   * List the tags of the account.
   */
  private TagConnectionResult tags;

  /**
   * The user with which this account is associated.
   */
  private User user;

  /**
   * The data source with which this account is associated.
   */
  private DataSource dataSource;

  public Account() {
  }

  public Account(String id, String accountName, String name, String email, Instant createdAt,
      Instant modifiedAt, boolean deleted, TagConnectionResult tags, User user,
      DataSource dataSource) {
    this.id = id;
    this.accountName = accountName;
    this.name = name;
    this.email = email;
    this.createdAt = createdAt;
    this.modifiedAt = modifiedAt;
    this.deleted = deleted;
    this.tags = tags;
    this.user = user;
    this.dataSource = dataSource;
  }

  /**
   * The unique identifier of the account.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * The account name.
   */
  public String getAccountName() {
    return accountName;
  }

  public void setAccountName(String accountName) {
    this.accountName = accountName;
  }

  /**
   * The display name.
   */
  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  /**
   * The email address.
   */
  public String getEmail() {
    return email;
  }

  public void setEmail(String email) {
    this.email = email;
  }

  /**
   * The time this account was first created.
   */
  public Instant getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Instant createdAt) {
    this.createdAt = createdAt;
  }

  /**
   * The time this account was last modified.
   */
  public Instant getModifiedAt() {
    return modifiedAt;
  }

  public void setModifiedAt(Instant modifiedAt) {
    this.modifiedAt = modifiedAt;
  }

  /**
   * Indicates if this account is deleted or not.
   */
  public boolean getDeleted() {
    return deleted;
  }

  public void setDeleted(boolean deleted) {
    this.deleted = deleted;
  }

  /**
   * List the tags of the account.
   */
  public TagConnectionResult getTags() {
    return tags;
  }

  public void setTags(TagConnectionResult tags) {
    this.tags = tags;
  }

  /**
   * The user with which this account is associated.
   */
  public User getUser() {
    return user;
  }

  public void setUser(User user) {
    this.user = user;
  }

  /**
   * The data source with which this account is associated.
   */
  public DataSource getDataSource() {
    return dataSource;
  }

  public void setDataSource(DataSource dataSource) {
    this.dataSource = dataSource;
  }

  @Override
  public String toString() {
    return "Account{id='" + id + "', accountName='" + accountName + "', name='" + name + "', email='" + email + "', createdAt='" + createdAt + "', modifiedAt='" + modifiedAt + "', deleted='" + deleted + "', tags='" + tags + "', user='" + user + "', dataSource='" + dataSource + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    Account that = (Account) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(accountName, that.accountName) &&
        Objects.equals(name, that.name) &&
        Objects.equals(email, that.email) &&
        Objects.equals(createdAt, that.createdAt) &&
        Objects.equals(modifiedAt, that.modifiedAt) &&
        deleted == that.deleted &&
        Objects.equals(tags, that.tags) &&
        Objects.equals(user, that.user) &&
        Objects.equals(dataSource, that.dataSource);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, accountName, name, email, createdAt, modifiedAt, deleted, tags, user, dataSource);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The unique identifier of the account.
     */
    private String id;

    /**
     * The account name.
     */
    private String accountName;

    /**
     * The display name.
     */
    private String name;

    /**
     * The email address.
     */
    private String email;

    /**
     * The time this account was first created.
     */
    private Instant createdAt;

    /**
     * The time this account was last modified.
     */
    private Instant modifiedAt;

    /**
     * Indicates if this account is deleted or not.
     */
    private boolean deleted;

    /**
     * List the tags of the account.
     */
    private TagConnectionResult tags;

    /**
     * The user with which this account is associated.
     */
    private User user;

    /**
     * The data source with which this account is associated.
     */
    private DataSource dataSource;

    public Account build() {
      Account result = new Account();
      result.id = this.id;
      result.accountName = this.accountName;
      result.name = this.name;
      result.email = this.email;
      result.createdAt = this.createdAt;
      result.modifiedAt = this.modifiedAt;
      result.deleted = this.deleted;
      result.tags = this.tags;
      result.user = this.user;
      result.dataSource = this.dataSource;
      return result;
    }

    /**
     * The unique identifier of the account.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * The account name.
     */
    public Builder accountName(String accountName) {
      this.accountName = accountName;
      return this;
    }

    /**
     * The display name.
     */
    public Builder name(String name) {
      this.name = name;
      return this;
    }

    /**
     * The email address.
     */
    public Builder email(String email) {
      this.email = email;
      return this;
    }

    /**
     * The time this account was first created.
     */
    public Builder createdAt(Instant createdAt) {
      this.createdAt = createdAt;
      return this;
    }

    /**
     * The time this account was last modified.
     */
    public Builder modifiedAt(Instant modifiedAt) {
      this.modifiedAt = modifiedAt;
      return this;
    }

    /**
     * Indicates if this account is deleted or not.
     */
    public Builder deleted(boolean deleted) {
      this.deleted = deleted;
      return this;
    }

    /**
     * List the tags of the account.
     */
    public Builder tags(TagConnectionResult tags) {
      this.tags = tags;
      return this;
    }

    /**
     * The user with which this account is associated.
     */
    public Builder user(User user) {
      this.user = user;
      return this;
    }

    /**
     * The data source with which this account is associated.
     */
    public Builder dataSource(DataSource dataSource) {
      this.dataSource = dataSource;
      return this;
    }
  }
}
