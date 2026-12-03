package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class ImportCommand {
  private DataObjectImport upsertDataObject;

  private UserImport upsertUser;

  private AccessControlImport upsertAccessControl;

  private WhatItemImport upsertAccessControlWhatItem;

  private AccessControlFeedbackImport upsertAccessControlFeedback;

  private String accessControlWhatFinished;

  /**
   * Adds WHO items to an access control imported with whoStreamed set.
   */
  private WhoImport upsertAccessControlWho;

  /**
   * Signals that all streamed items of an access control were sent, so the streamed items that were not sent are removed.
   */
  private AccessControlFinishedImport accessControlFinished;

  public ImportCommand() {
  }

  public ImportCommand(DataObjectImport upsertDataObject, UserImport upsertUser,
      AccessControlImport upsertAccessControl, WhatItemImport upsertAccessControlWhatItem,
      AccessControlFeedbackImport upsertAccessControlFeedback, String accessControlWhatFinished,
      WhoImport upsertAccessControlWho, AccessControlFinishedImport accessControlFinished) {
    this.upsertDataObject = upsertDataObject;
    this.upsertUser = upsertUser;
    this.upsertAccessControl = upsertAccessControl;
    this.upsertAccessControlWhatItem = upsertAccessControlWhatItem;
    this.upsertAccessControlFeedback = upsertAccessControlFeedback;
    this.accessControlWhatFinished = accessControlWhatFinished;
    this.upsertAccessControlWho = upsertAccessControlWho;
    this.accessControlFinished = accessControlFinished;
  }

  public DataObjectImport getUpsertDataObject() {
    return upsertDataObject;
  }

  public void setUpsertDataObject(DataObjectImport upsertDataObject) {
    this.upsertDataObject = upsertDataObject;
  }

  public UserImport getUpsertUser() {
    return upsertUser;
  }

  public void setUpsertUser(UserImport upsertUser) {
    this.upsertUser = upsertUser;
  }

  public AccessControlImport getUpsertAccessControl() {
    return upsertAccessControl;
  }

  public void setUpsertAccessControl(AccessControlImport upsertAccessControl) {
    this.upsertAccessControl = upsertAccessControl;
  }

  public WhatItemImport getUpsertAccessControlWhatItem() {
    return upsertAccessControlWhatItem;
  }

  public void setUpsertAccessControlWhatItem(WhatItemImport upsertAccessControlWhatItem) {
    this.upsertAccessControlWhatItem = upsertAccessControlWhatItem;
  }

  public AccessControlFeedbackImport getUpsertAccessControlFeedback() {
    return upsertAccessControlFeedback;
  }

  public void setUpsertAccessControlFeedback(
      AccessControlFeedbackImport upsertAccessControlFeedback) {
    this.upsertAccessControlFeedback = upsertAccessControlFeedback;
  }

  public String getAccessControlWhatFinished() {
    return accessControlWhatFinished;
  }

  public void setAccessControlWhatFinished(String accessControlWhatFinished) {
    this.accessControlWhatFinished = accessControlWhatFinished;
  }

  /**
   * Adds WHO items to an access control imported with whoStreamed set.
   */
  public WhoImport getUpsertAccessControlWho() {
    return upsertAccessControlWho;
  }

  public void setUpsertAccessControlWho(WhoImport upsertAccessControlWho) {
    this.upsertAccessControlWho = upsertAccessControlWho;
  }

  /**
   * Signals that all streamed items of an access control were sent, so the streamed items that were not sent are removed.
   */
  public AccessControlFinishedImport getAccessControlFinished() {
    return accessControlFinished;
  }

  public void setAccessControlFinished(AccessControlFinishedImport accessControlFinished) {
    this.accessControlFinished = accessControlFinished;
  }

  @Override
  public String toString() {
    return "ImportCommand{upsertDataObject='" + upsertDataObject + "', upsertUser='" + upsertUser + "', upsertAccessControl='" + upsertAccessControl + "', upsertAccessControlWhatItem='" + upsertAccessControlWhatItem + "', upsertAccessControlFeedback='" + upsertAccessControlFeedback + "', accessControlWhatFinished='" + accessControlWhatFinished + "', upsertAccessControlWho='" + upsertAccessControlWho + "', accessControlFinished='" + accessControlFinished + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ImportCommand that = (ImportCommand) o;
    return Objects.equals(upsertDataObject, that.upsertDataObject) &&
        Objects.equals(upsertUser, that.upsertUser) &&
        Objects.equals(upsertAccessControl, that.upsertAccessControl) &&
        Objects.equals(upsertAccessControlWhatItem, that.upsertAccessControlWhatItem) &&
        Objects.equals(upsertAccessControlFeedback, that.upsertAccessControlFeedback) &&
        Objects.equals(accessControlWhatFinished, that.accessControlWhatFinished) &&
        Objects.equals(upsertAccessControlWho, that.upsertAccessControlWho) &&
        Objects.equals(accessControlFinished, that.accessControlFinished);
  }

  @Override
  public int hashCode() {
    return Objects.hash(upsertDataObject, upsertUser, upsertAccessControl, upsertAccessControlWhatItem, upsertAccessControlFeedback, accessControlWhatFinished, upsertAccessControlWho, accessControlFinished);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private DataObjectImport upsertDataObject;

    private UserImport upsertUser;

    private AccessControlImport upsertAccessControl;

    private WhatItemImport upsertAccessControlWhatItem;

    private AccessControlFeedbackImport upsertAccessControlFeedback;

    private String accessControlWhatFinished;

    /**
     * Adds WHO items to an access control imported with whoStreamed set.
     */
    private WhoImport upsertAccessControlWho;

    /**
     * Signals that all streamed items of an access control were sent, so the streamed items that were not sent are removed.
     */
    private AccessControlFinishedImport accessControlFinished;

    public ImportCommand build() {
      ImportCommand result = new ImportCommand();
      result.upsertDataObject = this.upsertDataObject;
      result.upsertUser = this.upsertUser;
      result.upsertAccessControl = this.upsertAccessControl;
      result.upsertAccessControlWhatItem = this.upsertAccessControlWhatItem;
      result.upsertAccessControlFeedback = this.upsertAccessControlFeedback;
      result.accessControlWhatFinished = this.accessControlWhatFinished;
      result.upsertAccessControlWho = this.upsertAccessControlWho;
      result.accessControlFinished = this.accessControlFinished;
      return result;
    }

    public Builder upsertDataObject(DataObjectImport upsertDataObject) {
      this.upsertDataObject = upsertDataObject;
      return this;
    }

    public Builder upsertUser(UserImport upsertUser) {
      this.upsertUser = upsertUser;
      return this;
    }

    public Builder upsertAccessControl(AccessControlImport upsertAccessControl) {
      this.upsertAccessControl = upsertAccessControl;
      return this;
    }

    public Builder upsertAccessControlWhatItem(WhatItemImport upsertAccessControlWhatItem) {
      this.upsertAccessControlWhatItem = upsertAccessControlWhatItem;
      return this;
    }

    public Builder upsertAccessControlFeedback(
        AccessControlFeedbackImport upsertAccessControlFeedback) {
      this.upsertAccessControlFeedback = upsertAccessControlFeedback;
      return this;
    }

    public Builder accessControlWhatFinished(String accessControlWhatFinished) {
      this.accessControlWhatFinished = accessControlWhatFinished;
      return this;
    }

    /**
     * Adds WHO items to an access control imported with whoStreamed set.
     */
    public Builder upsertAccessControlWho(WhoImport upsertAccessControlWho) {
      this.upsertAccessControlWho = upsertAccessControlWho;
      return this;
    }

    /**
     * Signals that all streamed items of an access control were sent, so the streamed items that were not sent are removed.
     */
    public Builder accessControlFinished(AccessControlFinishedImport accessControlFinished) {
      this.accessControlFinished = accessControlFinished;
      return this;
    }
  }
}
