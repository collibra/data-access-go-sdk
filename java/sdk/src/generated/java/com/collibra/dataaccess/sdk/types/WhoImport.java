package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class WhoImport {
  private String accessControlExternalId;

  /**
   * The position of the chunk among the WHO chunks of the access control, starting at 0.
   */
  private int chunkIndex;

  private List<String> users;

  /**
   * External IDs of the access controls (including groups) to inherit from. An access control that is imported later in the same import is linked once the import finishes.
   */
  private List<String> accessControls;

  private List<String> dataShareRecipients;

  public WhoImport() {
  }

  public WhoImport(String accessControlExternalId, int chunkIndex, List<String> users,
      List<String> accessControls, List<String> dataShareRecipients) {
    this.accessControlExternalId = accessControlExternalId;
    this.chunkIndex = chunkIndex;
    this.users = users;
    this.accessControls = accessControls;
    this.dataShareRecipients = dataShareRecipients;
  }

  public String getAccessControlExternalId() {
    return accessControlExternalId;
  }

  public void setAccessControlExternalId(String accessControlExternalId) {
    this.accessControlExternalId = accessControlExternalId;
  }

  /**
   * The position of the chunk among the WHO chunks of the access control, starting at 0.
   */
  public int getChunkIndex() {
    return chunkIndex;
  }

  public void setChunkIndex(int chunkIndex) {
    this.chunkIndex = chunkIndex;
  }

  public List<String> getUsers() {
    return users;
  }

  public void setUsers(List<String> users) {
    this.users = users;
  }

  /**
   * External IDs of the access controls (including groups) to inherit from. An access control that is imported later in the same import is linked once the import finishes.
   */
  public List<String> getAccessControls() {
    return accessControls;
  }

  public void setAccessControls(List<String> accessControls) {
    this.accessControls = accessControls;
  }

  public List<String> getDataShareRecipients() {
    return dataShareRecipients;
  }

  public void setDataShareRecipients(List<String> dataShareRecipients) {
    this.dataShareRecipients = dataShareRecipients;
  }

  @Override
  public String toString() {
    return "WhoImport{accessControlExternalId='" + accessControlExternalId + "', chunkIndex='" + chunkIndex + "', users='" + users + "', accessControls='" + accessControls + "', dataShareRecipients='" + dataShareRecipients + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    WhoImport that = (WhoImport) o;
    return Objects.equals(accessControlExternalId, that.accessControlExternalId) &&
        chunkIndex == that.chunkIndex &&
        Objects.equals(users, that.users) &&
        Objects.equals(accessControls, that.accessControls) &&
        Objects.equals(dataShareRecipients, that.dataShareRecipients);
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessControlExternalId, chunkIndex, users, accessControls, dataShareRecipients);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String accessControlExternalId;

    /**
     * The position of the chunk among the WHO chunks of the access control, starting at 0.
     */
    private int chunkIndex;

    private List<String> users;

    /**
     * External IDs of the access controls (including groups) to inherit from. An access control that is imported later in the same import is linked once the import finishes.
     */
    private List<String> accessControls;

    private List<String> dataShareRecipients;

    public WhoImport build() {
      WhoImport result = new WhoImport();
      result.accessControlExternalId = this.accessControlExternalId;
      result.chunkIndex = this.chunkIndex;
      result.users = this.users;
      result.accessControls = this.accessControls;
      result.dataShareRecipients = this.dataShareRecipients;
      return result;
    }

    public Builder accessControlExternalId(String accessControlExternalId) {
      this.accessControlExternalId = accessControlExternalId;
      return this;
    }

    /**
     * The position of the chunk among the WHO chunks of the access control, starting at 0.
     */
    public Builder chunkIndex(int chunkIndex) {
      this.chunkIndex = chunkIndex;
      return this;
    }

    public Builder users(List<String> users) {
      this.users = users;
      return this;
    }

    /**
     * External IDs of the access controls (including groups) to inherit from. An access control that is imported later in the same import is linked once the import finishes.
     */
    public Builder accessControls(List<String> accessControls) {
      this.accessControls = accessControls;
      return this;
    }

    public Builder dataShareRecipients(List<String> dataShareRecipients) {
      this.dataShareRecipients = dataShareRecipients;
      return this;
    }
  }
}
