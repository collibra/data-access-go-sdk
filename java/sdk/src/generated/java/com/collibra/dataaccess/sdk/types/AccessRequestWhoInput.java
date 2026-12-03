package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Input type for the WHO items of an access request.
 */
@Generated
public class AccessRequestWhoInput {
  /**
   * The users to be beneficiary of the access request.
   */
  private List<String> users;

  /**
   * The access controls to be beneficiary of the access request.
   */
  private List<String> accessControls;

  public AccessRequestWhoInput() {
  }

  public AccessRequestWhoInput(List<String> users, List<String> accessControls) {
    this.users = users;
    this.accessControls = accessControls;
  }

  /**
   * The users to be beneficiary of the access request.
   */
  public List<String> getUsers() {
    return users;
  }

  public void setUsers(List<String> users) {
    this.users = users;
  }

  /**
   * The access controls to be beneficiary of the access request.
   */
  public List<String> getAccessControls() {
    return accessControls;
  }

  public void setAccessControls(List<String> accessControls) {
    this.accessControls = accessControls;
  }

  @Override
  public String toString() {
    return "AccessRequestWhoInput{users='" + users + "', accessControls='" + accessControls + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestWhoInput that = (AccessRequestWhoInput) o;
    return Objects.equals(users, that.users) &&
        Objects.equals(accessControls, that.accessControls);
  }

  @Override
  public int hashCode() {
    return Objects.hash(users, accessControls);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The users to be beneficiary of the access request.
     */
    private List<String> users;

    /**
     * The access controls to be beneficiary of the access request.
     */
    private List<String> accessControls;

    public AccessRequestWhoInput build() {
      AccessRequestWhoInput result = new AccessRequestWhoInput();
      result.users = this.users;
      result.accessControls = this.accessControls;
      return result;
    }

    /**
     * The users to be beneficiary of the access request.
     */
    public Builder users(List<String> users) {
      this.users = users;
      return this;
    }

    /**
     * The access controls to be beneficiary of the access request.
     */
    public Builder accessControls(List<String> accessControls) {
      this.accessControls = accessControls;
      return this;
    }
  }
}
