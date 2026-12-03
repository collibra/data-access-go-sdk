package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class UserImport {
  private String externalId;

  private String name;

  private String userName;

  private String email;

  private List<TagImport> tags;

  private boolean isMachine = false;

  public UserImport() {
  }

  public UserImport(String externalId, String name, String userName, String email,
      List<TagImport> tags, boolean isMachine) {
    this.externalId = externalId;
    this.name = name;
    this.userName = userName;
    this.email = email;
    this.tags = tags;
    this.isMachine = isMachine;
  }

  public String getExternalId() {
    return externalId;
  }

  public void setExternalId(String externalId) {
    this.externalId = externalId;
  }

  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  public String getUserName() {
    return userName;
  }

  public void setUserName(String userName) {
    this.userName = userName;
  }

  public String getEmail() {
    return email;
  }

  public void setEmail(String email) {
    this.email = email;
  }

  public List<TagImport> getTags() {
    return tags;
  }

  public void setTags(List<TagImport> tags) {
    this.tags = tags;
  }

  public boolean getIsMachine() {
    return isMachine;
  }

  public void setIsMachine(boolean isMachine) {
    this.isMachine = isMachine;
  }

  @Override
  public String toString() {
    return "UserImport{externalId='" + externalId + "', name='" + name + "', userName='" + userName + "', email='" + email + "', tags='" + tags + "', isMachine='" + isMachine + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UserImport that = (UserImport) o;
    return Objects.equals(externalId, that.externalId) &&
        Objects.equals(name, that.name) &&
        Objects.equals(userName, that.userName) &&
        Objects.equals(email, that.email) &&
        Objects.equals(tags, that.tags) &&
        isMachine == that.isMachine;
  }

  @Override
  public int hashCode() {
    return Objects.hash(externalId, name, userName, email, tags, isMachine);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String externalId;

    private String name;

    private String userName;

    private String email;

    private List<TagImport> tags;

    private boolean isMachine = false;

    public UserImport build() {
      UserImport result = new UserImport();
      result.externalId = this.externalId;
      result.name = this.name;
      result.userName = this.userName;
      result.email = this.email;
      result.tags = this.tags;
      result.isMachine = this.isMachine;
      return result;
    }

    public Builder externalId(String externalId) {
      this.externalId = externalId;
      return this;
    }

    public Builder name(String name) {
      this.name = name;
      return this;
    }

    public Builder userName(String userName) {
      this.userName = userName;
      return this;
    }

    public Builder email(String email) {
      this.email = email;
      return this;
    }

    public Builder tags(List<TagImport> tags) {
      this.tags = tags;
      return this;
    }

    public Builder isMachine(boolean isMachine) {
      this.isMachine = isMachine;
      return this;
    }
  }
}
