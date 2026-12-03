package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class DeprecatedAgentVersion {
  private String deprecatedVersions;

  private String msg;

  public DeprecatedAgentVersion() {
  }

  public DeprecatedAgentVersion(String deprecatedVersions, String msg) {
    this.deprecatedVersions = deprecatedVersions;
    this.msg = msg;
  }

  public String getDeprecatedVersions() {
    return deprecatedVersions;
  }

  public void setDeprecatedVersions(String deprecatedVersions) {
    this.deprecatedVersions = deprecatedVersions;
  }

  public String getMsg() {
    return msg;
  }

  public void setMsg(String msg) {
    this.msg = msg;
  }

  @Override
  public String toString() {
    return "DeprecatedAgentVersion{deprecatedVersions='" + deprecatedVersions + "', msg='" + msg + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DeprecatedAgentVersion that = (DeprecatedAgentVersion) o;
    return Objects.equals(deprecatedVersions, that.deprecatedVersions) &&
        Objects.equals(msg, that.msg);
  }

  @Override
  public int hashCode() {
    return Objects.hash(deprecatedVersions, msg);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String deprecatedVersions;

    private String msg;

    public DeprecatedAgentVersion build() {
      DeprecatedAgentVersion result = new DeprecatedAgentVersion();
      result.deprecatedVersions = this.deprecatedVersions;
      result.msg = this.msg;
      return result;
    }

    public Builder deprecatedVersions(String deprecatedVersions) {
      this.deprecatedVersions = deprecatedVersions;
      return this;
    }

    public Builder msg(String msg) {
      this.msg = msg;
      return this;
    }
  }
}
