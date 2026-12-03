package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class JobLogMsg {
  private String msg;

  public JobLogMsg() {
  }

  public JobLogMsg(String msg) {
    this.msg = msg;
  }

  public String getMsg() {
    return msg;
  }

  public void setMsg(String msg) {
    this.msg = msg;
  }

  @Override
  public String toString() {
    return "JobLogMsg{msg='" + msg + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    JobLogMsg that = (JobLogMsg) o;
    return Objects.equals(msg, that.msg);
  }

  @Override
  public int hashCode() {
    return Objects.hash(msg);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String msg;

    public JobLogMsg build() {
      JobLogMsg result = new JobLogMsg();
      result.msg = this.msg;
      return result;
    }

    public Builder msg(String msg) {
      this.msg = msg;
      return this;
    }
  }
}
