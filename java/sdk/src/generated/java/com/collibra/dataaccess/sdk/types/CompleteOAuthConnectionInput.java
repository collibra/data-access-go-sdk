package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class CompleteOAuthConnectionInput {
  /**
   * The state query parameter the identity provider redirected back with.
   */
  private String state;

  /**
   * The code query parameter the identity provider redirected back with.
   */
  private String code;

  public CompleteOAuthConnectionInput() {
  }

  public CompleteOAuthConnectionInput(String state, String code) {
    this.state = state;
    this.code = code;
  }

  /**
   * The state query parameter the identity provider redirected back with.
   */
  public String getState() {
    return state;
  }

  public void setState(String state) {
    this.state = state;
  }

  /**
   * The code query parameter the identity provider redirected back with.
   */
  public String getCode() {
    return code;
  }

  public void setCode(String code) {
    this.code = code;
  }

  @Override
  public String toString() {
    return "CompleteOAuthConnectionInput{state='" + state + "', code='" + code + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    CompleteOAuthConnectionInput that = (CompleteOAuthConnectionInput) o;
    return Objects.equals(state, that.state) &&
        Objects.equals(code, that.code);
  }

  @Override
  public int hashCode() {
    return Objects.hash(state, code);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The state query parameter the identity provider redirected back with.
     */
    private String state;

    /**
     * The code query parameter the identity provider redirected back with.
     */
    private String code;

    public CompleteOAuthConnectionInput build() {
      CompleteOAuthConnectionInput result = new CompleteOAuthConnectionInput();
      result.state = this.state;
      result.code = this.code;
      return result;
    }

    /**
     * The state query parameter the identity provider redirected back with.
     */
    public Builder state(String state) {
      this.state = state;
      return this;
    }

    /**
     * The code query parameter the identity provider redirected back with.
     */
    public Builder code(String code) {
      this.code = code;
      return this;
    }
  }
}
