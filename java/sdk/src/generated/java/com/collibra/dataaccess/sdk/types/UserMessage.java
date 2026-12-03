package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents a normal user comment.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class UserMessage implements MessageValue {
  /**
   * The string value of the message.
   */
  private String message;

  public UserMessage() {
  }

  public UserMessage(String message) {
    this.message = message;
  }

  /**
   * The string value of the message.
   */
  public String getMessage() {
    return message;
  }

  public void setMessage(String message) {
    this.message = message;
  }

  @Override
  public String toString() {
    return "UserMessage{message='" + message + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UserMessage that = (UserMessage) o;
    return Objects.equals(message, that.message);
  }

  @Override
  public int hashCode() {
    return Objects.hash(message);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The string value of the message.
     */
    private String message;

    public UserMessage build() {
      UserMessage result = new UserMessage();
      result.message = this.message;
      return result;
    }

    /**
     * The string value of the message.
     */
    public Builder message(String message) {
      this.message = message;
      return this;
    }
  }
}
