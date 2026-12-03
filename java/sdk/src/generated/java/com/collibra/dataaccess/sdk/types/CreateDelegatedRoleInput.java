package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Long;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Lets the agent act on behalf of the calling user.
 */
@Generated
public class CreateDelegatedRoleInput {
  /**
   * The user of type Agent that holds the role.
   */
  private String agentId;

  /**
   * The conversation of an existing role of the caller and agent, to recompute and extend it. A new conversation is started when omitted.
   */
  private String conversationId;

  /**
   * How long the role lives. Defaults to, and is capped at, the organization's maximum lifetime.
   */
  private Long lifetime;

  public CreateDelegatedRoleInput() {
  }

  public CreateDelegatedRoleInput(String agentId, String conversationId, Long lifetime) {
    this.agentId = agentId;
    this.conversationId = conversationId;
    this.lifetime = lifetime;
  }

  /**
   * The user of type Agent that holds the role.
   */
  public String getAgentId() {
    return agentId;
  }

  public void setAgentId(String agentId) {
    this.agentId = agentId;
  }

  /**
   * The conversation of an existing role of the caller and agent, to recompute and extend it. A new conversation is started when omitted.
   */
  public String getConversationId() {
    return conversationId;
  }

  public void setConversationId(String conversationId) {
    this.conversationId = conversationId;
  }

  /**
   * How long the role lives. Defaults to, and is capped at, the organization's maximum lifetime.
   */
  public Long getLifetime() {
    return lifetime;
  }

  public void setLifetime(Long lifetime) {
    this.lifetime = lifetime;
  }

  @Override
  public String toString() {
    return "CreateDelegatedRoleInput{agentId='" + agentId + "', conversationId='" + conversationId + "', lifetime='" + lifetime + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    CreateDelegatedRoleInput that = (CreateDelegatedRoleInput) o;
    return Objects.equals(agentId, that.agentId) &&
        Objects.equals(conversationId, that.conversationId) &&
        Objects.equals(lifetime, that.lifetime);
  }

  @Override
  public int hashCode() {
    return Objects.hash(agentId, conversationId, lifetime);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The user of type Agent that holds the role.
     */
    private String agentId;

    /**
     * The conversation of an existing role of the caller and agent, to recompute and extend it. A new conversation is started when omitted.
     */
    private String conversationId;

    /**
     * How long the role lives. Defaults to, and is capped at, the organization's maximum lifetime.
     */
    private Long lifetime;

    public CreateDelegatedRoleInput build() {
      CreateDelegatedRoleInput result = new CreateDelegatedRoleInput();
      result.agentId = this.agentId;
      result.conversationId = this.conversationId;
      result.lifetime = this.lifetime;
      return result;
    }

    /**
     * The user of type Agent that holds the role.
     */
    public Builder agentId(String agentId) {
      this.agentId = agentId;
      return this;
    }

    /**
     * The conversation of an existing role of the caller and agent, to recompute and extend it. A new conversation is started when omitted.
     */
    public Builder conversationId(String conversationId) {
      this.conversationId = conversationId;
      return this;
    }

    /**
     * How long the role lives. Defaults to, and is capped at, the organization's maximum lifetime.
     */
    public Builder lifetime(Long lifetime) {
      this.lifetime = lifetime;
      return this;
    }
  }
}
