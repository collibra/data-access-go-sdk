package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NAME,
    include = JsonTypeInfo.As.PROPERTY,
    property = "__typename"
)
@JsonSubTypes({
    @JsonSubTypes.Type(value = UserMessage.class, name = "UserMessage"),
    @JsonSubTypes.Type(value = AccessRequestStatusUpdate.class, name = "AccessRequestStatusUpdate"),
    @JsonSubTypes.Type(value = AccessRequestApprovalDecisionUpdate.class, name = "AccessRequestApprovalDecisionUpdate"),
    @JsonSubTypes.Type(value = AccessRequestImplementationUpdate.class, name = "AccessRequestImplementationUpdate")
})
public interface MessageValue {
}
