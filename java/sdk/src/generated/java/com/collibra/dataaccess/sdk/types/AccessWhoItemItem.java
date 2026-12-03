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
    @JsonSubTypes.Type(value = User.class, name = "User"),
    @JsonSubTypes.Type(value = AccessControl.class, name = "AccessControl"),
    @JsonSubTypes.Type(value = DataSource.class, name = "DataSource"),
    @JsonSubTypes.Type(value = DataShareRecipient.class, name = "DataShareRecipient"),
    @JsonSubTypes.Type(value = NotFoundError.class, name = "NotFoundError"),
    @JsonSubTypes.Type(value = InvalidInputError.class, name = "InvalidInputError")
})
public interface AccessWhoItemItem {
}
