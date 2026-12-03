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
    @JsonSubTypes.Type(value = QueryHistoryDataObjectConnection.class, name = "QueryHistoryDataObjectConnection"),
    @JsonSubTypes.Type(value = PermissionDeniedError.class, name = "PermissionDeniedError"),
    @JsonSubTypes.Type(value = InvalidInputError.class, name = "InvalidInputError")
})
public interface QueryHistoryDataObjectConnectionResult {
}
