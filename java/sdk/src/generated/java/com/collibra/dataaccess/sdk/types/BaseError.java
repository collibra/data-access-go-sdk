package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.String;

/**
 * Base interface for error types.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NAME,
    include = JsonTypeInfo.As.PROPERTY,
    property = "__typename"
)
@JsonSubTypes({
    @JsonSubTypes.Type(value = AlreadyExistsError.class, name = "AlreadyExistsError"),
    @JsonSubTypes.Type(value = InvalidInputError.class, name = "InvalidInputError"),
    @JsonSubTypes.Type(value = NotFoundError.class, name = "NotFoundError"),
    @JsonSubTypes.Type(value = PermissionDeniedError.class, name = "PermissionDeniedError")
})
public interface BaseError {
  String getMessage();

  void setMessage(String message);
}
