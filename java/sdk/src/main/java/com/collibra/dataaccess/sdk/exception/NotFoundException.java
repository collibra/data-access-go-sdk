package com.collibra.dataaccess.sdk.exception;

/** The requested object does not exist. */
public class NotFoundException extends DataAccessException {
    private static final long serialVersionUID = 1L;

    private final String type;
    private final String id;
    private final String serverMessage;

    /**
     * Creates the exception.
     *
     * @param id the id that could not be found
     * @param type the type of object that was looked up, or {@code null} when unknown
     * @param serverMessage the message returned by the server
     */
    public NotFoundException(String id, String type, String serverMessage) {
        super("not able to find object \"%s\" with id \"%s\": %s"
                .formatted(type == null ? "<unknown>" : type, id, serverMessage));
        this.type = type;
        this.id = id;
        this.serverMessage = serverMessage;
    }

    /** The type of object, or {@code null} when unknown. */
    public String getType() {
        return type;
    }

    public String getId() {
        return id;
    }

    public String getServerMessage() {
        return serverMessage;
    }
}
