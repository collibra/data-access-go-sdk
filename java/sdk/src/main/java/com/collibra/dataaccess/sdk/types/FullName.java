package com.collibra.dataaccess.sdk.types;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * The name of a data object: a type and a path of parts.
 *
 * <p>Its URI form is {@code type:part1.part2.part3}. Inside a part, {@code .} and {@code \} are
 * escaped with a backslash.
 */
public final class FullName {
    public static final String TYPE_DELIMITER = ":";
    public static final String PATH_DELIMITER = ".";
    public static final String PATH_ESCAPE_CHARACTER = "\\";

    private final String type;
    private final List<String> path;

    public FullName(String type, List<String> path) {
        this.type = Objects.requireNonNull(type);
        this.path = List.copyOf(path);
    }

    public String getType() {
        return type;
    }

    public List<String> getPath() {
        return path;
    }

    /**
     * Parses a full name URI such as {@code myType:part1.part2\..part3}, which has type {@code
     * myType} and path {@code [part1, part2., part3]}.
     *
     * @throws IllegalArgumentException if a non-empty name has no type delimiter
     */
    public static FullName fromDataObjectUri(String fullName) {
        if (fullName.isEmpty()) {
            return new FullName("", List.of());
        }
        int delimiter = fullName.indexOf(TYPE_DELIMITER);
        if (delimiter < 0) {
            throw new IllegalArgumentException("no type delimiter found for full name: " + fullName);
        }
        String type = fullName.substring(0, delimiter);
        String pathText = fullName.substring(delimiter + TYPE_DELIMITER.length());

        List<String> parts = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean escaped = false;
        for (int i = 0; i < pathText.length(); ) {
            int codePoint = pathText.codePointAt(i);
            i += Character.charCount(codePoint);
            if (escaped) {
                current.appendCodePoint(codePoint);
                escaped = false;
            } else if (codePoint == '\\') {
                escaped = true;
            } else if (codePoint == '.') {
                parts.add(current.toString());
                current.setLength(0);
            } else {
                current.appendCodePoint(codePoint);
            }
        }
        parts.add(current.toString());
        return new FullName(type, parts);
    }

    /** The URI form of this name. */
    public String toDataObjectUri() {
        StringBuilder uri = new StringBuilder(type).append(TYPE_DELIMITER);
        boolean first = true;
        for (String part : path) {
            if (!first) {
                uri.append(PATH_DELIMITER);
            }
            first = false;
            uri.append(part.replace(PATH_ESCAPE_CHARACTER, PATH_ESCAPE_CHARACTER + PATH_ESCAPE_CHARACTER)
                    .replace(PATH_DELIMITER, PATH_ESCAPE_CHARACTER + PATH_DELIMITER));
        }
        return uri.toString();
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof FullName that && type.equals(that.type) && path.equals(that.path);
    }

    @Override
    public int hashCode() {
        return Objects.hash(type, path);
    }

    @Override
    public String toString() {
        return toDataObjectUri();
    }
}
