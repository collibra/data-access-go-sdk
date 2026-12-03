package com.collibra.dataaccess.sdk.internal;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Holds the GraphQL operations shared with the Go SDK ({@code internal/schema/queries}) and
 * assembles self-contained request documents from them.
 *
 * <p>The operations are written for genqlient, which adds {@code __typename} to every selection set
 * itself. This registry does the same, because union and interface results can only be turned into
 * the right generated class when the server reports their concrete type.
 */
public final class OperationRegistry {
    private static final String RESOURCE = "/com/collibra/dataaccess/sdk/operations.graphql";
    private static final Pattern OPERATION_HEADER = Pattern.compile("^(?:query|mutation|subscription)\\s+(\\w+)");
    private static final Pattern FRAGMENT_HEADER = Pattern.compile("^fragment\\s+(\\w+)\\s+on\\s+\\w+");
    private static final Pattern FRAGMENT_SPREAD = Pattern.compile("\\.\\.\\.\\s*(?!on\\b)(\\w+)");

    private static final class Holder {
        private static final OperationRegistry BUNDLED = loadBundled();
    }

    private final Map<String, String> operations = new HashMap<>();
    private final Map<String, String> fragments = new HashMap<>();
    private final Map<String, String> documents = new ConcurrentHashMap<>();

    private OperationRegistry() {}

    /** The operations bundled in this library. */
    public static OperationRegistry bundled() {
        return Holder.BUNDLED;
    }

    /** Parses GraphQL source text holding any number of operations and fragments. */
    public static OperationRegistry parse(String source) {
        OperationRegistry registry = new OperationRegistry();
        for (String definition : splitDefinitions(stripComments(source))) {
            String text = definition.strip();
            Matcher operation = OPERATION_HEADER.matcher(text);
            Matcher fragment = FRAGMENT_HEADER.matcher(text);
            if (operation.find()) {
                registry.operations.put(operation.group(1), injectTypename(text));
            } else if (fragment.find()) {
                registry.fragments.put(fragment.group(1), injectTypename(text));
            } else {
                throw new IllegalArgumentException("Unrecognised GraphQL definition: " + text);
            }
        }
        return registry;
    }

    /**
     * Returns the document for an operation: the operation followed by every fragment it uses,
     * directly or indirectly.
     *
     * @throws IllegalArgumentException if the operation or one of its fragments is unknown
     */
    public String document(String operationName) {
        return documents.computeIfAbsent(operationName, this::assemble);
    }

    private String assemble(String operationName) {
        String operation = operations.get(operationName);
        if (operation == null) {
            throw new IllegalArgumentException("Unknown GraphQL operation: " + operationName);
        }
        Set<String> needed = new TreeSet<>();
        Deque<String> queue = new ArrayDeque<>(spreadsIn(operation));
        while (!queue.isEmpty()) {
            String name = queue.pop();
            if (!needed.add(name)) {
                continue;
            }
            String fragment = fragments.get(name);
            if (fragment == null) {
                throw new IllegalArgumentException(
                        "Operation %s uses unknown fragment %s".formatted(operationName, name));
            }
            queue.addAll(spreadsIn(fragment));
        }
        StringBuilder document = new StringBuilder(operation);
        for (String name : needed) {
            document.append("\n\n").append(fragments.get(name));
        }
        return document.toString();
    }

    /** The names of every operation held. */
    public Set<String> operationNames() {
        return Set.copyOf(operations.keySet());
    }

    private static Set<String> spreadsIn(String text) {
        Set<String> names = new LinkedHashSet<>();
        Matcher matcher = FRAGMENT_SPREAD.matcher(text);
        while (matcher.find()) {
            names.add(matcher.group(1));
        }
        return names;
    }

    private static OperationRegistry loadBundled() {
        try (InputStream in = OperationRegistry.class.getResourceAsStream(RESOURCE)) {
            if (in == null) {
                throw new IllegalStateException("Bundled GraphQL operations not found: " + RESOURCE);
            }
            return parse(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Removes {@code #} comments, leaving string literals alone. */
    static String stripComments(String source) {
        StringBuilder out = new StringBuilder(source.length());
        boolean inString = false;
        boolean inComment = false;
        for (int i = 0; i < source.length(); i++) {
            char c = source.charAt(i);
            if (inComment) {
                if (c == '\n') {
                    inComment = false;
                    out.append(c);
                }
            } else if (inString) {
                out.append(c);
                if (c == '\\' && i + 1 < source.length()) {
                    out.append(source.charAt(++i));
                } else if (c == '"') {
                    inString = false;
                }
            } else if (c == '#') {
                inComment = true;
            } else {
                out.append(c);
                inString = c == '"';
            }
        }
        return out.toString();
    }

    /** Splits at the closing brace of each top-level definition. */
    static List<String> splitDefinitions(String source) {
        List<String> definitions = new ArrayList<>();
        int start = 0;
        int braces = 0;
        int parens = 0;
        boolean inString = false;
        for (int i = 0; i < source.length(); i++) {
            char c = source.charAt(i);
            if (inString) {
                if (c == '\\') {
                    i++;
                } else if (c == '"') {
                    inString = false;
                }
                continue;
            }
            switch (c) {
                case '"' -> inString = true;
                case '(' -> parens++;
                case ')' -> parens--;
                case '{' -> {
                    if (parens == 0) {
                        braces++;
                    }
                }
                case '}' -> {
                    if (parens == 0 && --braces == 0) {
                        definitions.add(source.substring(start, i + 1));
                        start = i + 1;
                    }
                }
                default -> {}
            }
        }
        if (!source.substring(start).isBlank()) {
            throw new IllegalArgumentException("Unterminated GraphQL definition: " + source.substring(start));
        }
        return definitions;
    }

    /**
     * Adds {@code __typename} to every nested selection set and removes field aliases below the
     * operation's root fields.
     *
     * <p>The generated model classes are named after the schema's fields, so a response that uses an
     * alias such as {@code id: jobId} could not be read into them. Root fields keep their alias,
     * because the services read those by response key.
     */
    static String injectTypename(String definition) {
        boolean fragment = definition.startsWith("fragment");
        StringBuilder out = new StringBuilder(definition.length() + 64);
        int depth = 0;
        int parens = 0;
        boolean inString = false;
        for (int i = 0; i < definition.length(); i++) {
            char c = definition.charAt(i);
            if (!inString && c == ':' && parens == 0 && depth >= (fragment ? 1 : 2)) {
                // `alias: field`: drop the alias and the colon.
                while (!out.isEmpty() && Character.isWhitespace(out.charAt(out.length() - 1))) {
                    out.setLength(out.length() - 1);
                }
                while (!out.isEmpty() && isNameCharacter(out.charAt(out.length() - 1))) {
                    out.setLength(out.length() - 1);
                }
                while (i + 1 < definition.length() && Character.isWhitespace(definition.charAt(i + 1))) {
                    i++;
                }
                continue;
            }
            out.append(c);
            if (inString) {
                if (c == '\\' && i + 1 < definition.length()) {
                    out.append(definition.charAt(++i));
                } else if (c == '"') {
                    inString = false;
                }
                continue;
            }
            switch (c) {
                case '"' -> inString = true;
                case '(' -> parens++;
                case ')' -> parens--;
                case '{' -> {
                    if (parens == 0) {
                        if (depth >= 1) {
                            out.append(" __typename");
                        }
                        depth++;
                    }
                }
                case '}' -> {
                    if (parens == 0) {
                        depth--;
                    }
                }
                default -> {}
            }
        }
        return out.toString();
    }

    private static boolean isNameCharacter(char c) {
        return Character.isLetterOrDigit(c) || c == '_';
    }
}
