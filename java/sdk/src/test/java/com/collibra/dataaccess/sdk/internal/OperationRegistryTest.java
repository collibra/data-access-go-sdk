package com.collibra.dataaccess.sdk.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;

import org.junit.jupiter.api.Test;

import graphql.language.Document;
import graphql.parser.Parser;
import graphql.schema.GraphQLSchema;
import graphql.schema.idl.RuntimeWiring;
import graphql.schema.idl.SchemaGenerator;
import graphql.schema.idl.SchemaParser;
import graphql.validation.Validator;

class OperationRegistryTest {

    private static final String SOURCE = """
      # a comment with { braces
      fragment Err on NotFoundError { message }
      fragment Wrapper on Thing {
        id
        child { ...Err ... on Other { x } }
      }
      query Get($id: ID!, $f: In = {a: 1}) {
        thing(id: $id, filter: {b: "}"}) { ...Wrapper }
      }
      """;

    @Test
    void assemblesOperationWithTransitiveFragmentsAndTypename() {
        String document = OperationRegistry.parse(SOURCE).document("Get");

        assertThat(document).startsWith("query Get(");
        assertThat(document).contains("thing(id: $id, filter: {b: \"}\"}) { __typename ...Wrapper }");
        assertThat(document).contains("child { __typename ...Err ... on Other { __typename x } }");
        assertThat(document).contains("fragment Err on NotFoundError { message }");
        assertThat(document).doesNotContain("a comment");
        // The operation's own selection set is the root: no __typename there.
        assertThat(document).doesNotContain("{ __typename thing");
    }

    @Test
    void removesAliasesBelowTheRootOnly() {
        OperationRegistry registry = OperationRegistry.parse("""
            fragment Job on Job { id: jobId  taskType : jobType  inner { renamed: name } }
            query Q($x: ID!) { rootAlias: thing(id: $x) { ...Job } }
            """);

        String document = registry.document("Q");

        assertThat(document).contains("rootAlias: thing(id: $x)");
        assertThat(document).contains("fragment Job on Job { jobId  jobType  inner { __typename name } }");
        assertThat(document).doesNotContain("id: jobId").doesNotContain("renamed");
    }

    @Test
    void rejectsUnknownOperation() {
        assertThatThrownBy(() -> OperationRegistry.parse(SOURCE).document("Nope"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void everyBundledOperationIsValidAgainstTheSchema() throws IOException {
        // The schema is fetched, not committed; the nightly workflow has it, a fresh checkout may not.
        Path schemaFile = Path.of(System.getProperty("schema.file"));
        assumeTrue(Files.exists(schemaFile), "schema.graphql not fetched (make fetch-schema)");
        GraphQLSchema schema = new SchemaGenerator()
                .makeExecutableSchema(
                        new SchemaParser()
                                .parse(Files.readString(schemaFile)
                                        // The server renders Boolean defaults as False/True.
                                        .replace("= False", "= false")
                                        .replace("= True", "= true")),
                        RuntimeWiring.MOCKED_WIRING);
        OperationRegistry registry = OperationRegistry.bundled();

        assertThat(registry.operationNames()).hasSizeGreaterThan(30).contains("EdgeSiteInfo");
        Set<String> invalid = new TreeSet<>();
        for (String name : registry.operationNames()) {
            Document document = new Parser().parseDocument(registry.document(name));
            if (!new Validator()
                    .validateDocument(schema, document, Locale.ENGLISH)
                    .isEmpty()) {
                invalid.add(name);
            }
        }
        assertThat(invalid).isEmpty();
    }
}
