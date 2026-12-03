package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.collibra.dataaccess.sdk.types.SyncParameterValueInput;
import com.collibra.dataaccess.sdk.types.SyncParameterValuesInput;

class MarshalSyncParameterValuesTest {
    static List<Arguments> singleValues() {
        return List.of(
                Arguments.of("bool true", true, "true"),
                Arguments.of("bool false", false, "false"),
                Arguments.of("integer", 42, "42"),
                Arguments.of("float", 3.14, "3.14"),
                Arguments.of("string", "hello", "\"hello\""),
                Arguments.of("nil value removes parameter", null, null),
                Arguments.of("map", Map.of("key", "val"), "{\"key\":\"val\"}"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("singleValues")
    void marshalsSingleValue(String name, Object value, String expected) {
        var input = new SyncParameterValuesInput("ds-1", List.of(new SyncParameterValueInput("a.b", value)));

        var got = DataSourceClient.marshalSyncParameterValues(input);

        assertThat(got.getDataSourceId()).isEqualTo("ds-1");
        assertThat(got.getValues()).hasSize(1);
        assertThat(got.getValues().get(0).getPath()).isEqualTo("a.b");
        assertThat(got.getValues().get(0).getValue()).isEqualTo(expected);
    }

    @Test
    void preservesDataSourceId() {
        var input = new SyncParameterValuesInput("my-ds-id", List.of(new SyncParameterValueInput("x", 1)));

        var got = DataSourceClient.marshalSyncParameterValues(input);

        assertThat(got.getDataSourceId()).isEqualTo("my-ds-id");
        assertThat(got.getValues().get(0).getValue()).isEqualTo("1");
    }

    @Test
    void multipleValuesMixedTypes() {
        var values = new ArrayList<SyncParameterValueInput>();
        values.add(new SyncParameterValueInput("a", true));
        values.add(new SyncParameterValueInput("b", null));
        values.add(new SyncParameterValueInput("c", 99));

        var got = DataSourceClient.marshalSyncParameterValues(new SyncParameterValuesInput("ds-1", values));

        assertThat(got.getValues())
                .extracting(SyncParameterValueInput::getPath, SyncParameterValueInput::getValue)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple("a", "true"),
                        org.assertj.core.groups.Tuple.tuple("b", null),
                        org.assertj.core.groups.Tuple.tuple("c", "99"));
    }

    @Test
    void emptyValuesList() {
        var got = DataSourceClient.marshalSyncParameterValues(new SyncParameterValuesInput("ds-1", List.of()));

        assertThat(got.getValues()).isEmpty();
    }

    @Test
    void doesNotModifyTheGivenInput() {
        var value = new SyncParameterValueInput("a", true);
        DataSourceClient.marshalSyncParameterValues(new SyncParameterValuesInput("ds-1", List.of(value)));

        assertThat(value.getValue()).isEqualTo(true);
    }
}
