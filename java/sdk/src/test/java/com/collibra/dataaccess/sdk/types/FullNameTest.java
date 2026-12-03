package com.collibra.dataaccess.sdk.types;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;

import org.junit.jupiter.api.Test;

class FullNameTest {
    @Test
    void parsesEscapedDelimiters() {
        FullName name = FullName.fromDataObjectUri("myType:part1.part2\\..part3");

        assertThat(name.getType()).isEqualTo("myType");
        assertThat(name.getPath()).containsExactly("part1", "part2.", "part3");
    }

    @Test
    void emptyNameHasNoTypeOrPath() {
        FullName name = FullName.fromDataObjectUri("");

        assertThat(name.getType()).isEmpty();
        assertThat(name.getPath()).isEmpty();
    }

    @Test
    void rejectsNameWithoutTypeDelimiter() {
        assertThatThrownBy(() -> FullName.fromDataObjectUri("nodelimiter"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void roundTripsBackslashesDotsAndUnicode() {
        FullName name = new FullName("t", List.of("a.b", "c\\d", "é😀", ""));

        assertThat(name.toDataObjectUri()).isEqualTo("t:a\\.b.c\\\\d.é😀.");
        assertThat(FullName.fromDataObjectUri(name.toDataObjectUri())).isEqualTo(name);
    }
}
