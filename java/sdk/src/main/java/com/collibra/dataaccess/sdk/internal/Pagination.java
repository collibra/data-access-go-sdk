package com.collibra.dataaccess.sdk.internal;

import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.function.Function;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import com.collibra.dataaccess.sdk.exception.ClientException;

/** Turns a cursor-paginated GraphQL connection into a lazy {@link Stream}. */
public final class Pagination {
    /** One loaded page. */
    public record Page<E>(boolean hasNextPage, List<E> edges) {
        public Page {
            edges = edges == null ? List.of() : edges;
        }
    }

    /** One converted edge: its cursor, and its item, which is {@code null} to skip it. */
    public record Item<T>(String cursor, T value) {}

    private Pagination() {}

    /**
     * Streams every item of a connection, loading a page only when the previous one is used up.
     * Errors thrown while loading or converting surface from the stream's terminal operation. An
     * interrupted thread stops the iteration with a {@link ClientException}.
     *
     * @param loadPage loads the page after the given cursor; the cursor is {@code null} for the first
     * @param edge converts an edge; items whose value is {@code null} are skipped
     */
    public static <T, E> Stream<T> stream(Function<String, Page<E>> loadPage, Function<E, Item<T>> edge) {
        Iterator<T> iterator = new PageIterator<>(loadPage, edge);
        return StreamSupport.stream(
                Spliterators.spliteratorUnknownSize(iterator, Spliterator.ORDERED | Spliterator.NONNULL), false);
    }

    private static final class PageIterator<T, E> implements Iterator<T> {
        private final Function<String, Page<E>> loadPage;
        private final Function<E, Item<T>> edge;
        private boolean hasNextPage = true;
        private String lastCursor;
        private List<E> edges = List.of();
        private int index;
        private T next;

        PageIterator(Function<String, Page<E>> loadPage, Function<E, Item<T>> edge) {
            this.loadPage = loadPage;
            this.edge = edge;
        }

        @Override
        public boolean hasNext() {
            while (next == null) {
                // The counterpart of Go's context cancellation: an interrupted thread stops paginating.
                if (Thread.currentThread().isInterrupted()) {
                    throw new ClientException(new InterruptedException("pagination cancelled"));
                }
                if (index >= edges.size()) {
                    if (!hasNextPage) {
                        return false;
                    }
                    Page<E> page = loadPage.apply(lastCursor);
                    edges = page.edges();
                    index = 0;
                    // An empty page cannot advance the cursor, so asking again would loop forever.
                    hasNextPage = page.hasNextPage() && !page.edges().isEmpty();
                    continue;
                }
                Item<T> item = edge.apply(edges.get(index++));
                if (item.cursor() != null) {
                    lastCursor = item.cursor();
                }
                next = item.value();
            }
            return true;
        }

        @Override
        public T next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            T result = next;
            next = null;
            return result;
        }
    }
}
