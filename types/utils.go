package types

type ListItem[T any] struct {
	item *T
	err  error
}

func NewListItemItem[T any](item *T) ListItem[T] {
	return ListItem[T]{item: item}
}

func NewListItemError[T any](err error) ListItem[T] {
	return ListItem[T]{err: err}
}

func (l *ListItem[T]) HasError() bool {
	return l.err != nil
}

func (l *ListItem[T]) GetError() error {
	return l.err
}

func (l *ListItem[T]) GetItem() *T {
	return l.item
}

func (l *ListItem[T]) MustGetItem() T {
	if l.item == nil {
		panic("item was nil")
	}

	return *l.item
}

type PageRequest struct {
	// After is the NextCursor of the previous page. Nil selects the first page.
	After *string
	// Limit is the page size. 0 or less uses a default of 25. The server caps it at 150 without an error.
	Limit int
}

// A page can hold fewer items than requested while more pages follow, so use NextCursor, not the item count, to detect the last page.
type Page[T any] struct {
	Items []*T
	// NextCursor is nil on the last page.
	NextCursor *string
}
