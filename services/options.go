package services

// applyOptions builds an options struct by applying the given functional options in order.
func applyOptions[O any](ops []func(*O)) O {
	var options O
	for _, op := range ops {
		op(&options)
	}

	return options
}
