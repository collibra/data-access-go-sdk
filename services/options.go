package services

func applyOptions[O any](ops []func(*O)) O {
	var options O
	for _, op := range ops {
		op(&options)
	}

	return options
}
