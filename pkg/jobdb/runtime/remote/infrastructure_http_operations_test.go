package remote

type infrastructureBodyFailure struct{ err error }

func (r infrastructureBodyFailure) Read([]byte) (int, error) { return 0, r.err }
