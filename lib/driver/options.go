package driver

type PrepareBatchOptions struct {
	ReleaseConnection bool
	CloseOnFlush      bool
	FlushIntervalRows int
}

type PrepareBatchOption func(options *PrepareBatchOptions)

// WithReleaseConnection releases the underlying connection back to the pool immediately after PrepareBatch.
//
// This is useful for long-lived batches that should not hold a connection open between Flush/Send calls.
// The driver will reacquire a connection when it needs to transmit data.
func WithReleaseConnection() PrepareBatchOption {
	return func(options *PrepareBatchOptions) {
		options.ReleaseConnection = true
	}
}

// WithCloseOnFlush closes the current INSERT and releases the connection whenever Flush is executed.
//
// This can be used to send data incrementally without keeping a server-side INSERT open.
func WithCloseOnFlush() PrepareBatchOption {
	return func(options *PrepareBatchOptions) {
		options.CloseOnFlush = true
	}
}

// WithFlushIntervalRows automatically flushes a native batch after n appended rows.
// The INSERT remains open until Send. A zero value disables automatic flushing.
// HTTP batches ignore this option because Flush is a no-op for HTTP.
// This option cannot be combined with WithCloseOnFlush for native batches.
// If automatic flushing fails, the batch must be discarded; retrying Append cannot recover it.
func WithFlushIntervalRows(n int) PrepareBatchOption {
	return func(options *PrepareBatchOptions) {
		options.FlushIntervalRows = n
	}
}
