package discovery

import "log/slog"

// discard receives the messages of a book without a logger.
var discard = slog.New(slog.DiscardHandler)

// log returns the logger of the book. It is never nil.
func (b *Book) log() *slog.Logger {
	if b.logger == nil {
		return discard
	}
	return b.logger
}
