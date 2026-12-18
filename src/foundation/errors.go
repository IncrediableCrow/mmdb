package foundation

import "errors"

type Kind string

const (
	InvalidConfiguration  Kind = "invalid_configuration"
	UnsupportedCapability Kind = "unsupported_capability"
	IncompatibleVersion   Kind = "incompatible_version"
	IncompatibleABI       Kind = "incompatible_abi"
	TemporaryUnavailable  Kind = "temporary_unavailability"
	QuorumUnavailable     Kind = "quorum_unavailable"
	UnknownOutcome        Kind = "unknown_transaction_outcome"
	UnknownCommandOutcome Kind = "unknown_command_outcome"
	StorageFailure        Kind = "storage_failure"
	InvalidIdentity       Kind = "invalid_identity"
	StaleState            Kind = "stale_state"
	IntegrityViolation    Kind = "integrity_violation"
	Internal              Kind = "internal_error"
)

type Error struct {
	Kind      Kind
	Operation string
	cause     error
}

// Error оставляет исходную причину для Unwrap и исключает её из общего текста.
func (e *Error) Error() string { return e.Operation + ": " + string(e.Kind) }
func (e *Error) Unwrap() error { return e.cause }

func Wrap(kind Kind, operation string, cause error) error {
	return &Error{Kind: kind, Operation: operation, cause: cause}
}

func Classify(err error) Kind {
	if err == nil {
		return ""
	}
	var classified *Error
	if errors.As(err, &classified) {
		return classified.Kind
	}
	return Internal
}
