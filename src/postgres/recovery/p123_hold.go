//go:build !mmdb_archive_transfer_fixture

package recovery

import "context"

func p123BeforeRestoreSuffix(context.Context) error { return nil }
