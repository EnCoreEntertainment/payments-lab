// Package migrations embeds SQL migration files so that all binaries can run
// migrations without depending on the working directory or a migrations volume.
package migrations

import "embed"

// FS contains all *.sql migration files of the project.
//
//go:embed *.sql
var FS embed.FS
