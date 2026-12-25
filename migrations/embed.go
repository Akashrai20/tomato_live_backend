package migrations

import "embed"

// FS embeds forward-only SQL migrations.
//
//go:embed *.sql
var FS embed.FS
