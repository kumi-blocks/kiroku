package domain

import (
	"github.com/kumi-blocks/kiroku/internal/errcodes"
)

var (
	ErrInvalidSettings    = errcodes.InvalidSettings
	ErrExportNotReady     = errcodes.ExportNotReady
	ErrExportExpired      = errcodes.ExportExpired
	ErrExportsUnavailable = errcodes.ExportsUnavailable
)
