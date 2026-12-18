package domain

import (
	"errors"

	"github.com/kumi-blocks/kiroku/internal/errcodes"
)

var (
	ErrInvalidSettings    = errcodes.InvalidSettings
	ErrExportNotReady     = errcodes.ExportNotReady
	ErrExportExpired      = errcodes.ExportExpired
	ErrExportsUnavailable = errcodes.ExportsUnavailable
)

// ErrArchiveObjectDiffers is an archive key that already holds other bytes than the ones being archived.
var ErrArchiveObjectDiffers = errors.New("archive object exists with other content")
