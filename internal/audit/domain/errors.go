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

// ErrUnstorable is data the database refuses for what it is, such as a NUL or a text over a limit: writing it again never
// helps.
var ErrUnstorable = errors.New("the database refuses the data")

// ErrArchiveObjectDiffers is an archive key that already holds other bytes than the ones being archived.
var ErrArchiveObjectDiffers = errors.New("archive object exists with other content")
