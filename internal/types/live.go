package types

import "errors"

var ErrLiveProtected = errors.New("retained checkpoint is protected by Live publication")
