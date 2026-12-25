// SPDX-License-Identifier: Apache-2.0

package server

import (
	"net/http"
	"strings"
)

func requestedIdempotencyKey(w http.ResponseWriter, r *http.Request, logger apiLogger) (string, bool) {
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 {
		writeError(w, r, logger, http.StatusBadRequest, "exactly one Idempotency-Key is required")
		return "", false
	}
	key := keys[0]
	if strings.TrimSpace(key) != key || strings.ContainsRune(key, '\x00') || len(key) < 1 || len(key) > 200 {
		writeError(w, r, logger, http.StatusBadRequest, "Idempotency-Key must contain 1 to 200 bytes")
		return "", false
	}
	return key, true
}
