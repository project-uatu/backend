// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/project-uatu/backend/internal/config"
)

func TestStoreOptionsIncludesCommitMaxRepos(t *testing.T) {
	options := storeOptions(config.Config{CommitMaxRepos: 7})
	if options.CommitMaxRepos != 7 {
		t.Errorf("CommitMaxRepos = %d, want 7", options.CommitMaxRepos)
	}
}
