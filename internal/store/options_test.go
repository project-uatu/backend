// SPDX-License-Identifier: Apache-2.0

package store

import "testing"

func TestOpen_usesConfiguredCommitMaxRepos(t *testing.T) {
	options, cleanup := testDatabase(t)
	defer cleanup()
	options.CommitMaxRepos = 2
	s := openTestStore(t, options)
	if s.commitMaxRepos != 2 {
		t.Errorf("commitMaxRepos = %d, want 2", s.commitMaxRepos)
	}
}
