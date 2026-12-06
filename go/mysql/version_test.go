/*
   Copyright 2026 GitHub Inc.
	 See https://github.com/github/gh-ost/blob/master/LICENSE
*/

package mysql

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSupportsRenameUnderLockTables(t *testing.T) {
	tests := []struct {
		version  string
		expected bool
	}{
		{"5.7.44", false},
		{"5.7.44-log", false},
		{"8.0.12", false},
		{"8.0.12-log", false},
		{"8.0.13", true},
		{"8.0.13-log", true},
		{"8.0.13-4", true},
		{"8.0.42", true},
		{"8.0.42-0ubuntu0.22.04.1", true},
		{"8.4.6", true},
		{"9.4.0", true},
		{"10.11.8-MariaDB", false},
		{"11.4.8-MariaDB-ubu2404-log", false},
		{"8.0.mysql_aurora.3.04.0", false},
		{"", false},
	}
	for _, test := range tests {
		t.Run(test.version, func(t *testing.T) {
			require.Equal(t, test.expected, SupportsRenameUnderLockTables(test.version))
		})
	}
}
