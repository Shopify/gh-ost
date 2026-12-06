/*
   Copyright 2026 GitHub Inc.
	 See https://github.com/github/gh-ost/blob/master/LICENSE
*/

package mysql

import (
	version "github.com/hashicorp/go-version"
)

// renameUnderLockTablesMinVersion is the first MySQL version that allows RENAME TABLE under LOCK TABLES
var renameUnderLockTablesMinVersion = version.Must(version.NewVersion("8.0.13"))

// SupportsRenameUnderLockTables reports whether the server version allows RENAME TABLE under LOCK TABLES
func SupportsRenameUnderLockTables(mysqlVersion string) bool {
	if IsMariaDB(mysqlVersion) {
		return false
	}
	vs, err := version.NewVersion(mysqlVersion)
	if err != nil {
		return false
	}
	// Compare the numeric core only, so "8.0.13-4" isn't read as a pre-release of 8.0.13
	return vs.Core().GreaterThanOrEqual(renameUnderLockTablesMinVersion)
}
