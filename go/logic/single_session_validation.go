package logic

import (
	"context"
	"fmt"
	"strings"

	"github.com/github/gh-ost/go/base"
	"github.com/github/gh-ost/go/mysql"
	"github.com/hashicorp/go-version"
)

var singleSessionMinVersion = version.Must(version.NewVersion("8.0.13"))

// validateSingleSessionCutOver deliberately gates the experimental path rather
// than silently selecting it on servers where the older protocol still works.
func (mgtr *Migrator) validateSingleSessionCutOver() error {
	c := mgtr.migrationContext
	if c.CutOverType != base.CutOverSingleSession {
		return nil
	}
	serverVersion, err := version.NewVersion(c.ApplierMySQLVersion)
	// Compare the release number: MySQL appends packaging suffixes such as
	// -commercial and -0ubuntu0. MariaDB has a different version scheme.
	if err != nil || mysql.IsMariaDB(c.ApplierMySQLVersion) || serverVersion.Core().LessThan(singleSessionMinVersion) {
		return fmt.Errorf("--cut-over=single-session requires MySQL 8.0.13 or newer; applier reports %q", c.ApplierMySQLVersion)
	}
	if !strings.EqualFold(c.TableEngine, "InnoDB") {
		return fmt.Errorf("--cut-over=single-session requires InnoDB; original table engine is %q", c.TableEngine)
	}
	if len(c.Triggers) != 0 && !c.IncludeTriggers {
		return fmt.Errorf("--cut-over=single-session requires --include-triggers for original table triggers")
	}
	return nil
}

// Validate the altered destination too: an ALTER can change engine or introduce
// foreign keys even when the original passed normal inspection. Concurrent DDL
// on migration artifacts remains unsupported.
func (mgtr *Migrator) validateSingleSessionCutOverTables(ctx context.Context) error {
	c := mgtr.migrationContext
	if c.CutOverType != base.CutOverSingleSession || c.Noop {
		return nil
	}
	for _, name := range []string{c.OriginalTableName, c.GetGhostTableName()} {
		var engine, tableType string
		if err := mgtr.applier.db.QueryRowContext(ctx, `SELECT ENGINE, TABLE_TYPE FROM information_schema.tables WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?`, c.DatabaseName, name).Scan(&engine, &tableType); err != nil {
			return fmt.Errorf("single-session inspect %s: %w", name, err)
		}
		if tableType != "BASE TABLE" || !strings.EqualFold(engine, "InnoDB") {
			return fmt.Errorf("single-session requires InnoDB base tables; %s is %s/%s", name, tableType, engine)
		}
		// CREATE TABLE LIKE omits outgoing foreign keys. With --discard-foreign-keys
		// only the original may retain them; LOCK TABLES implicitly locks its
		// referenced parents. Incoming references and ghost FKs remain unsupported.
		allowOutgoing := c.DiscardForeignKeys && name == c.OriginalTableName
		var foreignKeys, triggers int
		if err := mgtr.applier.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.key_column_usage WHERE (TABLE_SCHEMA = ? AND TABLE_NAME = ? AND REFERENCED_TABLE_NAME IS NOT NULL AND ?) OR (REFERENCED_TABLE_SCHEMA = ? AND REFERENCED_TABLE_NAME = ?)`, c.DatabaseName, name, !allowOutgoing, c.DatabaseName, name).Scan(&foreignKeys); err != nil {
			return err
		}
		if err := mgtr.applier.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.triggers WHERE EVENT_OBJECT_SCHEMA = ? AND EVENT_OBJECT_TABLE = ?`, c.DatabaseName, name).Scan(&triggers); err != nil {
			return err
		}
		if foreignKeys != 0 {
			return fmt.Errorf("single-session does not support foreign keys on %s", name)
		}
		if triggers != 0 {
			if name != c.OriginalTableName {
				return fmt.Errorf("single-session destination %s already has triggers; replay would fire them again", name)
			}
			if !c.IncludeTriggers {
				return fmt.Errorf("single-session requires --include-triggers for triggers on %s", name)
			}
		}
	}
	return nil
}
