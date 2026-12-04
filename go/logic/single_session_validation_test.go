package logic

import (
	"context"
	gosql "database/sql"
	"database/sql/driver"
	"testing"

	"github.com/github/gh-ost/go/base"
	"github.com/github/gh-ost/go/mysql"
	"github.com/stretchr/testify/require"
)

func TestSingleSessionForeignKeyValidation(t *testing.T) {
	for _, tc := range []struct {
		name, table                      string
		discard, skip, outgoing, allowed bool
	}{
		{name: "discard original outgoing", table: "items", discard: true, outgoing: true, allowed: true},
		{name: "reject original outgoing by default", table: "items", outgoing: true},
		{name: "discard cannot allow incoming", table: "items", discard: true},
		{name: "discard cannot allow ghost outgoing", table: "_items_gho", discard: true, outgoing: true},
		{name: "skip checks cannot bypass actual incoming references", table: "items", skip: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newSingleSessionDrainMigrator(t)
			c := m.migrationContext
			c.DatabaseName, c.OriginalTableName = "testdb", "items"
			c.DiscardForeignKeys, c.SkipForeignKeyChecks = tc.discard, tc.skip
			var steps []singleSessionStep
			for _, table := range []string{"items", "_items_gho"} {
				checkOutgoing := !(tc.discard && table == "items")
				count := int64(0)
				if table == tc.table && (!tc.outgoing || checkOutgoing) {
					count = 1
				}
				steps = append(steps,
					singleSessionStep{contains: "information_schema.tables", columns: []string{"ENGINE", "TABLE_TYPE"}, warnings: [][][]driver.Value{{{"InnoDB", "BASE TABLE"}}}},
					singleSessionStep{contains: "REFERENCED_TABLE_NAME IS NOT NULL AND ?", columns: []string{"COUNT(*)"}, warnings: [][][]driver.Value{{{count}}}, check: func(_ context.Context, args []driver.NamedValue) {
						require.Equal(t, checkOutgoing, args[2].Value)
						require.Equal(t, c.DatabaseName, args[3].Value)
						require.Equal(t, table, args[4].Value, "incoming references must always be checked")
					}},
					singleSessionStep{contains: "information_schema.triggers", columns: []string{"COUNT(*)"}, warnings: [][][]driver.Value{{{int64(0)}}}},
				)
				if count != 0 {
					break
				}
			}
			d := &singleSessionDriver{t: t, steps: steps}
			m.applier.db = gosql.OpenDB(d)
			defer m.applier.db.Close()
			err := m.validateSingleSessionCutOverTables(context.Background())
			if tc.allowed {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "does not support foreign keys")
			}
			require.Empty(t, d.steps)
		})
	}
}

func TestSingleSessionTriggerValidation(t *testing.T) {
	for _, tc := range []struct {
		name, triggerTable      string
		include, revert, resume bool
		wantError               string
	}{
		{name: "source included", triggerTable: "items", include: true},
		{name: "source requires include", triggerTable: "items", wantError: "requires --include-triggers"},
		{name: "destination cannot fire during replay", triggerTable: "_items_gho", include: true, wantError: "replay would fire them again"},
		{name: "resume destination cannot fire during replay", triggerTable: "_items_gho", include: true, resume: true, wantError: "replay would fire them again"},
		{name: "revert retained destination cannot fire during replay", triggerTable: "_items_del", include: true, revert: true, wantError: "replay would fire them again"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newSingleSessionDrainMigrator(t)
			c := m.migrationContext
			c.DatabaseName, c.OriginalTableName, c.OldTableName = "testdb", "items", "_items_del"
			c.IncludeTriggers, c.Revert, c.Resume = tc.include, tc.revert, tc.resume
			var steps []singleSessionStep
			for _, table := range []string{c.OriginalTableName, c.GetGhostTableName()} {
				count := int64(0)
				if table == tc.triggerTable {
					count = 1
				}
				steps = append(steps,
					singleSessionStep{contains: "information_schema.tables", columns: []string{"ENGINE", "TABLE_TYPE"}, warnings: [][][]driver.Value{{{"InnoDB", "BASE TABLE"}}}},
					singleSessionStep{contains: "information_schema.key_column_usage", columns: []string{"COUNT(*)"}, warnings: [][][]driver.Value{{{int64(0)}}}},
					singleSessionStep{contains: "information_schema.triggers", columns: []string{"COUNT(*)"}, warnings: [][][]driver.Value{{{count}}}},
				)
				if count != 0 && tc.wantError != "" {
					break
				}
			}
			d := &singleSessionDriver{t: t, steps: steps}
			m.applier.db = gosql.OpenDB(d)
			defer m.applier.db.Close()
			err := m.validateSingleSessionCutOverTables(context.Background())
			if tc.wantError == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantError)
			}
			require.Empty(t, d.steps)
		})
	}
}

func TestSingleSessionRevertUsesRetainedTable(t *testing.T) {
	m := newSingleSessionDrainMigrator(t)
	c := m.migrationContext
	c.DatabaseName, c.OriginalTableName = "testdb", "items"
	c.Revert, c.OldTableName = true, "_items_saved_del"
	var steps []singleSessionStep
	for _, table := range []string{"items", "_items_saved_del"} {
		check := func(_ context.Context, args []driver.NamedValue) {
			require.Equal(t, "testdb", args[0].Value)
			require.Equal(t, table, args[1].Value)
		}
		steps = append(steps,
			singleSessionStep{contains: "information_schema.tables", columns: []string{"ENGINE", "TABLE_TYPE"}, warnings: [][][]driver.Value{{{"InnoDB", "BASE TABLE"}}}, check: check},
			singleSessionStep{contains: "information_schema.key_column_usage", columns: []string{"COUNT(*)"}, warnings: [][][]driver.Value{{{int64(0)}}}, check: check},
			singleSessionStep{contains: "information_schema.triggers", columns: []string{"COUNT(*)"}, warnings: [][][]driver.Value{{{int64(0)}}}, check: check},
		)
	}
	d := &singleSessionDriver{t: t, steps: steps}
	m.applier.db = gosql.OpenDB(d)
	defer m.applier.db.Close()
	require.NoError(t, m.validateSingleSessionCutOverTables(context.Background()))
	require.Empty(t, d.steps)

	owner, _ := newSingleSessionTestOwner(t,
		singleSessionStep{contains: "LOCK /* gh-ost */ TABLES `testdb`.`items` WRITE, `testdb`.`_items_saved_del` WRITE"},
		singleSessionStep{contains: "RENAME /* gh-ost */ TABLE `testdb`.`items` TO `testdb`.`_items_rev_del`, `testdb`.`_items_saved_del` TO `testdb`.`items`"},
		singleSessionStep{contains: "UNLOCK TABLES"},
	)
	owner.applier.migrationContext.Revert = true
	owner.applier.migrationContext.OldTableName = c.OldTableName
	require.NoError(t, owner.Lock(context.Background()))
	require.NoError(t, owner.Rename(context.Background()))
	require.NoError(t, owner.Close())
}

func TestSingleSessionVersionAndModeGate(t *testing.T) {
	for _, tc := range []struct {
		version   string
		supported bool
	}{
		{"8.0.12", false},
		{"8.0.13", true},
		{"8.0.13-commercial", true},
		{"8.0.13-0ubuntu0.18.04.1", true},
		{"8.0.42", true},
		{"8.4.7", true},
		{"8.4.8-commercial", true},
		{"9.0.1", true},
		{"5.7.44", false},
		{"8.0.0", false},
		{"10.11.18-MariaDB", false},
		{"5.5.5-10.11.18-MariaDB", false},
		{"8.4.7-MariaDB", false},
		{"", false},
		{"unknown", false},
		{"8.0.x", false},
	} {
		t.Run(tc.version, func(t *testing.T) {
			c := base.NewMigrationContext()
			c.CutOverType = base.CutOverSingleSession
			c.ApplierMySQLVersion = tc.version
			c.TableEngine = "InnoDB"
			err := NewMigrator(c, "").validateSingleSessionCutOver()
			if tc.supported {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "requires MySQL 8.0.13 or newer")
			}
			for _, mode := range []base.CutOver{base.CutOverAtomic, base.CutOverTwoStep} {
				c.CutOverType = mode
				require.NoError(t, NewMigrator(c, "").validateSingleSessionCutOver(), "other modes must keep their version support")
			}
		})
	}
	for _, tc := range []struct {
		name string
		set  func(*base.MigrationContext)
	}{
		{"non-InnoDB", func(c *base.MigrationContext) { c.TableEngine = "MyISAM" }},
		{"triggers", func(c *base.MigrationContext) { c.Triggers = []mysql.Trigger{{}} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := base.NewMigrationContext()
			c.CutOverType = base.CutOverSingleSession
			c.ApplierMySQLVersion = "8.4.7"
			c.TableEngine = "InnoDB"
			tc.set(c)
			m := NewMigrator(c, "")
			require.Error(t, m.validateSingleSessionCutOver())
			c.CutOverType = base.CutOverAtomic
			require.NoError(t, m.validateSingleSessionCutOver(), "default mode must not inherit experimental restrictions")
		})
	}
	for _, tc := range []struct {
		name string
		set  func(*base.MigrationContext)
	}{
		{"test-on-replica", func(c *base.MigrationContext) { c.TestOnReplica = true }},
		{"migrate-on-replica", func(c *base.MigrationContext) { c.MigrateOnReplica = true }},
		{"revert", func(c *base.MigrationContext) { c.Revert = true }},
		{"resume/checkpoint", func(c *base.MigrationContext) { c.Resume = true; c.Checkpoint = true }},
		{"include-triggers-without-triggers", func(c *base.MigrationContext) { c.IncludeTriggers = true }},
		{"include-triggers", func(c *base.MigrationContext) { c.IncludeTriggers = true; c.Triggers = []mysql.Trigger{{}} }},
		{"skip-foreign-key-checks", func(c *base.MigrationContext) { c.SkipForeignKeyChecks = true }},
		{"discard-foreign-keys", func(c *base.MigrationContext) { c.DiscardForeignKeys = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := base.NewMigrationContext()
			c.CutOverType = base.CutOverSingleSession
			c.ApplierMySQLVersion = "8.4.7"
			c.TableEngine = "InnoDB"
			tc.set(c)
			require.NoError(t, NewMigrator(c, "").validateSingleSessionCutOver())
		})
	}
}
