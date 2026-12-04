package logic

import (
	"testing"

	"github.com/github/gh-ost/go/base"
	"github.com/stretchr/testify/require"
)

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
		{"test-on-replica", func(c *base.MigrationContext) { c.TestOnReplica = true }},
		{"migrate-on-replica", func(c *base.MigrationContext) { c.MigrateOnReplica = true }},
		{"revert", func(c *base.MigrationContext) { c.Revert = true }},
		{"triggers", func(c *base.MigrationContext) { c.IncludeTriggers = true }},
		{"skip-foreign-key-checks", func(c *base.MigrationContext) { c.SkipForeignKeyChecks = true }},
		{"discard-foreign-keys", func(c *base.MigrationContext) { c.DiscardForeignKeys = true }},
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
	c := base.NewMigrationContext()
	c.CutOverType = base.CutOverSingleSession
	c.ApplierMySQLVersion = "8.4.7"
	c.TableEngine = "InnoDB"
	c.Resume = true
	c.Checkpoint = true
	require.NoError(t, NewMigrator(c, "").validateSingleSessionCutOver(), "resume/checkpoints use durable recovery guard, not blanket rejection")
}
