//go:build !windows

package bifaci

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TEST25081: a cartridge that started a helper of its own, which holds its
// output open, is reported as soon as another is: one that answers wrongly at
// once, one that never answers at the limit, each with what it wrote. The helper
// is stopped with it.
func Test25081_a_broken_cartridges_helper_does_not_hold_its_report_back(t *testing.T) {
	limit := 2 * time.Second
	for says, atMost := range map[string]time.Duration{"echo nonsense": limit, "true": 2 * limit} {
		t.Run(says, func(t *testing.T) {
			root := t.TempDir()
			cartridgeJSON := devCartridgeJSON("nightly", 1)
			installFixture(t, root, "dev", "nightly", "cart", "1.0.0", &cartridgeJSON, "cart")
			entry := filepath.Join(root, "dev", fmt.Sprintf("v%d", CartridgeRegistryVersion), "nightly", "cart", "1.0.0", "cart")
			kept := filepath.Join(root, "helper")
			script := fmt.Sprintf("#!/bin/sh\nsleep 300 &\necho $! > '%s'\necho 'no model file' >&2\n%s\nwait\n", kept, says)
			require.NoError(t, os.WriteFile(entry, []byte(script), 0o755))

			began := time.Now()
			found, err := discoverWithin(root, nightlyDevIdentity(), limit)
			require.NoError(t, err)
			assert.Less(t, time.Since(began), atMost, "its helper holds it back")
			expectIncompatible(t, found, CartridgeAttachmentErrorKindHandshakeFailed)
			assert.Contains(t, found[0].Error.Message, "no model file")

			written, err := os.ReadFile(kept)
			require.NoError(t, err)
			helper, err := strconv.Atoi(strings.TrimSpace(string(written)))
			require.NoError(t, err)
			assert.Eventually(t, func() bool { return syscall.Kill(helper, 0) == syscall.ESRCH }, limit, 50*time.Millisecond, "its helper is left running")
		})
	}
}
