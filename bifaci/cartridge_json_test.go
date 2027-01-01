package bifaci

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TEST6726: CartridgeJson with FabricManifestVersion=0 (zero value) is absent on the wire.
func Test6726_cartridge_json_fabric_manifest_version_zero_round_trip(t *testing.T) {
	url := "https://registry.example.com"
	cj := CartridgeJson{
		Name:                  "testcartridge",
		Version:               "1.0.0",
		Channel:               "release",
		RegistryURL:           &url,
		Entry:                 "testcartridge",
		InstalledAt:           "2026-01-01T00:00:00Z",
		FabricManifestVersion: 0,
	}

	data, err := json.Marshal(cj)
	require.NoError(t, err)
	jsonStr := string(data)

	assert.NotContains(t, jsonStr, "fabric_manifest_version",
		"fabric_manifest_version must be absent when zero, got: %s", jsonStr)

	// registry_url must always be present even when non-nil
	assert.Contains(t, jsonStr, `"registry_url"`)

	// Round-trip via UnmarshalJSON: cannot use directly since it validates entry point,
	// so just confirm the json.Unmarshal path via the rawCartridgeJson alias path works.
	var raw map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data, &raw))
	_, present := raw["fabric_manifest_version"]
	assert.False(t, present, "fabric_manifest_version must not appear in serialized JSON when zero")
}

// TEST6727: CartridgeJson with FabricManifestVersion>0 round-trips the value correctly.
func Test6727_cartridge_json_fabric_manifest_version_nonzero_round_trip(t *testing.T) {
	url := "https://registry.example.com"
	cj := CartridgeJson{
		Name:                  "testcartridge",
		Version:               "1.0.0",
		Channel:               "release",
		RegistryURL:           &url,
		Entry:                 "testcartridge",
		InstalledAt:           "2026-01-01T00:00:00Z",
		FabricManifestVersion: 7,
	}

	data, err := json.Marshal(cj)
	require.NoError(t, err)
	jsonStr := string(data)

	assert.True(t, strings.Contains(jsonStr, `"fabric_manifest_version":7`),
		"fabric_manifest_version must be 7 in JSON, got: %s", jsonStr)

	// Unmarshal back via the type alias path (rawCartridgeJson) by unmarshaling into
	// a fresh CartridgeJson. We bypass ReadCartridgeJsonFromDir (which requires a real
	// file system) by using json.Unmarshal directly — this exercises the rawCartridgeJson
	// alias code path in UnmarshalJSON.
	type rawCartridgeJson CartridgeJson
	var raw rawCartridgeJson
	require.NoError(t, json.Unmarshal(data, &raw))
	assert.Equal(t, uint32(7), raw.FabricManifestVersion,
		"FabricManifestVersion must survive unmarshal round-trip")
}

// TEST7153: `installed_at` is a real RFC3339 UTC timestamp, at known epoch
// instants and at the instants that break naive date arithmetic — a leap day,
// the day after one, and a century year that is NOT a leap year. Emitting a
// bare epoch count with a `Z` appended would satisfy "some string ending in Z"
// and satisfy nothing else; every reader and every fixture in the tree treats
// this field as a parseable timestamp.
func Test7153_install_timestamp_is_rfc3339_utc(t *testing.T) {
	for _, tc := range []struct {
		secs int64
		want string
	}{
		{0, "1970-01-01T00:00:00Z"},
		{1_000_000_000, "2001-09-09T01:46:40Z"},
		// 2024-02-29 — a leap day in a leap year divisible by 4.
		{1_709_164_800, "2024-02-29T00:00:00Z"},
		// The instant after it: the rollover a naive +1 gets wrong.
		{1_709_251_199, "2024-02-29T23:59:59Z"},
		// 2100-03-01 — 2100 is divisible by 100 but not 400, so it has NO
		// Feb 29. A leap rule of "divisible by 4" lands a day early.
		{4_107_542_400, "2100-03-01T00:00:00Z"},
	} {
		assert.Equal(t, tc.want, formatRFC3339UTC(tc.secs), "epoch %d", tc.secs)
	}

	// The live producer emits the same shape, and a plausible present instant —
	// a broken epoch-to-civil conversion typically lands in 1970 or the far
	// future rather than producing a malformed string.
	now := InstallTimestampNow()
	require.Len(t, now, 20, "not RFC3339-shaped: %s", now)
	assert.True(t, strings.HasSuffix(now, "Z"), "not UTC-marked: %s", now)
	parsed, err := time.Parse("2006-01-02T15:04:05Z", now)
	require.NoError(t, err, "not parseable as RFC3339: %s", now)
	assert.True(t, parsed.Year() >= 2020 && parsed.Year() < 2200,
		"the current year came out as %d: %s", parsed.Year(), now)
}

// TEST1514: the provenance vocabulary grows with installers. A workspace
// build install parses to its named constant; a spelling this build does not
// know parses, is preserved VERBATIM, round-trips, and is not `bundle` (the
// one semantic value) — an unknown telemetry hint can never fail the
// cartridge.json parse and take the cartridge down with it. Go's string
// type is tolerant by construction; this pins that property so a future
// "validate against the constants" refactor cannot reintroduce the closed
// vocabulary that bricked installs elsewhere.
func Test1514_install_source_vocabulary_tolerance(t *testing.T) {
	base := `{
		"name": "candlecartridge",
		"version": "1.227.800",
		"channel": "nightly",
		"registry_url": "https://cartridges-staging.machinefabric.com/v1/manifest",
		"entry": "candlecartridge",
		"installed_at": "2026-08-14T22:26:59Z",
		"installed_from": "%s",
		"fabric_manifest_version": 4
	}`

	// A drifted installer's spelling is tolerated but NOT blessed: the
	// protocol's vocabulary is registry/dev/bundle/app_installer, and a
	// writer's mistake never becomes a constant.
	var built CartridgeJson
	require.NoError(t, json.Unmarshal([]byte(fmt.Sprintf(base, "build")), &built))
	require.NotNil(t, built.InstalledFrom)
	assert.Equal(t, CartridgeInstallSource("build"), *built.InstalledFrom)

	var unknown CartridgeJson
	require.NoError(t, json.Unmarshal([]byte(fmt.Sprintf(base, "quantum_courier")), &unknown),
		"an unknown provenance spelling must never fail the parse")
	require.NotNil(t, unknown.InstalledFrom)
	assert.Equal(t, CartridgeInstallSource("quantum_courier"), *unknown.InstalledFrom)
	assert.NotEqual(t, CartridgeInstallSourceBundle, *unknown.InstalledFrom)

	rewritten, err := json.Marshal(unknown)
	require.NoError(t, err)
	assert.Contains(t, string(rewritten), `"installed_from":"quantum_courier"`,
		"unknown spellings round-trip verbatim")
}

// TEST11765: the executable check is not asked on Windows.
//
// NTFS has no execute bit — Go reports 0666 for every ordinary file — so a
// mode check refused every cartridge there, always, with "entry point is not
// executable" about a file that runs perfectly well. The Rust reference guards
// this with #[cfg(unix)]; the mirrors follow the reference.
func Test11765_the_executable_bit_is_a_unix_question(t *testing.T) {
	dir := t.TempDir()
	entry := filepath.Join(dir, "cartridge.py")
	// 0644: readable, and not executable by anybody. On Unix that is a
	// refusal; on Windows it is what every file looks like.
	if err := os.WriteFile(entry, []byte("#!/usr/bin/env python3\n"), 0o644); err != nil {
		t.Fatalf("writing the entry point: %v", err)
	}
	jsonPath := filepath.Join(dir, "cartridge.json")
	body := `{"schema_version":1,"name":"greeter","version":"0.1.0",` +
		`"entry":"cartridge.py","registry_url":null,` +
		`"installed_from":"build","fabric_manifest_version":1}`
	if err := os.WriteFile(jsonPath, []byte(body), 0o644); err != nil {
		t.Fatalf("writing cartridge.json: %v", err)
	}

	_, err := ReadCartridgeJsonFromDir(dir, RegistryFolder{})
	if runtime.GOOS == "windows" {
		if err != nil {
			t.Fatalf("a non-executable mode must not refuse a cartridge on Windows, "+
				"where no file has one: %v", err)
		}
		return
	}
	var cartridgeErr *CartridgeJsonError
	if !errors.As(err, &cartridgeErr) ||
		cartridgeErr.Kind != CartridgeJsonErrorEntryPointNotExecutable {
		t.Fatalf("on %s a non-executable entry point must be refused, got %v",
			runtime.GOOS, err)
	}
}

// TEST7452: the interpreter a dev install records is held to what it is: an
// absolute path to an interpreter that is there, in a dev install. One that is
// gone says to install again; a relative one, or one in a registry's install
// (whose entry is the program its registry signed), is refused, naming the
// field.
func Test7452_a_recorded_interpreter_is_held_to_a_dev_install_and_an_absolute_path_that_is_there(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "cartridge.py"), []byte("print('manifest')\n"), 0o755))
	interpreter := filepath.Join(dir, "python")
	require.NoError(t, os.WriteFile(interpreter, []byte("#!/bin/sh\n"), 0o755))
	const anchor = "https://cartridges.machinefabric.com"
	registry := RegistryFolder{Charter: &Charter{Anchor: anchor, Kind: RegistryKindCartridges, Slug: "machinefabric"}}
	write := func(interpreter string, registryURL *string) {
		dev := CartridgeInstallSourceDev
		cj := CartridgeJson{
			Name: "tagger", Version: "0.1.0", Channel: "nightly", RegistryURL: registryURL,
			Entry: "cartridge.py", InstalledAt: "2026-12-15T00:00:00Z", InstalledFrom: &dev,
			Interpreter: interpreter,
		}
		require.NoError(t, cj.WriteToDir(dir))
	}
	kind := func(err error) CartridgeJsonErrorKind {
		var cartridgeErr *CartridgeJsonError
		require.True(t, errors.As(err, &cartridgeErr), "a cartridge.json error: %v", err)
		return cartridgeErr.Kind
	}

	write(interpreter, nil)
	loaded, err := ReadCartridgeJsonFromDir(dir, RegistryFolder{})
	require.NoError(t, err)
	assert.Equal(t, interpreter, loaded.Interpreter)

	write("python3", nil)
	_, err = ReadCartridgeJsonFromDir(dir, RegistryFolder{})
	assert.Equal(t, CartridgeJsonErrorInterpreterNotAbsolute, kind(err), "%v", err)

	write(filepath.Join(dir, "gone", "python"), nil)
	_, err = ReadCartridgeJsonFromDir(dir, RegistryFolder{})
	assert.Equal(t, CartridgeJsonErrorInterpreterMissing, kind(err), "%v", err)
	assert.Contains(t, err.Error(), "capdag dev install")

	registryURL := anchor
	write(interpreter, &registryURL)
	_, err = ReadCartridgeJsonFromDir(dir, registry)
	assert.Equal(t, CartridgeJsonErrorInterpreterNotDev, kind(err), "%v", err)
}

// TEST1246: an entry outside the cartridge's folder is refused, named outright or
// reached by a link: the folder's hash would not cover the program.
func Test1246_read_from_dir_rejects_path_escape(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("links need a privilege on Windows")
	}
	root := t.TempDir()
	dir := filepath.Join(root, "1.0.0")
	require.NoError(t, os.Mkdir(dir, 0o755))
	outside := filepath.Join(root, "outside")
	require.NoError(t, os.WriteFile(outside, []byte("#!/bin/sh\n"), 0o755))
	require.NoError(t, os.Symlink(outside, filepath.Join(dir, "linked")))
	for _, entry := range []string{"../outside", "linked"} {
		declared := strings.Replace(devCartridgeJSON("nightly", 1), `"entry":"cart"`, fmt.Sprintf(`"entry":%q`, entry), 1)
		require.NoError(t, os.WriteFile(filepath.Join(dir, "cartridge.json"), []byte(declared), 0o644))
		_, err := ReadCartridgeJsonFromDir(dir, RegistryFolder{})
		var refused *CartridgeJsonError
		require.ErrorAs(t, err, &refused, entry)
		assert.Equal(t, CartridgeJsonErrorEntryPathEscape, refused.Kind, "%s: %v", entry, err)
	}
}

// TEST25327: hashing a cartridge's folder never holds a file of it in memory,
// however large it is: a file of 64 MiB is read for less than a quarter of it,
// and the hash covers all of it.
func Test25327_hashing_a_cartridge_never_holds_a_file_in_memory(t *testing.T) {
	const size = 64 * 1024 * 1024
	dir := t.TempDir()
	piece := make([]byte, 1024*1024)
	for i := range piece {
		piece[i] = byte(i % 251)
	}
	file, err := os.Create(filepath.Join(dir, "binary"))
	require.NoError(t, err)
	expected := sha256.New()
	expected.Write([]byte("binary"))
	for written := 0; written < size; written += len(piece) {
		_, err = file.Write(piece)
		require.NoError(t, err)
		expected.Write(piece)
	}
	require.NoError(t, file.Close())

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	hash, err := HashCartridgeDirectory(dir)
	runtime.ReadMemStats(&after)
	require.NoError(t, err)
	assert.Equal(t, hex.EncodeToString(expected.Sum(nil)), hash)
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(size/4), "memory taken to hash a file of %d bytes", size)
}
