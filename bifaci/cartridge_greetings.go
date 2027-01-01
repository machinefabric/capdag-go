package bifaci

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// Greetings are what the cartridges a host started for it said they can do, or
// why one said nothing: what is known of a cartridge is not asked of it again. Each
// is kept for the bytes of its folder and how it is started, in a file of the
// host's own data when it has a folder for it, so that over a restart a known
// cartridge is attached without being started.
type Greetings struct {
	mu sync.Mutex
	// file is where they are kept; empty for memory alone.
	file string
	kept map[greetingKey]keptGreeting
	// unwritten is that the file could not be written: what is held has more than it.
	unwritten bool
}

// greetingKey is what a greeting is kept under: the SHA-256 of the cartridge's
// folder, and its entry and interpreter as its cartridge.json has them, which that
// hash leaves out.
type greetingKey struct {
	sha256, entry, interpreter string
}

// keptGreeting is what came of starting a cartridge once: what it can do, or why
// it did not greet.
type keptGreeting struct {
	capGroups []CapGroup
	failed    *CartridgeAttachmentError
}

// GreetingsFile is the name of the file greetings are kept in, in the folder a
// host gives. Its form is the same in every language: hosts of two may share it.
const GreetingsFile = "cartridge-greetings.json"

// greetingsFormat is the form of that file.
const greetingsFormat = 1

type greetingsOnDisk struct {
	Format    int              `json:"format"`
	Greetings []greetingOnDisk `json:"greetings"`
}

type greetingOnDisk struct {
	Sha256      string         `json:"sha256"`
	Entry       string         `json:"entry"`
	Interpreter *string        `json:"interpreter"`
	Greeted     *greetedOnDisk `json:"greeted,omitempty"`
	Failed      *unheardOnDisk `json:"failed,omitempty"`
}

type greetedOnDisk struct {
	CapGroups []CapGroup `json:"cap_groups"`
}

type unheardOnDisk struct {
	Message       string `json:"message"`
	AtUnixSeconds int64  `json:"at_unix_seconds"`
}

// NewGreetings is the memory of a host nobody has greeted yet, and that keeps none
// over its end.
func NewGreetings() *Greetings {
	return &Greetings{kept: make(map[greetingKey]keptGreeting)}
}

// GreetingsKeptIn are the greetings kept in the file GreetingsFile of folder, a
// folder of the host's own data. A file that cannot be read is said in the log
// and begun anew: it holds nothing that a greeting does not give again.
func GreetingsKeptIn(folder string) *Greetings {
	g := &Greetings{file: filepath.Join(folder, GreetingsFile)}
	g.kept = g.read()
	if g.kept == nil {
		g.kept = make(map[greetingKey]keptGreeting)
	}
	return g
}

// read is what the file holds; nil when there is none that can be read.
func (g *Greetings) read() map[greetingKey]keptGreeting {
	said, err := os.ReadFile(g.file)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	var kept map[greetingKey]keptGreeting
	if err == nil {
		kept, err = greetingsFrom(said)
	}
	if err != nil {
		slog.Error("the kept greetings of the installed cartridges cannot be read, and are begun anew", "file", g.file, "error", err)
		return nil
	}
	return kept
}

func greetingsFrom(said []byte) (map[greetingKey]keptGreeting, error) {
	var onDisk greetingsOnDisk
	if err := json.Unmarshal(said, &onDisk); err != nil {
		return nil, err
	}
	if onDisk.Format != greetingsFormat {
		return nil, fmt.Errorf("its format is %d, and this is format %d", onDisk.Format, greetingsFormat)
	}
	kept := make(map[greetingKey]keptGreeting, len(onDisk.Greetings))
	for at, each := range onDisk.Greetings {
		if each.Sha256 == "" || each.Entry == "" || (each.Greeted == nil) == (each.Failed == nil) {
			return nil, fmt.Errorf("greeting %d names no bytes or no entry, or is not one of greeted and failed", at)
		}
		key := greetingKey{sha256: each.Sha256, entry: each.Entry}
		if each.Interpreter != nil {
			key.interpreter = *each.Interpreter
		}
		if each.Failed != nil {
			kept[key] = keptGreeting{failed: &CartridgeAttachmentError{
				Kind: CartridgeAttachmentErrorKindHandshakeFailed, Message: each.Failed.Message, DetectedAtUnixSeconds: each.Failed.AtUnixSeconds,
			}}
			continue
		}
		kept[key] = keptGreeting{capGroups: each.Greeted.CapGroups}
	}
	return kept, nil
}

// changeLocked makes a change, and lays it over what the file holds by now: another
// process may keep greetings in it too. Two that write in the same moment can lose
// one, which the next start gives again. While the file cannot be written, a change is
// laid over what is held. Caller holds g.mu.
func (g *Greetings) changeLocked(change func(kept map[greetingKey]keptGreeting)) {
	if g.file == "" {
		change(g.kept)
		return
	}
	if !g.unwritten {
		if kept := g.read(); kept != nil {
			g.kept = kept
		}
	}
	change(g.kept)
	err := g.write()
	g.unwritten = err != nil
	if err != nil {
		slog.Error("the greetings of the installed cartridges cannot be kept: after a restart they are greeted again", "file", g.file, "error", err)
	}
}

// write replaces the file, whole.
func (g *Greetings) write() error {
	keys := make([]greetingKey, 0, len(g.kept))
	for key := range g.kept {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.sha256 != b.sha256 {
			return a.sha256 < b.sha256
		}
		if a.entry != b.entry {
			return a.entry < b.entry
		}
		return a.interpreter < b.interpreter
	})
	onDisk := greetingsOnDisk{Format: greetingsFormat, Greetings: []greetingOnDisk{}}
	for _, key := range keys {
		said := g.kept[key]
		each := greetingOnDisk{Sha256: key.sha256, Entry: key.entry}
		if key.interpreter != "" {
			each.Interpreter = &key.interpreter
		}
		if said.failed != nil {
			each.Failed = &unheardOnDisk{Message: said.failed.Message, AtUnixSeconds: said.failed.DetectedAtUnixSeconds}
		} else {
			each.Greeted = &greetedOnDisk{CapGroups: said.capGroups}
		}
		onDisk.Greetings = append(onDisk.Greetings, each)
	}
	text, err := json.Marshal(onDisk)
	if err != nil {
		return err
	}
	folder := filepath.Dir(g.file)
	if err := os.MkdirAll(folder, 0o755); err != nil {
		return err
	}
	beside, err := os.CreateTemp(folder, GreetingsFile+".*")
	if err != nil {
		return err
	}
	_, err = beside.Write(text)
	if closed := beside.Close(); err == nil {
		err = closed
	}
	if err == nil {
		err = os.Rename(beside.Name(), g.file)
	}
	if err != nil {
		_ = os.Remove(beside.Name())
	}
	return err
}

// of is what came of a cartridge's greeting; nil when it has not been started.
func (g *Greetings) of(key greetingKey) *keptGreeting {
	g.mu.Lock()
	defer g.mu.Unlock()
	if said, known := g.kept[key]; known {
		return &said
	}
	return nil
}

// declared is the caps the cartridge of these bytes declared when it greeted,
// however it was started.
func (g *Greetings) declared(sha256 string) []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	for key, said := range g.kept {
		if key.sha256 == sha256 && said.failed == nil {
			return capURNsFromGroups(said.capGroups)
		}
	}
	return []string{}
}

func (g *Greetings) keep(key greetingKey, said keptGreeting) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.changeLocked(func(kept map[greetingKey]keptGreeting) { kept[key] = said })
}

// forget has a cartridge greeted again.
func (g *Greetings) forget(key greetingKey) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.changeLocked(func(kept map[greetingKey]keptGreeting) { delete(kept, key) })
}

// ForgetFailures has every cartridge that did not greet tried again.
func (g *Greetings) ForgetFailures() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.changeLocked(func(kept map[greetingKey]keptGreeting) {
		for key, said := range kept {
			if said.failed != nil {
				delete(kept, key)
			}
		}
	})
}

// within reports whether every greeting is of these bytes.
func (g *Greetings) within(installed map[string]struct{}) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	for key := range g.kept {
		if _, is := installed[key.sha256]; !is {
			return false
		}
	}
	return true
}

// Retain drops the greetings of bytes that are not among these, the SHA-256 of
// the folders installed.
func (g *Greetings) Retain(installed map[string]struct{}) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.changeLocked(func(kept map[greetingKey]keptGreeting) {
		for key := range kept {
			if _, is := installed[key.sha256]; !is {
				delete(kept, key)
			}
		}
	})
}
