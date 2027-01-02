package bifaci

// One cartridge at its host (14.1 §The process).
//
// Where a cartridge stands with its host, its process, and the calls it serves
// are one state, and what each event does to it is the proved model's
// (formal/CapDAG/Bifaci/Hosted.lean). This file holds what the model has no use
// for: the process itself, the calls kept while it starts, the words of a
// refusal, and the clock.
//
// A start runs beside the host's loop, so no other cartridge waits for it. What
// it came to returns to the loop as an event, and the model says what becomes
// of the process and of the calls that waited: a cartridge refused or retired
// meanwhile is stopped, and stays as it is.

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	model "github.com/machinefabric/capdag-go/formal"
)

// cartridgeProcess is a cartridge that has greeted its host: its process, or
// the connection an attached one came on.
type cartridgeProcess struct {
	path string
	// cmd is nil for an attached connection.
	cmd      *exec.Cmd
	reader   *FrameReader
	writer   *FrameWriter
	writerCh chan *Frame
	// pipes are this host's ends of the process's stdout and stderr, closed
	// once its death is handled. The process is waited for with
	// os.Process.Wait rather than exec.Cmd.Wait, which would close them
	// under the stderr drain.
	pipes []io.Closer
	// stderrTail is the cartridge's stderr, drained CONTINUOUSLY by a
	// goroutine for the process's whole life (mirrors the reference host's
	// line-by-line forwarding). A pipe nobody reads fills its 64 KiB buffer
	// and then blocks the cartridge's next write — inside whatever it was
	// doing; /dev/null hides every complaint a living cartridge makes and
	// every crash message a dying one leaves. The bounded tail is what the
	// death report quotes.
	stderrMu   sync.Mutex
	stderrTail string
	// stderrDone is closed when the stderr drain has read the stream to its
	// end; the death report waits on it, bounded, for the last lines.
	stderrDone chan struct{}

	// What it said in its greeting.
	manifest   []byte
	limits     Limits
	poolStates PoolStates
	capGroups  []CapGroup
}

// stderrTailLimit bounds the stderr a cartridge's death report quotes.
const stderrTailLimit = 2000

func (p *cartridgeProcess) appendStderr(line string) {
	p.stderrMu.Lock()
	defer p.stderrMu.Unlock()
	p.stderrTail += line + "\n"
	if len(p.stderrTail) > stderrTailLimit {
		p.stderrTail = p.stderrTail[len(p.stderrTail)-stderrTailLimit:]
	}
}

// stderrDrainGrace is how long a stopped cartridge's drain is given to read
// the last lines it wrote.
const stderrDrainGrace = 500 * time.Millisecond

// lastStderr is the end of what a process that has ended wrote on stderr: its
// end ends the stream, and the drain is given stderrDrainGrace to read to its
// last line. A descendant still holding the pipe keeps it open; what was read
// by then is what is taken.
func (p *cartridgeProcess) lastStderr() string {
	if p.stderrDone != nil {
		select {
		case <-p.stderrDone:
		case <-time.After(stderrDrainGrace):
		}
	}
	p.stderrMu.Lock()
	defer p.stderrMu.Unlock()
	return strings.TrimRight(p.stderrTail, "\n")
}

// stderrSaid is what a failed start quotes of a cartridge's stderr:
// ". stderr:\n<tail>", or nothing when it wrote nothing.
func stderrSaid(tail string) string {
	if strings.TrimSpace(tail) == "" {
		return ""
	}
	return ". stderr:\n" + tail
}

// drainStderr reads a cartridge's stderr line by line for its whole life, and
// returns at EOF (the process closed stderr, normally at death). A cartridge
// logs through LOG frames and writes nothing here itself, so what comes is a
// native library's print or a crash message: each line is logged at debug on
// the default slog logger, and the end of it is kept in the bounded tail for a
// death report. Mirrors the reference host's stderr drain.
func (p *cartridgeProcess) drainStderr(stderr io.Reader) {
	name := filepath.Base(p.path)
	scanner := bufio.NewScanner(stderr)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimRight(scanner.Text(), "\r")
		if line == "" {
			continue
		}
		slog.Debug("[cartridge stderr] "+line, slog.String("cartridge", name))
		p.appendStderr(line)
	}
}

// kill ends the process at once, with its group. An attached connection has none: its writer
// ends, and the other side sees that.
func (p *cartridgeProcess) kill() {
	if p.cmd != nil && p.cmd.Process != nil {
		endCartridge(p.cmd.Process)
	}
}

// closePipes closes this host's ends of a process that has ended.
func (p *cartridgeProcess) closePipes() {
	for _, pipe := range p.pipes {
		pipe.Close()
	}
}

// discard stops the process and collects it, without waiting for that.
func (p *cartridgeProcess) discard() {
	if p.writerCh != nil {
		close(p.writerCh)
		p.writerCh = nil
	}
	p.kill()
	if p.cmd == nil || p.cmd.Process == nil {
		return
	}
	go func() {
		awaitExit(p.cmd.Process, exitWaitLimit)
		p.lastStderr()
		p.closePipes()
	}()
}

// cartridgeStart is a start under way. A host that ends abandons it: the
// process is stopped whenever it comes.
type cartridgeStart struct {
	mu        sync.Mutex
	cmd       *exec.Cmd
	abandoned bool
}

// begun takes the process the start made.
func (s *cartridgeStart) begun(cmd *exec.Cmd) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cmd = cmd
	if s.abandoned {
		endCartridge(cmd.Process)
	}
}

func (s *cartridgeStart) abandon() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.abandoned = true
	if s.cmd != nil {
		endCartridge(s.cmd.Process)
	}
}

// startSpec is what a start needs to know of its cartridge.
type startSpec struct {
	path        string
	interpreter string
	// bundled is a cartridge whose directory, dir, is held to sha256, the hash
	// its build recorded of it.
	bundled bool
	dir     string
	id      string
	version string
	sha256  string
}

// startOutcome is what a start came to: the process, or why there is none.
type startOutcome struct {
	start   *cartridgeStart
	process *cartridgeProcess
	refused *Refusal
}

// startHosted starts a cartridge: its process, its greeting, and the identity
// check that proves the whole path to it. All of it has CartridgeStartTimeout,
// from the spawn. Called without the host's lock: it may take as long.
func startHosted(spec startSpec, start *cartridgeStart) startOutcome {
	return startWithin(spec, start, CartridgeStartTimeout)
}

// startWithin is startHosted, giving the start limit.
func startWithin(spec startSpec, start *cartridgeStart, within time.Duration) startOutcome {
	failed := func(kind CartridgeAttachmentErrorKind, message string) startOutcome {
		return startOutcome{start: start, refused: &Refusal{Kind: kind, Message: message}}
	}
	if spec.path == "" {
		return failed(CartridgeAttachmentErrorKindEntryPointMissing, "the cartridge came on a connection that has ended, and there is no program to start it from")
	}

	// A bundled cartridge is held to the hash its build recorded each time it
	// is started: discovery took its caps from the signed manifest and read
	// none of its bytes, so this is where a changed bundle is caught, just
	// before the bytes run.
	if spec.bundled {
		if refusal := VerifyBundledContent(spec.id, spec.version, spec.dir, spec.sha256); refusal != nil {
			fmt.Fprintf(os.Stderr, "[CartridgeHost] bundled cartridge refused: %s\n", refusal)
			return failed(CartridgeAttachmentErrorKindMisplaced, refusal.Error())
		}
	}

	cmd := Command(spec.path, spec.interpreter)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return failed(CartridgeAttachmentErrorKindHandshakeFailed, fmt.Sprintf("failed to create stdin pipe: %v", err))
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return failed(CartridgeAttachmentErrorKindHandshakeFailed, fmt.Sprintf("failed to create stdout pipe: %v", err))
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return failed(CartridgeAttachmentErrorKindHandshakeFailed, fmt.Sprintf("failed to create stderr pipe: %v", err))
	}
	// In a process group of its own, and ended with this process however it
	// ends (StartCartridge).
	if err := StartCartridge(cmd); err != nil {
		return failed(CartridgeAttachmentErrorKindEntryPointMissing, fmt.Sprintf("failed to start cartridge: %v", err))
	}
	start.begun(cmd)
	process := &cartridgeProcess{
		path:       spec.path,
		cmd:        cmd,
		reader:     NewFrameReader(stdout),
		writer:     NewFrameWriter(stdin),
		pipes:      []io.Closer{stdout, stderr},
		stderrDone: make(chan struct{}),
	}
	go func() {
		defer close(process.stderrDone)
		process.drainStderr(stderr)
	}()

	// A process that ends before it greets ends its output, which ends the
	// wait at once.
	greeted := make(chan *Refusal, 1)
	var greeting sync.Once
	said := make(chan struct{})
	go func() { greeted <- process.greet(func() { greeting.Do(func() { close(said) }) }) }()
	deadline := time.NewTimer(within)
	defer deadline.Stop()
	var refusal *Refusal
	late, collected := false, false
	select {
	case refusal = <-greeted:
	case <-deadline.C:
		late = true
	}
	if refusal == nil && !late {
		return startOutcome{start: start, process: process}
	}
	limit := int(within / time.Second)
	if late {
		// Its output may stay open, held by a process it left: what was said by
		// now is all.
		process.kill()
		refusal = &Refusal{
			Kind:    CartridgeAttachmentErrorKindHandshakeFailed,
			Message: fmt.Sprintf("Cartridge '%s' was started but did not greet its host within %d s, so it was stopped", spec.path, limit),
		}
		select {
		case <-said:
			refusal = &Refusal{
				Kind: CartridgeAttachmentErrorKindIdentityRejected,
				Message: fmt.Sprintf("Cartridge '%s' greeted its host but did not answer the identity check within %d s of starting, so it was stopped",
					spec.path, limit),
			}
		default:
		}
	} else if refusal.Kind == CartridgeAttachmentErrorKindHandshakeFailed {
		// It said nothing that is a greeting: how it ended says more.
		ended := "did not start"
		collected = true
		switch end := awaitExit(cmd.Process, exitWaitLimit); end.kind {
		case processExited:
			ended = fmt.Sprintf("ended while starting (%s)", describeExit(end.state))
		case processUnknown:
			ended = fmt.Sprintf("did not start, and whether it exited could not be read (%s)", end.err)
		}
		refusal.Message = fmt.Sprintf("Cartridge '%s' %s: %s", spec.path, ended, refusal.Message)
	} else {
		refusal.Message = fmt.Sprintf("Cartridge '%s' %s", spec.path, refusal.Message)
	}
	if !collected {
		process.kill()
		awaitExit(cmd.Process, exitWaitLimit)
	}
	refusal.Message += stderrSaid(process.lastStderr())
	process.closePipes()
	return startOutcome{start: start, refused: refusal}
}

// greet takes the cartridge's greeting and checks that it answers a call, the
// one every cartridge serves (12.3 §Identity verification). said is called once
// the greeting is taken. A Refusal says what was wrong.
func (p *cartridgeProcess) greet(said func()) *Refusal {
	manifest, limits, poolStates, err := HandshakeInitiate(p.reader, p.writer)
	if err != nil {
		return &Refusal{Kind: CartridgeAttachmentErrorKindHandshakeFailed, Message: fmt.Sprintf("HELLO failed: %v", err)}
	}
	said()
	p.reader.SetLimits(limits)
	p.writer.SetLimits(limits)
	capGroups, err := parseCapGroupsFromManifest(manifest)
	if err != nil {
		kind := CartridgeAttachmentErrorKindManifestInvalid
		var refused *ParseCapsError
		if errors.As(err, &refused) {
			kind = refused.AttachmentKind()
		}
		return &Refusal{Kind: kind, Message: fmt.Sprintf("greeted with a manifest that cannot be taken: %v", err)}
	}
	if err := VerifyIdentity(p.reader, p.writer); err != nil {
		return &Refusal{Kind: CartridgeAttachmentErrorKindIdentityRejected, Message: fmt.Sprintf("identity verification failed: %v", err)}
	}
	p.manifest, p.limits, p.poolStates, p.capGroups = manifest, limits, poolStates, capGroups
	return nil
}

// inUse reports whether the cartridge is used: its host attached it, and its last
// start did not fail.
func (c *ManagedCartridge) inUse() bool { return decided(model.InUse(c.hosted)) }

// attached reports whether nothing the host looked at refuses the cartridge. One
// whose start failed is attached, and not in use.
func (c *ManagedCartridge) attached() bool {
	_, attached := c.hosted.Place.(model.HostedPlaceAttached)
	return attached
}

// retired reports whether the host no longer holds the cartridge: it is in no
// announcement, and its slot waits for the same artifact to come back.
func (c *ManagedCartridge) retired() bool {
	_, retired := c.hosted.Place.(model.HostedPlaceRetired)
	return retired
}

// starting reports whether the cartridge's process is being started.
func (c *ManagedCartridge) starting() bool {
	_, starting := c.hosted.Process.(model.HostedProcessStarting)
	return starting
}

// running reports whether the cartridge's process runs.
func (c *ManagedCartridge) running() bool {
	_, running := c.hosted.Process.(model.HostedProcessRunning)
	return running
}

// hostedOnLocked takes one event of a cartridge to the model and carries out
// what it says of the process; what it says of a call is the caller's, who has
// the call. Caller holds h.mu.
func (h *CartridgeHost) hostedOnLocked(idx int, event model.HostedEvent, out *relayOutbound) model.HostedAct {
	c := h.cartridges[idx]
	turn := decided(model.HostedOn(c.hosted, event))
	c.hosted = turn.Next
	switch turn.Act.(type) {
	case model.HostedActStop:
		h.loseProcessLocked(idx)
		h.endCallsLocked(idx, "CARTRIDGE_RETIRED", AttributionClassEnvironment, c.stopped(), out)
	case model.HostedActDrain:
		if c.drainingSince == nil {
			now := time.Now()
			c.drainingSince = &now
		}
	}
	if c.attached() || !c.running() {
		c.drainingSince = nil
	}
	return turn.Act
}

// unusable is what a call addressed to this cartridge, or kept for its start, is
// told when it may not be used: why it is refused, or that it is gone.
func (c *ManagedCartridge) unusable() (code, message string) {
	if c.retired() {
		return "CARTRIDGE_RETIRED", fmt.Sprintf("Cartridge '%s' is no longer among what its host holds", c.path)
	}
	return refusalSaid(c.refusal())
}

// refusal is why this cartridge, which is not in use, is not: what refuses it, as
// long as something does, and else why its last start failed.
func (c *ManagedCartridge) refusal() *CartridgeAttachmentError {
	if c.installedIdentity != nil && c.installedIdentity.AttachmentError != nil {
		return c.installedIdentity.AttachmentError
	}
	if c.startFailure == nil {
		panic(fmt.Sprintf("BUG: the cartridge at '%s' is not in use, and no reason was recorded", c.path))
	}
	return c.startFailure
}

// stopped is what the calls of this cartridge are told when its host stops its
// process, because it may no longer be used.
func (c *ManagedCartridge) stopped() string {
	if c.retired() {
		return fmt.Sprintf("Cartridge %s retired: it is no longer in the host's desired roster.", c.path)
	}
	return fmt.Sprintf("Cartridge %s was stopped: %s", c.path, c.refusal().Message)
}

// beginStartLocked starts the cartridge's process beside the loop, which hears
// what it came to (startEndedLocked). Caller holds h.mu.
func (h *CartridgeHost) beginStartLocked(idx int) {
	c := h.cartridges[idx]
	start := &cartridgeStart{}
	c.start = start
	spec := startSpec{path: c.path, interpreter: c.interpreter, dir: c.cartridgeDir, bundled: c.bundled}
	if c.installedIdentity != nil {
		spec.id, spec.version, spec.sha256 = c.installedIdentity.Id, c.installedIdentity.Version, c.installedIdentity.Sha256
	}
	begin := h.startCartridge
	go func() {
		outcome := begin(spec, start)
		select {
		case h.eventCh <- cartridgeEvent{cartridgeIdx: idx, started: &outcome}:
		case <-h.ended:
			if outcome.process != nil {
				outcome.process.discard()
			}
		}
	}()
}

// startEndedLocked is a cartridge's start having ended. Caller holds h.mu.
func (h *CartridgeHost) startEndedLocked(idx int, outcome *startOutcome, out *relayOutbound) {
	c := h.cartridges[idx]
	if c.start != outcome.start {
		panic(fmt.Sprintf("BUG: a start of cartridge %d ended that is not the one under way", idx))
	}
	c.start = nil
	kept := c.kept
	c.kept = nil

	if outcome.refused != nil {
		c.startFailure = outcome.refused.At(unixSecondsNow())
		h.hostedOnLocked(idx, model.HostedEventStartFailed{}, out)
		h.refuseKeptLocked(idx, out)
		return
	}

	calls := uint64(0)
	for _, frame := range kept {
		if frame.FrameType == FrameTypeReq {
			calls++
		}
	}
	switch h.hostedOnLocked(idx, model.HostedEventStarted{Kept: nat(calls)}, out).(type) {
	case model.HostedActDeliverKept:
		c.startFailure = nil
		h.takeProcessLocked(idx, outcome.process, len(kept))
		for _, frame := range kept {
			c.process.writerCh <- frame
		}
		h.rebuildCapabilitiesLocked(out)
	default:
		outcome.process.discard()
		h.refuseKeptLocked(idx, out)
	}
}

// refuseKeptLocked tells the calls kept for a start why the cartridge cannot
// serve them. What the host holds is said first, so whoever hears the refusal
// has the reason with the cartridge. Caller holds h.mu.
func (h *CartridgeHost) refuseKeptLocked(idx int, out *relayOutbound) {
	h.rebuildCapabilitiesLocked(out)
	code, message := h.cartridges[idx].unusable()
	h.endCallsLocked(idx, code, AttributionClassEnvironment, message, out)
}

// takeProcessLocked makes process the cartridge's, with room in its writer for
// kept frames beside the usual: its policy goes first, before anything routed.
// Caller holds h.mu.
func (h *CartridgeHost) takeProcessLocked(idx int, process *cartridgeProcess, kept int) {
	c := h.cartridges[idx]
	if c.generation == math.MaxUint64 {
		panic("cartridge process generation exhausted")
	}
	c.generation++
	c.process = process
	c.limits = process.limits
	c.poolStates = process.poolStates
	c.capGroups = process.capGroups
	process.writerCh = make(chan *Frame, 65+kept)
	h.givePolicyLocked(idx)
	if process.writer != nil {
		go h.writerLoop(process.writer, process.writerCh)
	}
	if process.reader != nil {
		go h.readerLoop(idx, c.generation, process.reader)
	}
}

// loseProcessLocked takes the process from its cartridge and ends it: what its
// reader still delivers is nobody's. Caller holds h.mu.
func (h *CartridgeHost) loseProcessLocked(idx int) {
	c := h.cartridges[idx]
	process := c.process
	c.process = nil
	c.generation++
	clear(c.pendingHeartbeats)
	if process != nil {
		process.discard()
	}
}

// endCallsLocked ends every call a cartridge was serving, or that waited for
// its start, and every call it had made, each with an ERR saying why. Caller
// holds h.mu.
func (h *CartridgeHost) endCallsLocked(idx int, code string, class AttributionClass, message string, out *relayOutbound) {
	for key, route := range h.incomingRxids {
		if route.cartridgeIdx != idx {
			continue
		}
		// One whose answer has already ended is only released.
		next := h.endFlow(FlowKey{rid: key.rid, xid: key.xid})
		if !route.ended {
			errFrame := NewErr(route.rid, code, class, message, nil)
			errFrame.Seq = next
			xid := route.xid
			errFrame.RoutingId = &xid
			out.WriteFrame(errFrame)
		}
		h.releaseIncomingLocked(key)
	}
	for key, route := range h.outgoingRids {
		if route.cartridgeIdx != idx {
			continue
		}
		errFrame := NewErr(route.rid, code, class, message, nil)
		errFrame.Seq = h.endFlow(FlowKey{rid: key})
		out.WriteFrame(errFrame)
		h.releaseOutgoingLocked(key)
	}
}

// releaseIncomingLocked forgets a request this host served: its end has been
// seen or said, so what still comes for it is a straggler. Caller holds h.mu.
func (h *CartridgeHost) releaseIncomingLocked(key rxidKey) {
	delete(h.incomingRxids, key)
	delete(h.incomingRxidsTouched, key)
	delete(h.incomingBodyDone, key)
	delete(h.incomingResponseDone, key)
	delete(h.incomingToPeerRids, key)
	delete(h.incomingToPeerRidsTouched, key)
	h.noteReleasedRid(key.rid)
}

// releaseOutgoingLocked is releaseIncomingLocked for a request a cartridge
// made. Caller holds h.mu.
func (h *CartridgeHost) releaseOutgoingLocked(rid string) {
	delete(h.outgoingRids, rid)
	delete(h.outgoingRidsTouched, rid)
	h.noteReleasedRid(rid)
}

// callEndedLocked is the answer to a request having ended: its cartridge serves
// one call less, and one that waited for its last is stopped. Caller holds h.mu.
func (h *CartridgeHost) callEndedLocked(key rxidKey, out *relayOutbound) {
	route, serving := h.incomingRxids[key]
	if !serving || route.ended {
		return
	}
	route.ended = true
	h.incomingRxids[key] = route
	if h.cartridges[route.cartridgeIdx].running() {
		h.hostedOnLocked(route.cartridgeIdx, model.HostedEventEnded{}, out)
	}
}

// cancelLocked is the switch cancelling a request, for a stated reason. A call
// still kept for a start is taken out and never delivered. A running one is
// told, and ends the call itself, and the calls the request made are cancelled
// under the same reason; or, when the reason says so, its process is killed,
// with every call it served. Caller holds h.mu.
func (h *CartridgeHost) cancelLocked(frame *Frame, out *relayOutbound) {
	key := makeRxidKey(*frame.RoutingId, frame.Id)
	route, serving := h.incomingRxids[key]
	if !serving {
		return
	}
	h.touchIncomingRxid(key)
	reason, _ := frame.CancelReason()
	c := h.cartridges[route.cartridgeIdx]
	switch {
	case c.starting():
		// The start goes on, for the others or for the next.
		if _, ends := h.hostedOnLocked(route.cartridgeIdx, model.HostedEventKeptCancelled{}, out).(model.HostedActEndKept); !ends {
			panic(fmt.Sprintf("BUG: cartridge %d is starting, and the model keeps no call for it", route.cartridgeIdx))
		}
		var kept []*Frame
		for _, waits := range c.kept {
			if waits.RoutingId == nil || makeRxidKey(*waits.RoutingId, waits.Id) != key {
				kept = append(kept, waits)
			}
		}
		c.kept = kept
		errFrame := NewErr(frame.Id, reason.TerminalCode(), reason.TerminalClass(), reason.TerminalMessage(), nil)
		errFrame.RoutingId = frame.RoutingId
		out.WriteFrame(errFrame)
		h.releaseIncomingLocked(key)
	case reason.ForceKill:
		h.hostedOnLocked(route.cartridgeIdx, model.HostedEventDied{}, out)
		h.loseProcessLocked(route.cartridgeIdx)
		h.endCallsLocked(route.cartridgeIdx, reason.TerminalCode(), reason.TerminalClass(), reason.TerminalMessage(), out)
		h.rebuildCapabilitiesLocked(out)
	default:
		_ = h.sendToCartridge(route.cartridgeIdx, frame)
		reason.ForceKill = false
		for _, peer := range h.incomingToPeerRids[key] {
			out.WriteFrame(NewCancelFrame(peer, reason))
		}
	}
}

// expireDrainsLocked stops the cartridges that were given retireDrainTimeout to
// finish their calls and have not. Called on the host's periodic tick. Caller
// holds h.mu.
func (h *CartridgeHost) expireDrainsLocked(now time.Time, out *relayOutbound) {
	for idx, c := range h.cartridges {
		if c.drainingSince != nil && now.Sub(*c.drainingSince) >= retireDrainTimeout {
			h.hostedOnLocked(idx, model.HostedEventExpired{}, out)
		}
	}
}
