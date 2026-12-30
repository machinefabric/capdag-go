package bifaci

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	model "github.com/machinefabric/capdag-go/formal"
)

// HostPatience is how long a host is asked one cartridge at a time, from its
// first check. Past it every attached cartridge not yet asked is asked at once,
// so cartridges that say nothing cost their host this long and no longer,
// however many there are. A cartridge that works is started and answers in far
// less, so a host whose first one works starts no other for its check. Mirrors
// the reference HOST_PATIENCE.
const HostPatience = 2 * time.Second

// hostStep is what a switch does next about a host.
type hostStep int

const (
	// hostStepCheck: check the targets, side by side.
	hostStepCheck hostStep = iota
	// hostStepWait: wait for a frame, at most until then.
	hostStepWait
	hostStepReady
	// hostStepUnanswered: the host answered no check at all.
	hostStepUnanswered
)

// hostNext is a step with what it takes: the cartridges to check, until when to
// wait, or why the host is not ready.
type hostNext struct {
	step    hostStep
	targets []CartridgeAddress
	until   time.Time
	why     string
}

// checkFailure is a cartridge that did not pass its check, and why.
type checkFailure struct {
	cartridge CartridgeAddress
	why       string
}

type cartridgeCheck struct {
	cartridge CartridgeAddress
	key       RequestKey
	echo      identityEcho
	asked     time.Time
	standing  model.Standing
}

// hostCheck keeps the checks made of one host. The switch calls the identity
// cap of the host's cartridges and compares the echoes. Which cartridge is
// checked next, and when the host is ready, is the proved model's
// (formal/CapDAG/Bifaci/Ready.lean); this keeps what that is decided from: the
// checks made, what each came to, and the time. It sends and reads nothing: a
// host being joined is checked on its connection, one already joined through
// the switch's routing, and both say here which probe was sent and which frame
// came. Mirrors the reference HostCheck.
type hostCheck struct {
	now     func() time.Time
	checks  []*cartridgeCheck
	reasons []string
}

func newHostCheck() *hostCheck { return &hostCheck{now: time.Now} }

// next is what to do next, of a host that holds cartridges now.
func (c *hostCheck) next(cartridges []InstalledCartridgeRecord) (hostNext, error) {
	now := c.now()
	var patienceEnds time.Time
	spent := false
	if len(c.checks) > 0 {
		patienceEnds = c.checks[0].asked.Add(HostPatience)
		spent = !patienceEnds.After(now)
	}
	// Each cartridge the host lists, and then each checked that it no longer
	// lists: its check still ends, and still says of the host whether it
	// answers.
	standings := make([]model.Standing, 0, len(cartridges))
	listed := make(map[*cartridgeCheck]bool)
	for i := range cartridges {
		var standing model.Standing = model.StandingUnasked{}
		if cartridges[i].AttachmentError != nil {
			standing = model.StandingRefused{}
		}
		for _, check := range c.checks {
			if check.cartridge.Names(&cartridges[i]) {
				standing = check.standing
				listed[check] = true
				break
			}
		}
		standings = append(standings, standing)
	}
	for _, check := range c.checks {
		if !listed[check] {
			standings = append(standings, check.standing)
		}
	}
	step, err := model.ReadyNext(spent, standings)
	if err != nil {
		return hostNext{}, fmt.Errorf("whether the host is ready could not be decided: %w", err)
	}
	switch step := step.(type) {
	case model.NextReady:
		return hostNext{step: hostStepReady}, nil
	case model.NextUnanswered:
		return hostNext{step: hostStepUnanswered, why: strings.Join(c.reasons, "; ")}, nil
	case model.NextCheck:
		var targets []CartridgeAddress
		for _, place := range step.Places {
			targets = append(targets, CartridgeAddressOf(&cartridges[place.Int64()]))
		}
		return hostNext{step: hostStepCheck, targets: targets}, nil
	case model.NextWait:
		var until time.Time
		if !spent {
			until = patienceEnds
		}
		for _, check := range c.open() {
			if limit := check.asked.Add(IdentityProbeTimeout); until.IsZero() || limit.Before(until) {
				until = limit
			}
		}
		return hostNext{step: hostStepWait, until: until}, nil
	default:
		return hostNext{}, fmt.Errorf("whether the host is ready was decided as %T, which is no step", step)
	}
}

// asked says that cartridge is asked, by the request key.
func (c *hostCheck) asked(cartridge CartridgeAddress, key RequestKey) {
	c.checks = append(c.checks, &cartridgeCheck{
		cartridge: cartridge, key: key, asked: c.now(), standing: model.StandingAsked{},
	})
}

// answered takes a frame that came: the failure it says of the check it
// answers, if any. One that answers none under way says nothing.
func (c *hostCheck) answered(frame *Frame) []checkFailure {
	for _, check := range c.open() {
		if !frame.Id.Equals(check.key.Rid) {
			continue
		}
		done, err := check.echo.accept(frame)
		if err != nil {
			check.standing = model.StandingFailed{}
			return []checkFailure{c.failed(check, fmt.Sprintf("identity verification failed: %v", err))}
		}
		if done {
			check.standing = model.StandingPassed{}
		}
		break
	}
	return nil
}

// overdue ends the checks nothing has answered in time.
func (c *hostCheck) overdue() []checkFailure {
	now := c.now()
	var failures []checkFailure
	for _, check := range c.open() {
		if !check.asked.Add(IdentityProbeTimeout).After(now) {
			check.standing = model.StandingSilent{}
			failures = append(failures, c.failed(check, fmt.Sprintf("identity verification timed out after %v", IdentityProbeTimeout)))
		}
	}
	return failures
}

// open are the checks nothing has answered yet.
func (c *hostCheck) open() []*cartridgeCheck {
	var open []*cartridgeCheck
	for _, check := range c.checks {
		if _, asked := check.standing.(model.StandingAsked); asked {
			open = append(open, check)
		}
	}
	return open
}

// unanswered are the requests of the checks nothing has answered yet.
func (c *hostCheck) unanswered() []RequestKey {
	var keys []RequestKey
	for _, check := range c.open() {
		keys = append(keys, check.key)
	}
	return keys
}

func (c *hostCheck) failed(check *cartridgeCheck, why string) checkFailure {
	c.reasons = append(c.reasons, why)
	return checkFailure{cartridge: check.cartridge, why: why}
}

// frameSource is what frames are read from, one after another.
type frameSource interface {
	ReadFrame() (*Frame, error)
}

type frameRead struct {
	frame *Frame
	err   error
}

// readAhead is a connection's reader on a goroutine of its own, so a frame can
// be waited for up to a time: a read of the stream itself cannot be given up
// without losing part of a frame. It reads on after the wait, and hands every
// frame, and the stream's end, over in order.
type readAhead struct {
	read chan frameRead
	end  *frameRead
}

func newReadAhead(reader frameSource) *readAhead {
	r := &readAhead{read: make(chan frameRead, 64)}
	go func() {
		defer close(r.read)
		for {
			frame, err := reader.ReadFrame()
			r.read <- frameRead{frame, err}
			if err != nil || frame == nil {
				return
			}
		}
	}()
	return r
}

func (r *readAhead) take(got frameRead, more bool) (*Frame, error) {
	if !more {
		return r.end.frame, r.end.err
	}
	if got.err != nil || got.frame == nil {
		r.end = &got
	}
	return got.frame, got.err
}

// ReadFrame is the next frame, or how the stream ended.
func (r *readAhead) ReadFrame() (*Frame, error) {
	got, more := <-r.read
	return r.take(got, more)
}

// readUntil is ReadFrame, waiting at most until then: came is false when no
// frame has come by then.
func (r *readAhead) readUntil(until time.Time) (frame *Frame, came bool, err error) {
	limit := time.NewTimer(time.Until(until))
	defer limit.Stop()
	select {
	case got, more := <-r.read:
		frame, err = r.take(got, more)
		return frame, true, err
	case <-limit.C:
		return nil, false, nil
	}
}

// failedChecks are the cartridges of a master that did not pass the switch's
// identity check, with why. Their host may go on listing one as attached — it
// can start a cartridge that then answers no call — so each inventory the host
// sends is read with these over it, for as long as it lists them.
type failedChecks []failedCheck

type failedCheck struct {
	cartridge CartridgeAddress
	why       CartridgeAttachmentError
}

func (f *failedChecks) add(cartridge CartridgeAddress, why string) {
	*f = append(*f, failedCheck{cartridge, CartridgeAttachmentError{
		Kind:                  CartridgeAttachmentErrorKindIdentityRejected,
		Message:               why,
		DetectedAtUnixSeconds: time.Now().Unix(),
	}})
}

// take takes the cartridges that did not pass, and marks them in cartridges,
// what their host holds.
func (f *failedChecks) take(failures []checkFailure, cartridges []InstalledCartridgeRecord) {
	for _, failure := range failures {
		// In the log; the inventory carries the same reason to who looks at
		// the cartridges.
		fmt.Fprintf(os.Stderr, "[RelaySwitch] cartridge %s did not pass its identity check and is not attached; its host goes on without it: %s\n", failure.cartridge.Id, failure.why)
		f.add(failure.cartridge, failure.why)
	}
	f.mark(cartridges)
}

// mark marks in cartridges those that failed: not attached, with no caps to
// route to. The host's own reason for one stands. One the host no longer lists
// is forgotten.
func (f *failedChecks) mark(cartridges []InstalledCartridgeRecord) {
	var listed failedChecks
	for _, failed := range *f {
		found := false
		for i := range cartridges {
			if !failed.cartridge.Names(&cartridges[i]) {
				continue
			}
			found = true
			if cartridges[i].AttachmentError == nil {
				why := failed.why
				cartridges[i].AttachmentError = &why
				cartridges[i].CapGroups = nil
			}
		}
		if found {
			listed = append(listed, failed)
		}
	}
	*f = listed
}

// hostOpening is what a host has said of itself as its connection opens, and
// what the checks made on that connection found.
type hostOpening struct {
	manifest []byte
	limits   Limits
	payload  *RelayNotifyCapabilitiesPayload
	failed   failedChecks
}

// readHostOpening reads what a host holds from its RelayNotify.
func readHostOpening(notify *Frame, who string) (*hostOpening, error) {
	manifest, err := notify.RelayNotifyManifest()
	if err != nil {
		return nil, &RelaySwitchError{Type: RelaySwitchErrorTypeProtocol, Message: fmt.Sprintf("%s: %v", who, err)}
	}
	limits, err := notify.RelayNotifyLimits()
	if err != nil {
		return nil, &RelaySwitchError{Type: RelaySwitchErrorTypeProtocol, Message: fmt.Sprintf("%s: %v", who, err)}
	}
	payload, err := parseRelayNotifyPayload(manifest)
	if err != nil {
		return nil, notifyRefused(who, err)
	}
	return &hostOpening{manifest: manifest, limits: limits, payload: payload}, nil
}

// checkHost checks the host's cartridges until it is known whether it is ready
// (hostCheck). An error says why it is not. unanswered are the checks made that
// nothing has answered yet.
func (o *hostOpening) checkHost(reader *readAhead, writer *FrameWriter, who string) (unanswered []RequestKey, err error) {
	check := newHostCheck()
	for {
		next, err := check.next(o.payload.InstalledCartridges)
		if err != nil {
			return nil, err
		}
		switch next.step {
		case hostStepReady:
			return check.unanswered(), nil
		case hostStepUnanswered:
			return nil, errors.New(next.why)
		case hostStepCheck:
			for _, target := range next.targets {
				key := RequestKey{Xid: NewMessageIdFromUint(0), Rid: NewMessageIdRandom()}
				// Asked before it is sent: a transport that takes a write
				// only as it is read answers while this still writes.
				check.asked(target, key)
				if err := writeProbe(writer, key, target); err != nil {
					return nil, fmt.Errorf("identity verification send failed: %w", err)
				}
			}
			continue
		}
		frame, came, err := reader.readUntil(next.until)
		if err != nil && err != io.EOF {
			return nil, fmt.Errorf("identity verification read failed: %w", err)
		}
		var failures []checkFailure
		switch {
		case !came:
			failures = check.overdue()
		case frame == nil:
			return nil, errors.New("connection closed during identity verification")
		case frame.FrameType == FrameTypeRelayNotify:
			// The host says again what it holds when a start it made for a
			// check changed it, and says so before it answers the check.
			again, err := readHostOpening(frame, who)
			if err != nil {
				return nil, err
			}
			o.manifest, o.limits, o.payload = again.manifest, again.limits, again.payload
		default:
			failures = check.answered(frame)
		}
		o.failed.take(failures, o.payload.InstalledCartridges)
	}
}

// writeProbe sends the identity probe key to target.
func writeProbe(writer *FrameWriter, key RequestKey, target CartridgeAddress) error {
	frames := identityProbeFrames(key.Rid, key.Xid)
	target.Stamp(frames[0])
	seq := NewSeqAssigner()
	for _, frame := range frames {
		seq.Assign(frame)
		if err := writer.WriteFrame(frame); err != nil {
			return err
		}
	}
	return nil
}
