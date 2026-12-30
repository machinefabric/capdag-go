package bifaci

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
)

// cartridgeCheckError says that a cartridge did not pass its identity check;
// its host goes on. Any other error of a check is the host's.
type cartridgeCheckError struct {
	outcome checkOutcome
	why     string
}

func (e *cartridgeCheckError) Error() string { return e.why }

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

// checkCartridgesInTurn checks a host's cartridges until it is known whether it
// is ready (hostReadinessOf). holds gives the cartridges the host holds now,
// check checks one, and fail takes one that did not pass. An error says why the
// host is not ready.
func checkCartridgesInTurn(
	holds func() []InstalledCartridgeRecord,
	check func(CartridgeAddress) error,
	fail func(CartridgeAddress, string),
) error {
	var checked []checkOutcome
	var reasons []string
	for {
		readiness, target := hostReadinessOf(holds(), checked)
		switch readiness {
		case hostReady:
			return nil
		case hostUnanswered:
			return errors.New(strings.Join(reasons, "; "))
		}
		err := check(target)
		var failure *cartridgeCheckError
		switch {
		case err == nil:
			checked = append(checked, checkPassed)
		case errors.As(err, &failure):
			// In the log; the inventory carries the same reason to who looks
			// at the cartridges.
			fmt.Fprintf(os.Stderr, "[RelaySwitch] cartridge %s did not pass its identity check and is not attached; its host goes on without it: %s\n", target.Id, failure.why)
			fail(target, failure.why)
			checked = append(checked, failure.outcome)
			reasons = append(reasons, failure.why)
		default:
			return err
		}
	}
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

// checkHost checks the host's cartridges until it is known whether it is ready.
func (o *hostOpening) checkHost(reader *FrameReader, writer *FrameWriter, who string) error {
	return checkCartridgesInTurn(
		func() []InstalledCartridgeRecord { return o.payload.InstalledCartridges },
		func(target CartridgeAddress) error { return o.checkCartridge(target, reader, writer, who) },
		func(target CartridgeAddress, why string) {
			o.failed.add(target, why)
			o.failed.mark(o.payload.InstalledCartridges)
		},
	)
}

// checkCartridge checks that target answers a call made of it over this
// connection.
func (o *hostOpening) checkCartridge(target CartridgeAddress, reader *FrameReader, writer *FrameWriter, who string) error {
	rid := NewMessageIdRandom()
	frames := identityProbeFrames(rid, NewMessageIdFromUint(0))
	target.Stamp(frames[0])
	seq := NewSeqAssigner()
	for _, frame := range frames {
		seq.Assign(frame)
		if err := writer.WriteFrame(frame); err != nil {
			return fmt.Errorf("identity verification send failed: %w", err)
		}
	}
	var echo identityEcho
	for {
		frame, err := reader.ReadFrame()
		if err == io.EOF || (err == nil && frame == nil) {
			return errors.New("connection closed during identity verification")
		}
		if err != nil {
			return fmt.Errorf("identity verification read failed: %w", err)
		}
		// The host says again what it holds when a start it made for the check
		// changed it, and says so before it answers the check.
		if frame.FrameType == FrameTypeRelayNotify {
			again, err := readHostOpening(frame, who)
			if err != nil {
				return err
			}
			o.manifest, o.limits, o.payload = again.manifest, again.limits, again.payload
			o.failed.mark(o.payload.InstalledCartridges)
			continue
		}
		// What answers an earlier check, too late, says nothing of this one.
		if !frame.Id.Equals(rid) {
			continue
		}
		done, err := echo.accept(frame)
		if err != nil {
			return &cartridgeCheckError{checkFailed, fmt.Sprintf("identity verification failed: %v", err)}
		}
		if done {
			return nil
		}
	}
}
