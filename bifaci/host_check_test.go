package bifaci

import (
	"fmt"
	"strings"
	"testing"
	"time"

	model "github.com/machinefabric/capdag-go/formal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// checkAt is a host's check on a clock the test moves.
func checkAt(now *time.Time) *hostCheck {
	return &hostCheck{now: func() time.Time { return *now }}
}

func checkedRecord(id string, refused bool) InstalledCartridgeRecord {
	record := InstalledCartridgeRecord{Id: id, Channel: "release", Version: "1.0.0", Sha256: strings.Repeat("a", 64)}
	if refused {
		record.AttachmentError = &CartridgeAttachmentError{Kind: CartridgeAttachmentErrorKindDuplicate, Message: id + " is refused"}
	}
	return record
}

func nextOf(t *testing.T, check *hostCheck, host []InstalledCartridgeRecord) hostNext {
	t.Helper()
	next, err := check.next(host)
	require.NoError(t, err)
	return next
}

// ask asks every cartridge the check says to, and answers their ids.
func ask(t *testing.T, check *hostCheck, host []InstalledCartridgeRecord) []string {
	t.Helper()
	next := nextOf(t, check, host)
	require.Equal(t, hostStepCheck, next.step)
	var ids []string
	for _, target := range next.targets {
		check.asked(target, RequestKey{Xid: NewMessageIdFromUint(1), Rid: NewMessageIdRandom()})
		ids = append(ids, target.Id)
	}
	return ids
}

// TEST7424: whether a host is ready, and which of its cartridges are checked
// next. The first attached one is, in attach order, past those the host refused;
// one that fails leaves the next to be checked. A host with none left to check
// is ready; one that answered no check is not.
func Test7424_a_host_is_checked_by_its_attached_cartridges_in_turn(t *testing.T) {
	now := time.Now()
	host := []InstalledCartridgeRecord{checkedRecord("twin", true), checkedRecord("first", false), checkedRecord("second", false)}
	assert.Equal(t, hostStepReady, nextOf(t, checkAt(&now), host[:1]).step, "nothing attached is not checked")
	check := checkAt(&now)
	assert.Equal(t, []string{"first"}, ask(t, check, host))
	assert.Equal(t, hostStepWait, nextOf(t, check, host).step, "one at a time")
	failures := check.answered(NewErr(check.unanswered()[0].Rid, "BROKEN", AttributionClassEnvironment, "it is broken", nil))
	require.Len(t, failures, 1)
	assert.Equal(t, "first", failures[0].cartridge.Id)
	assert.Contains(t, failures[0].why, "it is broken")
	assert.Equal(t, []string{"second"}, ask(t, check, host))

	// Nothing answers the second: the host answered one check, so it is ready
	// with nothing attached.
	now = now.Add(HostPatience)
	assert.Empty(t, check.overdue(), "its patience ends before the check does")
	now = nextOf(t, check, host).until
	assert.Len(t, check.overdue(), 1)
	assert.Equal(t, hostStepReady, nextOf(t, check, host).step)

	// A host that answers none is not ready, also when it stops listing the one
	// that was asked.
	check = checkAt(&now)
	assert.Equal(t, []string{"first"}, ask(t, check, host[1:2]))
	now = now.Add(IdentityProbeTimeout)
	check.overdue()
	for _, held := range [][]InstalledCartridgeRecord{host[1:2], host[:1]} {
		next := nextOf(t, check, held)
		assert.Equal(t, hostStepUnanswered, next.step)
		assert.Contains(t, next.why, "timed out")
	}
}

// TEST25068: past a host's patience every cartridge not yet asked is asked at
// once, so what silent ones cost does not grow with their number.
func Test25068_past_its_patience_a_host_is_asked_every_cartridge_at_once(t *testing.T) {
	now := time.Now()
	var host []InstalledCartridgeRecord
	for n := 0; n < 20; n++ {
		host = append(host, checkedRecord(fmt.Sprintf("c%d", n), false))
	}
	check := checkAt(&now)
	assert.Equal(t, []string{"c0"}, ask(t, check, host))
	next := nextOf(t, check, host)
	assert.Equal(t, hostStepWait, next.step)
	assert.True(t, next.until.Equal(now.Add(HostPatience)))
	now = now.Add(HostPatience)
	assert.Len(t, ask(t, check, host), 19, "all the others, at once")
	assert.Equal(t, hostStepWait, nextOf(t, check, host).step)
}

// TEST25069: the check keeps the model's rule: for every host of up to three
// cartridges, within its patience and past it, it does next what the model's
// table says.
func Test25069_a_host_check_does_what_the_model_says(t *testing.T) {
	type row struct {
		Host  []string    `json:"host"`
		Spent bool        `json:"spent"`
		Next  interface{} `json:"next"`
	}
	standings := map[string]model.Standing{
		"asked": model.StandingAsked{}, "passed": model.StandingPassed{},
		"failed": model.StandingFailed{}, "silent": model.StandingSilent{},
	}
	rows := bifaciRows[row](t, "ready")
	require.Len(t, rows, 518)
	for _, row := range rows {
		now := time.Now()
		check := checkAt(&now)
		var host []InstalledCartridgeRecord
		for n, name := range row.Host {
			host = append(host, checkedRecord(fmt.Sprintf("c%d", n), name == "refused"))
			if standing, made := standings[name]; made {
				check.asked(CartridgeAddressOf(&host[n]), RequestKey{Xid: NewMessageIdFromUint(1), Rid: NewMessageIdRandom()})
				check.checks[len(check.checks)-1].standing = standing
			}
		}
		if row.Spent {
			// A host's patience runs from its first check: one not asked yet
			// has all of it.
			if len(check.checks) == 0 {
				continue
			}
			now = now.Add(HostPatience)
		}
		next := nextOf(t, check, host)
		var said interface{}
		switch next.step {
		case hostStepReady:
			said = "ready"
		case hostStepUnanswered:
			said = "unanswered"
		case hostStepWait:
			said = "wait"
		case hostStepCheck:
			places := []interface{}{}
			for _, target := range next.targets {
				for n := range host {
					if target.Names(&host[n]) {
						places = append(places, float64(n))
					}
				}
			}
			said = map[string]interface{}{"check": places}
		}
		require.Equal(t, row.Next, said, "%+v", row)
	}
}
