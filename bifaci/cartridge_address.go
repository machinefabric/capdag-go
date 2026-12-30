package bifaci

import "fmt"

// TargetCartridgeMeta is the REQ meta key the switch names the cartridge a
// call is addressed to under (CartridgeAddress.ToMeta). Only the switch
// writes it, and the host that receives the REQ delivers it to that
// cartridge. (matches Rust TARGET_CARTRIDGE_META)
const TargetCartridgeMeta = "target_cartridge"

// CartridgeAddress is the full identity a cartridge is addressed by: its
// registry (nil for a dev cartridge), channel, id, version and the SHA-256
// of its directory. An id alone does not name one cartridge: two
// registries, channels or versions may carry it. (matches Rust
// CartridgeAddress)
type CartridgeAddress struct {
	RegistryURL *string
	Channel     CartridgeChannel
	Id          string
	Version     string
	Sha256      string
}

// CartridgeAddressOf is the address of an installed cartridge.
func CartridgeAddressOf(record *InstalledCartridgeRecord) CartridgeAddress {
	return CartridgeAddress{
		RegistryURL: record.RegistryURL,
		Channel:     CartridgeChannel(record.Channel),
		Id:          record.Id,
		Version:     record.Version,
		Sha256:      record.Sha256,
	}
}

func sameRegistry(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

// Equal reports whether two addresses name the same cartridge.
func (a CartridgeAddress) Equal(b CartridgeAddress) bool {
	return sameRegistry(a.RegistryURL, b.RegistryURL) &&
		a.Channel == b.Channel &&
		a.Id == b.Id &&
		a.Version == b.Version &&
		a.Sha256 == b.Sha256
}

// Names reports whether this address names the installed cartridge record.
func (a CartridgeAddress) Names(record *InstalledCartridgeRecord) bool {
	return a.Equal(CartridgeAddressOf(record))
}

func (a CartridgeAddress) String() string {
	registry := "dev"
	if a.RegistryURL != nil {
		registry = *a.RegistryURL
	}
	return fmt.Sprintf("%s %s (%s, %s, sha256 %s)", a.Id, a.Version, a.Channel, registry, a.Sha256)
}

// ToMeta is the identity as the REQ meta value under TargetCartridgeMeta: a
// map of its five fields, registry_url nil for a dev cartridge.
func (a CartridgeAddress) ToMeta() map[string]interface{} {
	var registry interface{}
	if a.RegistryURL != nil {
		registry = *a.RegistryURL
	}
	return map[string]interface{}{
		"registry_url": registry,
		"channel":      string(a.Channel),
		"id":           a.Id,
		"version":      a.Version,
		"sha256":       a.Sha256,
	}
}

// Stamp addresses req to this cartridge: its meta names it under
// TargetCartridgeMeta.
func (a CartridgeAddress) Stamp(req *Frame) {
	if req.Meta == nil {
		req.Meta = make(map[string]interface{})
	}
	req.Meta[TargetCartridgeMeta] = a.ToMeta()
}

// CartridgeAddressFromMeta is the identity a REQ meta value under
// TargetCartridgeMeta names. Anything but a map of exactly the five fields,
// each of its type, is refused, naming what is wrong. The map arrives as a
// CBOR decoder gives it (interface keys) or as a frame built in this
// process holds it (string keys).
func CartridgeAddressFromMeta(value interface{}) (CartridgeAddress, error) {
	fields := make(map[string]interface{})
	switch m := value.(type) {
	case map[string]interface{}:
		for k, v := range m {
			fields[k] = v
		}
	case map[interface{}]interface{}:
		for k, v := range m {
			key, ok := k.(string)
			if !ok {
				return CartridgeAddress{}, fmt.Errorf("'%s' has a key that is not text: %v", TargetCartridgeMeta, k)
			}
			fields[key] = v
		}
	default:
		return CartridgeAddress{}, fmt.Errorf("'%s' is not a map: %v", TargetCartridgeMeta, value)
	}
	for key := range fields {
		switch key {
		case "registry_url", "channel", "id", "version", "sha256":
		default:
			return CartridgeAddress{}, fmt.Errorf("'%s' has an unknown field '%s'", TargetCartridgeMeta, key)
		}
	}
	text := func(name string) (string, error) {
		field, present := fields[name]
		if !present {
			return "", fmt.Errorf("'%s' has no '%s'", TargetCartridgeMeta, name)
		}
		s, ok := field.(string)
		if !ok {
			return "", fmt.Errorf("'%s.%s' is not text: %v", TargetCartridgeMeta, name, field)
		}
		return s, nil
	}
	var address CartridgeAddress
	registry, present := fields["registry_url"]
	if !present {
		return CartridgeAddress{}, fmt.Errorf("'%s' has no 'registry_url'", TargetCartridgeMeta)
	}
	switch r := registry.(type) {
	case nil:
	case string:
		address.RegistryURL = &r
	default:
		return CartridgeAddress{}, fmt.Errorf("'%s.registry_url' is neither text nor null: %v", TargetCartridgeMeta, registry)
	}
	channel, err := text("channel")
	if err != nil {
		return CartridgeAddress{}, err
	}
	if address.Channel, err = ParseCartridgeChannel(channel); err != nil {
		return CartridgeAddress{}, fmt.Errorf("'%s.channel': %v", TargetCartridgeMeta, err)
	}
	if address.Id, err = text("id"); err != nil {
		return CartridgeAddress{}, err
	}
	if address.Version, err = text("version"); err != nil {
		return CartridgeAddress{}, err
	}
	if address.Sha256, err = text("sha256"); err != nil {
		return CartridgeAddress{}, err
	}
	return address, nil
}

// takeTargetCartridge removes the address a REQ names from its meta and
// returns it: present reports whether it named one, and err whether what it
// named is not an address.
func takeTargetCartridge(req *Frame) (address CartridgeAddress, present bool, err error) {
	if req.Meta == nil {
		return CartridgeAddress{}, false, nil
	}
	value, present := req.Meta[TargetCartridgeMeta]
	if !present {
		return CartridgeAddress{}, false, nil
	}
	delete(req.Meta, TargetCartridgeMeta)
	if len(req.Meta) == 0 {
		req.Meta = nil
	}
	address, err = CartridgeAddressFromMeta(value)
	return address, true, err
}

// checkOutcome is what the identity check of one cartridge of a host came to.
type checkOutcome int

const (
	// checkPassed: it echoed the nonce.
	checkPassed checkOutcome = iota
	// checkFailed: it, or its host for it, answered otherwise.
	checkFailed
	// checkSilent: nothing answered in time.
	checkSilent
)

// hostReadiness is what a switch does next about whether a host is ready.
type hostReadiness int

const (
	// hostCheckNext: check the cartridge named beside it.
	hostCheckNext hostReadiness = iota
	hostReady
	// hostUnanswered: the host answered no check at all.
	hostUnanswered
)

// hostReadinessOf is whether a host is ready, from the cartridges it holds and
// what the checks made of it so far came to; next is the cartridge to check
// when that is what is to be done.
//
// One cartridge that echoes proves the host's whole path, so the host is ready
// with the first that passes. A cartridge that does not pass is no longer
// attached, and the next attached one is checked, in attach order. A host with
// none left to check is ready with nothing attached, as a host that never had
// one is: its cartridges are at fault, and each says why. Only a host that
// answered none of its checks is not ready.
func hostReadinessOf(cartridges []InstalledCartridgeRecord, checked []checkOutcome) (readiness hostReadiness, next CartridgeAddress) {
	silent := len(checked) > 0
	for _, check := range checked {
		if check == checkPassed {
			return hostReady, CartridgeAddress{}
		}
		silent = silent && check == checkSilent
	}
	for i := range cartridges {
		if cartridges[i].AttachmentError == nil {
			return hostCheckNext, CartridgeAddressOf(&cartridges[i])
		}
	}
	if silent {
		return hostUnanswered, CartridgeAddress{}
	}
	return hostReady, CartridgeAddress{}
}

// hasAttached reports whether a host that says it holds cartridges has one to
// check.
func hasAttached(cartridges []InstalledCartridgeRecord) bool {
	readiness, _ := hostReadinessOf(cartridges, nil)
	return readiness == hostCheckNext
}
