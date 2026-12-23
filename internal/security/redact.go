package security

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"sync"

	"github.com/ysofologis/web3_boosters/internal/outbox"
)

// demoPIIKey is used only when PII_HASH_KEY is unset in local development.
const demoPIIKey = "web3_boosters_local_dev_pii_key"

// Redactor replaces player identifiers with deterministic HMAC pseudonyms.
type Redactor struct {
	key []byte
}

// NewRedactor creates a Redactor from the provided key.
func NewRedactor(key []byte) *Redactor {
	if len(key) == 0 {
		key = []byte(demoPIIKey)
	}
	return &Redactor{key: key}
}

var (
	defaultRedactorOnce sync.Once
	defaultRedactor     *Redactor
)

// DefaultRedactor reads PII_HASH_KEY once (falling back to the local demo key).
func DefaultRedactor() *Redactor {
	defaultRedactorOnce.Do(func() {
		defaultRedactor = NewRedactor([]byte(os.Getenv("PII_HASH_KEY")))
	})
	return defaultRedactor
}

// Pseudonym returns a stable, non-reversible identifier for a player/account value.
func (r *Redactor) Pseudonym(tenantID, value string) string {
	mac := hmac.New(sha256.New, r.key)
	mac.Write([]byte(tenantID + "\x00" + value))
	return "redacted_" + hex.EncodeToString(mac.Sum(nil))[:16]
}

// RedactEvent returns a copy of the event with player identifiers pseudonymised
// in the JSON payload, preserving analytical and reconciliation fields.
func (r *Redactor) RedactEvent(ev outbox.Event) (outbox.Event, error) {
	if len(ev.Payload) == 0 {
		return ev, nil
	}
	var v any
	if err := json.Unmarshal(ev.Payload, &v); err != nil {
		return ev, err
	}
	v = r.redactValue(v, ev.TenantID)
	payload, err := json.Marshal(v)
	if err != nil {
		return ev, err
	}
	ev.Payload = payload
	return ev, nil
}

// RedactString replaces every "<tenant>:player:<id>" occurrence with a
// deterministic pseudonym, even inside composite transaction or posting IDs.
func (r *Redactor) RedactString(tenantID, s string) string {
	if tenantID == "" || !strings.Contains(s, ":player:") {
		return s
	}
	re := regexp.MustCompile(regexp.QuoteMeta(tenantID) + `:player:([^:"]+)`)
	prefix := tenantID + ":player:"
	return re.ReplaceAllStringFunc(s, func(match string) string {
		return prefix + r.Pseudonym(tenantID, strings.TrimPrefix(match, prefix))
	})
}

func (r *Redactor) redactValue(v any, tenantID string) any {
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			if s, ok := val.(string); ok && sensitiveKey(k) {
				x[k] = r.Pseudonym(tenantID, s)
				continue
			}
			x[k] = r.redactValue(val, tenantID)
		}
		return x
	case []any:
		for i, item := range x {
			x[i] = r.redactValue(item, tenantID)
		}
		return x
	case string:
		return r.RedactString(tenantID, x)
	default:
		return v
	}
}

func sensitiveKey(k string) bool {
	switch k {
	case "player_id", "account_id", "owner_id", "external_player_id":
		return true
	default:
		return false
	}
}
