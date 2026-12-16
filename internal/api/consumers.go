package api

import (
	"crypto/sha256"
	"crypto/subtle"
	"fmt"
	"strings"
)

// scope is what a consumer may read.
type scope string

const (
	// logsRead is searching and reading records, and everything about collection.
	logsRead scope = "logs:read"
	// feedRead is reading every record once, in order, from /v1/log-feed.
	feedRead scope = "feed:read"
	// statusRead is collection health and recorded gaps, without any record.
	statusRead scope = "status:read"
)

// consumer is a caller allowed to use the API; its token is in the environment variable Key.
type consumer struct {
	Name     string
	Key      string
	Scopes   []scope
	Optional bool // without a token it's off, instead of stopping the API
}

// consumers may use the API; adding one takes a line here, a Cove key and a line in docker-compose.yml.
var consumers = []consumer{
	{Name: "cli", Key: "BLACKBOX_CLI_TOKEN", Scopes: []scope{logsRead}},
	{Name: "vista", Key: "SHARED_BLACKBOX_VISTA_TOKEN", Scopes: []scope{logsRead}},
	{Name: "wake", Key: "SHARED_BLACKBOX_WAKE_TOKEN", Scopes: []scope{feedRead, statusRead}, Optional: true},
}

// minTokenLength is the shortest token the API accepts from Cove.
const minTokenLength = 32

// credential is a consumer and its token's digest; the token itself isn't kept.
type credential struct {
	consumer consumer
	digest   [sha256.Size]byte
}

// loadCredentials refuses a missing, short or shared token, so such a deploy fails at start; an optional consumer without one is off.
func loadCredentials(getenv func(string) string, list []consumer) ([]credential, error) {
	creds := make([]credential, 0, len(list))
	owners := make(map[[sha256.Size]byte]string, len(list))
	for _, c := range list {
		token := strings.TrimSpace(getenv(c.Key))
		switch {
		case token == "" && c.Optional:
			continue
		case token == "":
			return nil, fmt.Errorf("api: %s's token, %s, isn't set: create it in Cove (generate %s 64) and pass it through in docker-compose.yml", c.Name, c.Key, c.Key)
		case len(token) < minTokenLength:
			return nil, fmt.Errorf("api: %s's token, %s, is %d characters; it needs at least %d: generate a new one in Cove (generate %s 64)", c.Name, c.Key, len(token), minTokenLength, c.Key)
		}
		digest := sha256.Sum256([]byte(token))
		if other, ok := owners[digest]; ok {
			return nil, fmt.Errorf("api: %s and %s have the same token: each consumer needs its own, so generate a new %s in Cove (generate %s 64)", other, c.Name, c.Key, c.Key)
		}
		owners[digest] = c.Name
		creds = append(creds, credential{consumer: c, digest: digest})
	}
	return creds, nil
}

// identify finds the token's consumer, comparing every digest in constant time.
func identify(creds []credential, token string) (consumer, bool) {
	digest := sha256.Sum256([]byte(token))
	var found consumer
	ok := false
	for _, c := range creds {
		if subtle.ConstantTimeCompare(digest[:], c.digest[:]) == 1 {
			found, ok = c.consumer, true
		}
	}
	return found, ok
}

// may reports whether the consumer has any of the scopes.
func (c consumer) may(scopes ...scope) bool {
	for _, have := range c.Scopes {
		for _, s := range scopes {
			if have == s {
				return true
			}
		}
	}
	return false
}

// ConsumerInfo is a consumer as `blackbox consumers` shows it: whether its token is set, never the token.
type ConsumerInfo struct {
	Name     string
	Key      string
	Scopes   []string
	Token    string // "present", "missing", "too short", or "off" for an optional consumer without one
	Optional bool
}

// Consumers describes every consumer and its token's state.
func Consumers(getenv func(string) string) []ConsumerInfo {
	out := make([]ConsumerInfo, 0, len(consumers))
	for _, c := range consumers {
		info := ConsumerInfo{Name: c.Name, Key: c.Key, Token: "present", Optional: c.Optional}
		for _, s := range c.Scopes {
			info.Scopes = append(info.Scopes, string(s))
		}
		switch token := strings.TrimSpace(getenv(c.Key)); {
		case token == "" && c.Optional:
			info.Token = "off"
		case token == "":
			info.Token = "missing"
		case len(token) < minTokenLength:
			info.Token = "too short"
		}
		out = append(out, info)
	}
	return out
}
