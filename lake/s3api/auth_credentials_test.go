package s3api

import (
	"strings"
	"testing"
)

func TestParseIdentities(t *testing.T) {
	iam, err := parseIdentities(strings.NewReader(`{"identities": [
		{"name": "alice", "credentials": [{"accessKey": "A1", "secretKey": "s1"}, {"accessKey": "A2", "secretKey": "s2"}]},
		{"name": "bob", "credentials": [{"accessKey": "B1", "secretKey": "s/3+="}]},
		{"name": "disabled"}
	]}`), "us-east-1")
	if err != nil {
		t.Fatal(err)
	}
	for accessKey, want := range map[string]struct{ name, secretKey string }{
		"A1": {"alice", "s1"}, "A2": {"alice", "s2"}, "B1": {"bob", "s/3+="},
	} {
		if got := iam.credentials[accessKey]; got.identity == nil || got.identity.Name != want.name || got.secretKey != want.secretKey {
			t.Errorf("credential %s = %+v, want %+v", accessKey, got, want)
		}
	}
	if len(iam.credentials) != 3 {
		t.Errorf("%d credentials, want 3", len(iam.credentials))
	}
}

func TestParseIdentitiesErrors(t *testing.T) {
	for name, tt := range map[string]struct{ json, want string }{
		"empty":             {``, "EOF"},
		"no identities":     {`{}`, "no credentials"},
		"no credentials":    {`{"identities": [{"name": "a"}]}`, "no credentials"},
		"no name":           {`{"identities": [{"credentials": [{"accessKey": "A", "secretKey": "hush"}]}]}`, "has no name"},
		"name twice":        {`{"identities": [{"name": "a"}, {"name": "a"}]}`, "listed twice"},
		"access key twice":  {`{"identities": [{"name": "a", "credentials": [{"accessKey": "A", "secretKey": "hush"}]}, {"name": "b", "credentials": [{"accessKey": "A", "secretKey": "hush"}]}]}`, "already in use"},
		"no access key":     {`{"identities": [{"name": "a", "credentials": [{"secretKey": "hush"}]}]}`, "accessKey must"},
		"no secret key":     {`{"identities": [{"name": "a", "credentials": [{"accessKey": "A"}]}]}`, "no secretKey"},
		"keys swapped":      {`{"identities": [{"name": "a", "credentials": [{"accessKey": "hush/hush", "secretKey": "A"}]}]}`, "accessKey must"},
		"unenforced action": {`{"identities": [{"name": "a", "actions": ["Read"], "credentials": [{"accessKey": "A", "secretKey": "hush"}]}]}`, `unknown field "actions"`},
		"trailing data":     {`{"identities": [{"name": "a", "credentials": [{"accessKey": "A", "secretKey": "hush"}]}]} {}`, "unexpected data"},
	} {
		_, err := parseIdentities(strings.NewReader(tt.json), "us-east-1")
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: error %v, want %q", name, err, tt.want)
		} else if strings.Contains(err.Error(), "hush") {
			t.Errorf("%s: error contains the secret key: %v", name, err)
		}
	}
}
