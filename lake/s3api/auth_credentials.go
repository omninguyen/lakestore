package s3api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
)

// Identity is who a request acts as.
type Identity struct {
	Name string
}

type credential struct {
	identity  *Identity
	secretKey string
}

// IdentityAccessManagement knows the identities that may use the gateway. A
// valid identity has full access, like the account that owns the buckets.
type IdentityAccessManagement struct {
	region      string // the region that signatures must be for
	credentials map[string]credential
}

// identityFile is the format of the file that lists the identities. An
// identity can have several credentials, so that a key can be replaced without
// interruption.
type identityFile struct {
	Identities []struct {
		Name        string `json:"name"`
		Credentials []struct {
			AccessKey string `json:"accessKey"`
			SecretKey string `json:"secretKey"`
		} `json:"credentials"`
	} `json:"identities"`
}

// accessKeyFormat is the AWS format, without its length limits. It leaves out
// the characters that separate the parts of an Authorization header.
var accessKeyFormat = regexp.MustCompile(`^\w+$`)

// loadIdentities reads the identity file at path.
func loadIdentities(path, region string) (*IdentityAccessManagement, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	iam, err := parseIdentities(f, region)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return iam, nil
}

func parseIdentities(r io.Reader, region string) (*IdentityAccessManagement, error) {
	var file identityFile
	dec := json.NewDecoder(r)
	// A field such as "actions" would look as if it limited access.
	dec.DisallowUnknownFields()
	if err := dec.Decode(&file); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("unexpected data after the first JSON value")
	}

	iam := &IdentityAccessManagement{region: region, credentials: make(map[string]credential)}
	names := make(map[string]bool)
	for i, id := range file.Identities {
		if id.Name == "" {
			return nil, fmt.Errorf("identity %d has no name", i+1)
		}
		if names[id.Name] {
			return nil, fmt.Errorf("identity %q is listed twice", id.Name)
		}
		names[id.Name] = true
		identity := &Identity{Name: id.Name}
		for i, c := range id.Credentials {
			// Errors give the position and not the access key, which is the
			// secret key if the two were swapped by mistake.
			if !accessKeyFormat.MatchString(c.AccessKey) {
				return nil, fmt.Errorf("identity %q, credential %d: accessKey must consist of letters, digits and underscores", id.Name, i+1)
			}
			if c.SecretKey == "" {
				return nil, fmt.Errorf("identity %q, credential %d: no secretKey", id.Name, i+1)
			}
			if _, ok := iam.credentials[c.AccessKey]; ok {
				return nil, fmt.Errorf("identity %q, credential %d: accessKey is already in use", id.Name, i+1)
			}
			iam.credentials[c.AccessKey] = credential{identity: identity, secretKey: c.SecretKey}
		}
	}
	if len(iam.credentials) == 0 {
		return nil, errors.New("no credentials")
	}
	return iam, nil
}
