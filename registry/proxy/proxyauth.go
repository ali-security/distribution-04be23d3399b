package proxy

import (
	"context"
	"net/url"
	"strings"

	dcontext "github.com/docker/distribution/context"
	"github.com/docker/distribution/registry/client/auth"
	"github.com/docker/distribution/registry/client/auth/challenge"
)

type userpass struct {
	username string
	password string
}

type credentials struct {
	creds map[string]userpass
}

func (c credentials) Basic(u *url.URL) (string, string) {
	up := c.creds[u.String()]

	return up.username, up.password
}

func (c credentials) RefreshToken(u *url.URL, service string) string {
	return ""
}

func (c credentials) SetRefreshToken(u *url.URL, service, token string) {
}

// configureAuth stores credentials for challenge responses
func (r *remoteAuthChallenger) configureAuth(ctx context.Context, username, password string) (auth.CredentialStore, error) {
	resp, err := auth.NewHTTPClient(r.transport).Get(r.remoteURL.String() + "/v2/")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	creds := map[string]userpass{}
	for _, c := range challenge.ResponseChallenges(resp) {
		if realm := r.discoveryRealm(ctx, c); realm != nil {
			creds[realm.String()] = userpass{
				username: username,
				password: password,
			}
		}
	}

	return credentials{creds: creds}, nil
}

func (r *remoteAuthChallenger) discoveryRealm(ctx context.Context, c challenge.Challenge) *url.URL {
	if !strings.EqualFold(c.Scheme, "bearer") {
		return nil
	}
	realm, trusted := r.trustedRealm(c.Parameters["realm"])
	logger := dcontext.GetLogger(ctx)
	if trusted {
		logger.Infof("Discovered token authentication origin: %s", challenge.CanonicalOrigin(realm))
		return realm
	}
	if origin := challenge.HTTPSOrigin(realm); origin != "" {
		logger.Warnf("Ignoring Bearer challenge: untrusted token realm at %s", origin)
	} else {
		logger.Warn("Ignoring Bearer challenge: invalid sign-in URL")
	}
	return nil
}

func (r *remoteAuthChallenger) trustedRealm(raw string) (*url.URL, bool) {
	realm, err := url.Parse(raw)
	if err != nil || realm.User != nil || realm.Scheme != "https" {
		return nil, false
	}
	upstream, target := challenge.CanonicalOrigin(&r.remoteURL), challenge.CanonicalOrigin(realm)
	if target == "" {
		return nil, false
	}
	if r.remoteURL.Scheme != "https" || upstream == "" {
		return realm, false
	}
	// Docker Hub serves its registry and token endpoint on separate hosts.
	if upstream == target || (upstream == "https://registry-1.docker.io" && target == "https://auth.docker.io") {
		return realm, true
	}
	_, listed := r.trustedOrigins[target]
	return realm, listed && challenge.HTTPSOrigin(realm) != ""
}
