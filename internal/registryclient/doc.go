// Package registryclient is a copy of the registry client auth code of
// distribution/distribution. Version 3 of that module moved the code to an
// internal package, so Kraken can no longer import it.
//
// Upstream:
//
//	Repo:    https://github.com/distribution/distribution
//	Tag:     v3.1.4
//	Commit:  fc2200e74c2adf7378c96147770e1c13f1fb286f
//	Path:    internal/client
//	License: Apache-2.0, the same license as Kraken (see LICENSE)
//
// Copied files, with the same relative paths as upstream:
//
//	errors.go, errors_test.go
//	auth/api_version.go, auth/session.go, auth/session_test.go
//	auth/challenge/addr.go, auth/challenge/authchallenge.go,
//	auth/challenge/authchallenge_test.go,
//	auth/challenge/filteringmanager.go
//	transport/transport.go
//
// Local changes:
//
//   - Every file has a header that names its upstream source.
//   - The root package is named registryclient, not client.
//   - Import paths point at this copy. errcode and testutil come from
//     github.com/docker/distribution (v2), not from v3.
//   - errors.go has a blank import of the v2 registry/api/v2 package. In the
//     v2 module, that package registers the registry error codes.
//   - auth/session.go wraps token request errors with the HTTP status.
//   - auth/session.go and auth/session_test.go have nolint comments on
//     deferred Body.Close calls.
//   - auth/session_test.go has the mustNewRequest helper and checked type
//     assertions, for Kraken's lint rules.
//   - auth/session_local_test.go is a Kraken file. It is not from upstream.
//
// Dependency scanners do not see copied code. To update, copy the files
// from a newer upstream tag, apply the local changes again, and update
// this file.
package registryclient
