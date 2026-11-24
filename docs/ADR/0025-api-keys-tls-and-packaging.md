# ADR-0025: API keys, TLS and packaging

Status: Accepted (2026-11-24)

## Context
Until M11, anyone who could reach the server's port could start, signal or cancel any
run, poll and complete any task, and read every history: workflow inputs, model
outputs, approval notes. The default listen address was loopback, which kept that safe
on one laptop, but nothing stopped `-addr 0.0.0.0:7233`. Trying Tenacity also meant
cloning the repository and building from source, and the module path (`tenacity`)
could not be imported by another project.

M12 makes it something another team can install and run on a shared network. It is not
multi-tenant security: tenants remain a scheduling and budgeting concept (DESIGN §3).

## Decision
1. **API keys with three roles.** `tenacity keygen -name N -role R` prints a random key
   (`tnc_` + 64 hex digits) once, and a keys-file line `N R sha256:HEX`. The server
   loads the file with `-auth-keys` (or `$TENACITY_AUTH_KEYS`) and keeps only hashes.
   Requests carry `Authorization: Bearer KEY`.
   * `client`: start and signal workflows, read runs and histories;
   * `worker`: poll, complete, fail and heartbeat tasks, read runs;
   * `admin`: everything, including `/v1/admin/*`.

   401 `unauthenticated` for a missing or unknown key, 403 `permission_denied` for a
   role that may not make the call. `/healthz` is open. Keys are looked up by the
   SHA-256 of the presented key, so the comparison leaks nothing an attacker can use
   without a preimage. Errors never echo a key: a raw key pasted into the keys file
   is reported by line number only.
2. **Keys never travel on a command line.** Clients read `$TENACITY_API_KEY` (and
   `$TENACITY_CA_FILE` for a private CA); `client.NewWithOptions` sets both in code.
   Workers, the CLI and every harness pick them up without changes, because they all
   build on `client.New`.
3. **No accidental open server.** Single-node `server` refuses to listen on a
   non-loopback address without keys, unless `-insecure` says the network is private
   (the compose file does this inside its own network).
4. **TLS in the server.** `-tls-cert` and `-tls-key` serve HTTPS (TLS 1.2+). Terminating
   TLS at a proxy also works; the server does not care.
5. **Packaging.** The module is `github.com/kaushik-3009/tenacity`. A static image
   (`Dockerfile`, distroless, non-root, `tenacity health` as its health check), a
   compose file with Postgres, server and an example worker, and a release workflow
   that publishes binaries for five platforms and a multi-arch image on version tags.
   `tenacity dev` runs a server and an example worker in one process on loopback;
   `examples/starter` is the smallest program to copy.

## Consequences
* A leaked key is good until it is removed from the file and the server restarted;
  there is no live reload or expiry. Rotation is: add the new key, move clients,
  remove the old one.
* Roles are coarse. A worker key can complete any task on any queue, and a client key
  can signal any run. Per-queue or per-tenant scoping waits until tenants become a
  security boundary.
* Cluster mode rejects `-auth-keys` and TLS for now: its Raft and forwarding endpoints
  share the port and peers would need their own credentials. Cluster nodes must run on
  a private network.
* The `/healthz` endpoint reveals that a Tenacity server is listening, nothing more.

## Alternatives
* **mTLS only.** Strong, but every worker and CLI user needs a certificate, which is
  a lot to ask of someone trying the product. Keys can be added on top of mTLS later.
* **JWTs or OIDC.** Useful when an identity provider exists; a keys file has no
  dependencies and covers a single team. A verifier can replace the lookup later
  behind the same middleware.
* **Keys on the command line or in the keys file in plain text.** Rejected: both end
  up in shell history, `ps` output, backups and screenshots.
