# StreamRune Vault Crypto

HashiCorp Vault Transit Engine-backed `CryptoEngine` implementation. Encryption and decryption are performed by the Vault Transit Engine; key material never leaves Vault.

## Prerequisites

- HashiCorp Vault running with Transit Engine enabled
- A Vault token whose policy grants the capabilities in *Vault Token Policy* below
- The Vault address and token, passed to the builder (`vaultAddress` defaults to `http://localhost:8200`, a plain-HTTP development convenience — use an `https://` address in production); the engine reads no environment variables itself

Enable Transit Engine in Vault:
```bash
vault secrets enable transit
```

## Vault Token Policy

The engine needs these capabilities on its transit mount. The policy below is for a mount named `transit`; use your `engineMount` in its place:

```hcl
path "transit/encrypt/+" {
  capabilities = ["create", "update"]
}
path "transit/decrypt/+" {
  capabilities = ["update"]
}
path "transit/keys/+" {
  capabilities = ["read", "delete"]
}
path "transit/keys/+/config" {
  capabilities = ["update"]
}
```

- `create` and `update` on `encrypt/+`: transit creates a subject's key on the subject's first encrypt, which needs `create`. With `update` alone, Vault refuses to encrypt for a subject that has no key yet.
- `update` on `decrypt/+`.
- `read` on `keys/+`: `isKeyAvailable`, the key-identity record a forget keeps for `reinstate`, and `reinstate` itself.
- `delete` on `keys/+` and `update` on `keys/+/config`: a forget sets `deletion_allowed=true` on the subject's key and then deletes it. `+` matches one path segment, so `keys/+` does not cover the `/config` path and the fourth rule is needed.

The policy covers every key in the mount, so give StreamRune a transit mount of its own.

## Usage

```java
HttpClient httpClient = HttpClient.newHttpClient();

VaultCryptoEngine engine = VaultCryptoEngine.builder()
    .httpClient(httpClient)
    .vaultAddress("http://localhost:8200")
    .token(System.getenv("VAULT_TOKEN"))
    .engineMount("transit")
    // Required: Vault's transit engine re-creates a deleted key on the next encrypt, so terminal
    // GDPR erasure needs a durable tombstone store. build() throws IllegalStateException without it.
    .forgottenSubjectStore(new JdbcForgottenSubjectStore(dataSource))
    .build();

SubjectId subject = SubjectId.of("customer-42");

// Encrypt
byte[] ciphertext = engine.encrypt(subject, "PII data".getBytes(StandardCharsets.UTF_8));

// Decrypt
byte[] plaintext = engine.decrypt(subject, ciphertext);

// Check existence (advisory)
boolean exists = engine.isKeyAvailable(subject);
```

## Key Components

| Component | Description |
|---|---|
| `VaultCryptoEngine` | Implements `CryptoEngine` backed by Vault Transit Engine |
| `Builder` | `.httpClient(HttpClient)`, `.vaultAddress(String)`, `.token(String)` or `.tokenSupplier(Supplier<String>)` (see *Token renewal*), `.engineMount(String)`, **`.forgottenSubjectStore(ForgottenSubjectStore)` (required — see *Terminal Erasure*)**, `.requestTimeout(Duration)` (default 10s, for the response headers and again for the body), `.maxRetries(int)` (default 2), `.retryDelay(Duration)` (default 200ms), `.revivalIdentityMargin(Duration)` (default 60s — a safety bound for `reinstate`; raising it is always safe) |

## Resilience

Transient failures — connection errors/timeouts and HTTP 429/5xx — are retried up to `maxRetries` times with exponential backoff starting at `retryDelay` and doubling per retry up to a 30s ceiling (a `retryDelay` above 30s is used as configured for every retry). All operations are idempotent against Vault transit, so retrying is safe. `isKeyAvailable` answers `false` only on a definitive HTTP 404; any other non-200 (403 token expiry, 5xx outage) throws so a live key is never misreported as absent.

Before its tombstone, a forget reads the key's creation time, the evidence `reinstate` needs. It waits at most 2 s for the response headers and 2 s for the body, and does not retry: with Vault down the tombstone is recorded after that time, without the evidence, and a later `reinstate` refuses.

## Vault Address

`vaultAddress` takes an absolute `http://` or `https://` address with a host, with or without a path. Trailing slashes are ignored. An address with user info (`http://user:password@vault:8200`) is refused, because Vault takes the token and nothing else. `build()` throws `IllegalStateException` for a blank address, `IllegalArgumentException` for any other it refuses, and does not repeat it in the message, because an address can carry credentials. It logs a `WARN` for an `http://` address of another host, over which the token and every plaintext travel unencrypted.

## Token renewal

`token(String)` is one token for the life of the engine. For a token that is replaced while the application runs, pass a supplier. The engine asks it once for every operation:

```java
Path sink = Path.of("/vault/secrets/token"); // the file Vault Agent keeps current
VaultCryptoEngine.builder()
    .tokenSupplier(
        () -> {
          try {
            return Files.readString(sink);
          } catch (IOException e) {
            throw new UncheckedIOException("cannot read the Vault token file", e);
          }
        })
```

White space around the token is ignored. A token with a space or a character outside ASCII inside it fails every operation. A supplier that throws or gives no token fails the operation with `CryptoOperationException`, which readers retry. It is called by many threads at once.

## Decrypt Error Classification

Vault transit answers HTTP 400 for several distinct causes, and the engine maps them by the response body:

- `"encryption key not found"` → `KeyNotFoundException` (→ `"[REDACTED]"`) if the subject has a tombstone, otherwise the bare `CryptoOperationException`: the key was not erased, Vault was restored without it or the mount is the wrong one, and readers wait. See [A lost key is not an erased one](../../docs/guide/advanced/gdpr-erasure.md#a-lost-key-is-not-an-erased-one).
- A deterministic verdict on the ciphertext itself — Vault's `"invalid ciphertext ..."` family (shape, base64, length) or the forwarded AEAD failure text `"message authentication failed"` → `CryptoMappingException`, the deterministic subtype the read-path classifiers quarantine instead of retrying. A stored value that is not `vault:v<N>:<base64>` is rejected the same way before any request is sent.
- Every other 400 stays the bare `CryptoOperationException` with Vault's error text preserved — including a version refused by the key's `min_decryption_version` policy (`"... disallowed by policy (too old)"`) and `"version is too new"`, which shares the `"invalid ciphertext"` prefix but is reversible (a lagging node, a restore from an older snapshot) rather than a verdict on the blob.

## Key Naming

Transit key names are `subject-<SHA-256 hex of the subjectId's UTF-8 bytes>`. The raw subjectId never appears in Vault request paths, key listings, or audit logs — it cannot redirect requests to other Vault paths (path injection) and subject IDs that are themselves PII (emails, usernames) are not leaked to Vault operators.

## Requirements

- Java 25
- Depends on `streamrune-core` and `streamrune-crypto-api`
- A `ForgottenSubjectStore` for the required tombstone (see *Terminal Erasure*). The
  `JdbcForgottenSubjectStore` used in the example above lives in `streamrune-postgres-crypto`
  (`org.streamrune.crypto.postgres`); any `ForgottenSubjectStore` implementation works.

## Installation

```groovy
// build.gradle
implementation("org.streamrune:streamrune-vault-crypto:1.1.1")
```

```kotlin
// build.gradle.kts
implementation("org.streamrune:streamrune-vault-crypto:1.1.1")
```

> A release resolves from `https://maven.streamrune.com`: see
> [Add StreamRune](../../docs/guide/getting-started.md#add-streamrune). The unsigned preview of the next release has a version of its
> own and needs the Maven Central snapshot repository: see
> [Preview builds](../../README.md#preview-builds). The [CHANGELOG](../../CHANGELOG.md) says what
> each release contains.

## Best Practices

- **Use with CachedCryptoEngine** — Vault round-trip latency (~1-5ms) makes caching essential for aggregate replay.
- **Token management** — prefer short-lived tokens that Vault Agent renews, and pass them with `tokenSupplier` (see *Token renewal*).
- **Network security** — run Vault on a private network; use TLS in production.
- **Wrap with CachedCryptoEngine** — reduces Vault API calls and costs.

## Terminal Erasure (crypto-shredding)

This backend **enforces terminal erasure via a per-subject tombstone**, exactly like the filesystem and PostgreSQL engines — which is why `build()` requires a persistent `ForgottenSubjectStore` (see *Usage*). Vault's transit engine re-creates a deleted key on the next `encrypt`, so a durable tombstone is what makes a forget terminal rather than a silent resurrection.

`deleteKey(subjectId)` writes the tombstone to the `ForgottenSubjectStore` **before** deleting the Vault transit key (safe ordering: a tombstoned-but-still-live key fails closed, whereas a deleted key with no tombstone would resurrect).

Transit creates each subject's key on its first encrypt with `deletion_allowed=false`, and refuses to delete such a key. After the tombstone, `deleteKey` therefore sets `deletion_allowed=true` on the key's config and then deletes the key, so a forget needs no step outside the engine. If Vault refuses (for example, the token lacks `update` on `<mount>/keys/+/config`), `deleteKey` throws a `CryptoOperationException` that names the capability. The subject is then already gated by its tombstone and only the key material remains: fix the policy and re-run the forget (`deleteKey` is idempotent).

After a forget:

- `encrypt(subjectId, ...)` throws `SubjectForgottenException` — and re-checks the tombstone *after* the Vault call, so a request racing the erasure cannot slip a fresh key past it.
- `decrypt(subjectId, oldCiphertext)` throws `KeyNotFoundException`, which `CryptoShreddingModule` maps to `"[REDACTED]"`.
- `reinstate(subjectId)` lifts the tombstone **only** for the documented crashed-erasure residue (the tombstone was committed but the transit DELETE never landed): the surviving transit key's `creation_time` must equal the one `deleteKey` recorded with the tombstone. A key created *after* the forget is not the same subject and is refused. So is a subject whose key was lost and then forgotten: register the person under a new subject id. In an application, call it through `ForgetSubjectService.reinstate(subjectId, requester)`, which records the reinstate, or the refusal, in the audit log as `GDPR_REINSTATE`; the engine method alone writes no audit record.

You do not need to enforce erasure outside this engine; the tombstone store is the enforcement.

## Known Limitations

- **Token auth only** — AppRole / Kubernetes auth not in this scope.
- **No key rotation** — Vault handles this natively via key versioning.
