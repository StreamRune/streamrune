# GDPR Erasure (Crypto-Shredding)

## When to use

Use crypto-shredding when your event streams contain personal data and you must honour a GDPR
Article 17 "right to erasure" request. Because an event store is append-only and immutable, you
cannot delete individual events. Instead, StreamRune encrypts each subject's personal fields under a
per-subject key and *erases the key*: the ciphertext remains in the immutable log, and without the
key nobody can decrypt it, so the data is effectively erased. What erasing the key means depends on
the backend. The filesystem, PostgreSQL, SQLite and Vault engines delete the subject's key; the AWS
KMS engine has no per-subject key to delete and records a durable tombstone that it enforces, while
the shared key stays usable, so anyone allowed `kms:Decrypt` on it can still decrypt the subject's
values, and a reinstate makes them readable again. Where a deleted key's bytes can remain after the
erasure (database pages, write-ahead logs, backups) is set out per backend in
[What an erasure leaves behind](#what-an-erasure-leaves-behind).

Use it whenever a `@Encrypted` field would hold PII: email, name, address, phone, national ID, and
so on. The subject id groups all of a person's data under one key.

Choose an opaque subject id — a UUID, not an email or a username. After an erasure the framework
keeps the subject id's unsalted SHA-256 hash for good (the tombstone, the GDPR audit rows, log
lines). For an opaque id that hash identifies nobody; for a guessable one, anyone holding a list of
candidate emails can recompute the hashes and learn who was erased and when — hashing does not make
a guessable identifier anonymous.

Do **not** use crypto-shredding as a substitute for authorization or transport encryption — it
protects data *at rest and after erasure*, not access control.

Do **not** put a subject id itself inside an `@Encrypted` field — you need it in cleartext to locate
and delete the right key.

## How it works

There are four moving parts: the `@Encrypted` annotation on your event, state and command
records, a `CryptoEngine` backend that holds the per-subject keys, the `CryptoShreddingModule`
Jackson module that encrypts on serialize and decrypts on deserialize, and the GDPR services that
delete keys and purge read models.

### `@Encrypted` — mark the PII fields

`@org.streamrune.core.crypto.Encrypted` targets **record components** (`@Target(RECORD_COMPONENT)`,
`@Retention(RUNTIME)`). Its single attribute `subjectId` names the sibling component that carries the
subject id under which the field is encrypted:

```java
public record CustomerRegistered(
        String customerId,
        @Encrypted(subjectId = "customerId") String email,
        @Encrypted(subjectId = "customerId") String fullName) implements DomainEvent {}
```

The annotated component **must be a `String`.** The annotation itself carries no type constraint, but
`CryptoShreddingModule` enforces String-only at runtime: a non-`String` `@Encrypted` component throws
`CryptoOperationException` when the module scans the type. Model PII as `String`.

### `CryptoEngine` — the key store

`org.streamrune.core.crypto.CryptoEngine` is the SPI that holds keys and performs the actual
encrypt/decrypt:

```java
byte[] encrypt(SubjectId subjectId, byte[] plaintext);
byte[] decrypt(SubjectId subjectId, byte[] ciphertext);
void   deleteKey(SubjectId subjectId);            // terminal — GDPR Art. 17 — on every shipped backend
default void afterErasure(SubjectId subjectId);   // best-effort storage clean-up; forget calls it
                                                   // last (the SQLite key store truncates its -wal)
default void reinstate(SubjectId subjectId);      // default throws UnsupportedOperationException; every
                                                   // shipped backend overrides it to actually work
boolean isKeyAvailable(SubjectId subjectId);
```

Five production backends ship, each obtained via `builder()`. All five enforce **terminal**
erasure: after `deleteKey(subjectId)`, `encrypt` for that subject throws `SubjectForgottenException`
and `decrypt` of old ciphertext throws `KeyNotFoundException` (mapped to `[REDACTED]` by
`CryptoShreddingModule`). A key that is missing without a record of its erasure is not an erasure:
see [A lost key is not an erased one](#a-lost-key-is-not-an-erased-one).

| Backend | Class (package) | Construction | Notes |
|---|---|---|---|
| filesystem | `org.streamrune.crypto.filesystem.FileSystemCryptoEngine` | `.keyDirectory(Path)` | AES-256-GCM; `deleteKey` writes a disk tombstone, deletes the key **file** and sweeps stray `*.tmp` hard links left by a crashed mint (see Caveats); the file system keeps the freed blocks (see [What an erasure leaves behind](#what-an-erasure-leaves-behind)). Each erasure step is fsynced before the next, and the delete before `deleteKey` returns; a freshly minted key is fsynced before `encrypt` uses it (see Caveats). `encrypt` re-checks the tombstone **after** claiming a freshly minted key file, so an erasure completing in another process mid-mint is refused instead of resurrected (see Caveats — the guarantee is POSIX-local; NFS caveat). Every key/tombstone existence probe fails **closed**: if the key directory becomes unreadable or its volume unavailable, operations throw `CryptoOperationException` rather than reporting the key as absent (which would read as a completed erasure and redact live PII into read models) |
| postgres | `org.streamrune.crypto.postgres.PostgresCryptoEngine` | `.dataSource(DataSource)` | keys in `encryption_keys`, tombstones in `forgotten_subjects`; `deleteKey` deletes the key row and writes the tombstone in one transaction. The deleted row's bytes stay in the table's pages, the WAL and physical backups for a while (see [What an erasure leaves behind](#what-an-erasure-leaves-behind)) |
| sqlite | `org.streamrune.crypto.sqlite.SqliteCryptoEngine` | `.database(SqliteDatabase)` | the PostgreSQL engine's semantics on one SQLite file (`streamrune-sqlite-crypto`, for `streamrune.backend=sqlite`): keys in `encryption_keys`, tombstones in `forgotten_subjects`, destroyed generations in `erased_key_generations`, all in the application's SQLite file; `deleteKey` records the generation, deletes the key row and writes the tombstone in one transaction. With `secure_delete=ON`, which every SQLite connection must carry, SQLite overwrites the deleted key's row with zeros, and after the forget's purgers `afterErasure` truncates the `-wal` file; a rare stale copy can remain in the database file until a `VACUUM` (see [What an erasure leaves behind](#what-an-erasure-leaves-behind)). SQLite's write lock serializes a mint, an erasure and a reinstate, for every subject. Inside a projection batch a mint joins the batch's transaction and an erasure is refused (see *On the SQLite backend*) |
| vault | `org.streamrune.crypto.vault.VaultCryptoEngine` | `.vaultAddress(...).token(...).httpClient(...).forgottenSubjectStore(...)` | HashiCorp Vault transit engine; `deleteKey` deletes the Vault transit key **and** records a durable tombstone (Vault would otherwise silently re-mint the key on the next `encrypt`) — terminal, matching filesystem/postgres/aws-kms. `deleteKey` sets `deletion_allowed=true` on the key before deleting it, so the Vault token needs `update` on `<mount>/keys/+/config` as well as `delete` on `<mount>/keys/+` (full policy in the [module README](../../../streamrune-crypto/streamrune-vault-crypto/README.md)); without them the forget fails and the error names the missing capability. `encrypt` re-checks the tombstone **after** the Vault call and deletes a key that an in-flight encrypt racing the erasure resurrected (see Caveats). **`forgottenSubjectStore(...)` is mandatory** — see below |
| aws-kms | `org.streamrune.crypto.aws.AwsKmsCryptoEngine` | `.kmsKeyId(...)` plus `.kmsClient(...)` or `.region(...)`, `.forgottenSubjectStore(...)` | envelope encryption under a **single shared** Customer Managed Key (CMK): each value is encrypted locally with AES-256-GCM under a data key from KMS `GenerateDataKey`, wrapped under the subject's encryption context and stored in the ciphertext, so values of any size are encrypted (KMS `Encrypt` itself refuses more than 4,096 bytes) and a cached data key serves many values. There is no per-subject key to delete: `deleteKey` records a durable per-subject **tombstone** (it does **not** throw, and the CMK itself is never touched) and drops the subject's cached data keys; every `encrypt` and `decrypt` reads the tombstone before it uses a cached data key or calls KMS, so a data key another replica still caches is never used for a forgotten subject, and expired keys are swept from heap at the next cache store, `deleteKey` or (at most once a second) lookup. The integrations size the data-key cache with `streamrune.crypto.aws.data-key-cache.maximum-size` (default `1000`, `0` disables it) and `.expire-after-write` (default 5 minutes), and turn it off when `streamrune.crypto.cache.enabled=false`. `encrypt` re-checks the tombstone **after** encrypting and discards the ciphertext if the erasure completed mid-flight — the CMK is never destroyed, so such a ciphertext would otherwise stay decryptable forever. A value longer than `AwsKmsCryptoEngine.MAX_PLAINTEXT_LENGTH` (the Java array limit less the envelope) is refused with `CryptoMappingException`, the deterministic type no classifier retries. A missing or inaccessible CMK is an **infrastructure fault**, never an erasure: `decrypt` and `isKeyAvailable` fail closed with `CryptoOperationException` instead of reporting every subject as erased. **`forgottenSubjectStore(...)` is mandatory** — see below |

> ⚠️ **Never delete the shared CMK to erase one subject (aws-kms).** `deleteKey(subjectId)` never
> touches the Customer Managed Key — it only records that one subject's tombstone. Scheduling
> deletion of, or otherwise destroying, the CMK itself as an "erasure" step for a single Article 17
> request destroys **every** subject's data system-wide, irreversibly. Always erase via
> `deleteKey`/`ForgetSubjectService.forget(...)`; never delete or schedule deletion of the CMK for a
> per-subject request.

### A lost key is not an erased one

`[REDACTED]` is final once a projection has stored it. So an engine answers `KeyNotFoundException`
only when it holds a record that the key was erased. Every erasure through `deleteKey` leaves one,
in `1.0.0` as well:

| Engine | The record of an erasure | A key missing without it |
|---|---|---|
| filesystem | `<hash>.forgotten`, or a `<hash>.generation` that covers the value's generation | `CryptoOperationException` |
| postgres, sqlite | a row in `forgotten_subjects`, or one in `erased_key_generations` that covers the value's generation | `CryptoOperationException` |
| vault | a row in the `ForgottenSubjectStore` | `CryptoOperationException` |
| aws-kms | a row in the `ForgottenSubjectStore` | there is no key per subject; a CMK that cannot be used is `CryptoOperationException` |

A key goes missing without a record when a volume is not mounted, a path, a database or a transit
mount is the wrong one, a restore left the keys out, or somebody deleted a key row or file by hand.
Readers then wait, and nothing is stored in place of the value:

- **A projection** retries the read of the events without a limit, under every error strategy. Its
  checkpoint and its read model stay as they are, each attempt logs an `ERROR`, its health entry
  counts the failures and its lag grows. A projection that reads `@Encrypted` components back from
  its own read model can fail inside a batch instead. Its error strategy applies there, with the
  usual limit of 50 attempts in about 45 minutes. After that `HALT` stops the projection, `DLQ`
  dead-letters the batch and `SKIP` skips it, with the events of other subjects in it. An inline
  projection drops the update. None of them stores `[REDACTED]`.
- **A saga** retries its event. Its state stays as it is, no command is sent and nothing is
  quarantined.
- **A read of a stream** or the load of an aggregate throws `EventStoreException`, with the
  `CryptoOperationException` as a cause. A command on that aggregate is dead-lettered. Its
  replays count no attempt
  ([What counts as an attempt](retry-and-resilience.md#what-counts-as-an-attempt)). Five such
  failures in a row open the circuit breaker of the command bus.

**Stop the application until the keys are back.** `encrypt` for a subject whose key is missing
creates a new key (on PostgreSQL, SQLite, Vault and in memory; on the filesystem when only some of
the files are gone). The subject then has two keys for one id: the values under the one that does
not end up in the key store fail with `CryptoMappingException` for good, and projections quarantine
those events or stop at them.

With the keys back, the reads of events, the sagas and the streams go on by themselves. A projection
that failed inside a batch does not: restart one that `HALT` stopped, replay what `DLQ`
dead-lettered, and rebuild the read model after `SKIP` or an inline projection.

When a key is lost for good, its values cannot be read again: forget the subject
(`ForgetSubjectService.forget`). That records the erasure, and the readers go on with `[REDACTED]`.
Do the same for subjects that were erased by deleting key rows or files outside the engine. The
forget also records the generation the lost key had, so the values stay `[REDACTED]` after a
`reinstate`. Vault has no such record and refuses the reinstate: register the person under a new
subject id there.

**What the engine cannot know.** A restore of the key store to a point before an erasure brings back
the key and removes the record, so the subject is readable again until you re-apply the erasure. A
filesystem engine that starts on an empty directory cannot tell a first start from a volume that is
not mounted. It starts a new store there and logs a `WARN`, unless a read has already asked it for
a key that is not there: after that it refuses to write. What it writes until then goes into the
mount point. A forget is audited as `SUCCESS`, and the subject is readable again once the volume is
back. An `encrypt` for a subject that has a key on the volume creates a second one, and with the
volume back the values under it fail with `CryptoMappingException`. Set
`streamrune.crypto.filesystem.require-existing-store=true`, or build the engine with
`requireExistingKeyStore(true)`, once the directory holds its first key: it then refuses to start on a
missing or empty directory. Without it, watch for that `WARN` on an application that has run before. If the
keys of a directory are lost for good, start a new store by creating the
subdirectory `00` in it.

### `reinstate(SubjectId)` — undoing an erasure

`reinstate(SubjectId)` lifts the tombstone so `encrypt` is allowed again for legitimate
re-registration under the same subject id. It is the only way to re-register a forgotten subject:
explicit and per subject, on every backend — no engine offers an engine-wide opt-out of terminal
erasure. What happens to *pre-erasure* ciphertext afterwards is
backend-specific — but every backend guarantees the same invariant: **a reinstate never converts
erased history into replay-blocking poison.**

**Reinstate through `ForgetSubjectService.reinstate(SubjectId, UserId)`, not through the engine.**
The engine method writes no audit record, so calling it directly bypasses the GDPR audit trail. The
service calls it and records the decision in `audit_log` as `GDPR_REINSTATE` — `SUCCESS`, or
`FAILURE` with the engine's reason (for example vault's refusal below) — under the same hashed
subject id as the erasure's `GDPR_FORGET` rows, naming the requester. A reinstate reverses part of
an erasure (on aws-kms all of it, see below), so make it an authorized decision: the service records
who asked, it does not check whether they may. The `SUCCESS` row is written after the tombstone is
lifted; if that write fails, `reinstate` throws the audit store's failure with a note saying the
tombstone is already lifted. Re-run `reinstate` once the audit store works — the engine's reinstate
is a no-op on a subject that is not forgotten, so the re-run writes only the missing row — or
`forget` the subject again. A process that dies between the two steps leaves the same state, and the
same re-run records it.

- **postgres / sqlite / filesystem** — full same-id re-registration. After a *completed* `deleteKey` the
  engine never reads the destroyed key again; `reinstate` allows a *new* key to be minted on the next `encrypt`,
  and that key gets a **higher key generation** (the generation of every destroyed key is recorded
  durably — postgres and sqlite in the `erased_key_generations` table, filesystem in a per-subject
  `<hash>.generation` file; both store only the SHA-256 subject hash plus a small integer, no PII
  and no key material, and both deliberately survive the reinstate). Every ciphertext blob carries
  its generation in the key-version header byte, so decrypting pre-erasure ciphertext keeps
  yielding `KeyNotFoundException` → `[REDACTED]` — aggregate loads, replays and full projection
  rebuilds keep working exactly as they did between the forget and the reinstate. Tampering with
  *current*-generation ciphertext (a failed GCM tag check), a truncated blob, an unknown format
  byte, or a key-version byte outside `1..current` still fails loudly — with
  `CryptoMappingException`, the deterministic subtype of `CryptoOperationException` that the
  framework's read paths quarantine as poison rather than retry as a key-store outage; the
  destroyed-generation tolerance is strictly bounded to generations `1..current-1`.
  - Exception — a **crashed** erasure on filesystem (tombstone written, key file survived; the
    safe ordering: a tombstoned-but-live key fails closed, the reverse would resurrect).
    `reinstate` clears only the tombstone, so it puts that **pre-erasure key back in service** —
    same key, same generation — and its ciphertext becomes readable again. Re-run `deleteKey`
    first — it is idempotent and converges — whenever an erasure may not have completed (on
    filesystem, `isKeyAvailable(subjectId)` returning `true` for a tombstoned subject is exactly
    this residue; its values read as `[REDACTED]` all the same). Postgres has no such window: it deletes the key, records its generation and
    writes the tombstone in one transaction.
- **vault** — `reinstate` **refuses after a completed erasure** (throws
  `CryptoOperationException` with remediation guidance). Vault's transit engine owns the
  ciphertext wire format (`vault:vN:…`), and a re-minted transit key restarts at `v1` — so this
  backend *cannot* discriminate destroyed key generations, and lifting the tombstone would arm a
  trap: the first re-encrypt upserts a fresh transit key, and from then on every pre-erasure blob
  fails to decrypt with an HTTP 400 — a loud failure instead of `[REDACTED]`, raised as
  `CryptoMappingException` (poison) when Vault's error text identifies the blob as invalid or
  unauthenticated, and as a plain `CryptoOperationException` otherwise. Re-register the returning
  person under a **new subject id** instead. The **crashed**-erasure case (tombstone committed, the transit `DELETE` never landed)
  is still reinstatable — but the probe demands key **identity**, not mere existence:
  a live transit key can also be the residue of
  an encrypt that raced the erasure (the Vault transit upsert whose best-effort cleanup failed),
  which is a *different*, post-forget key — reviving it would arm the same poison. `reinstate`
  therefore proves key **identity by equality**: `deleteKey` reads the transit key *before*
  destroying it and records its oldest version's `creation_time` in the tombstone
  (`forgotten_subjects.key_created_at`), and `reinstate` accepts only a
  live key reporting that same instant. Both values come from Vault, so the proof carries **no
  cross-clock term at all**.

  The evidence is written once, at erasure time, and never invented. `deleteKey` records it only
  when the key already out-ages that erasure by
  `VaultCryptoEngine.Builder.revivalIdentityMargin(...)` (default 60 s) — a comparison between
  two Vault-sourced instants, the key's `creation_time` and the same response's HTTP `Date`
  header. That margin is what keeps the later equality check unambiguous despite Vault's
  epoch-second granularity: a re-created key can only report the *same* creation timestamp as the
  original if it lands within one granule of it. Raising it is always safe; lowering it is not.
  Its cost is that a subject who first encrypts and then erases *within* the margin (ordinary
  under GDPR) records no evidence and cannot be revived — fail-closed, so only the convenience is
  lost. **An erasure never fails for want of evidence:** every unavailable case (Vault
  unreachable, an unreadable `creation_time`, a stripped or unparseable `Date` header, a key
  inside the margin) still erases and logs a WARN naming the reason.

  Everything unprovable then fails closed at `reinstate` and keeps the tombstone: Vault
  unreachable, an unreadable creation time, a live key whose creation time differs from the
  recorded one, a tombstone that carries **no** evidence, or a store that does not implement
  `keyCreatedAt` (third-party implementations inherit a safe empty default — they lose only the
  revival convenience, never erasure safety). The only honest value for a destroyed key's creation
  time is none, so there is deliberately no fallback: re-register such a subject under a new
  subject id.

  **The tombstone is lifted last, and it is the only durable write `reinstate` makes**.
  A `deleteKey` in flight commits its tombstone
  *before* issuing its transit `DELETE`, so the identity probe can see the still-live original
  while that `DELETE` is about to land; `reinstate` therefore re-reads the key as its last act
  before deciding, and refuses — with the tombstone never lifted — if it has vanished. **Every
  crash converges, because there is no intermediate state to crash into:** a crash before the lift
  leaves the tombstone and its evidence exactly as the erasure wrote them, so the subject stays
  gated and a rerun re-decides from scratch; a crash after it means the revival completed, which
  is correct, and a rerun agrees (an idempotent no-op).

  *One residual remains:* a transit `DELETE` landing **after** the verification still escapes
  detection and leaves a completed erasure with no tombstone, after which the next `encrypt`
  passes the pre-check and transit silently upserts a fresh key for an erased subject. No local
  ordering can close it — that would need a transaction spanning Vault and the tombstone store —
  and it is not self-healing. **Whenever an erasure may have been concurrent or crashed, re-run
  the idempotent `deleteKey` first** (it also sweeps the residue of a racing encrypt, making the refusal fire
  correctly), as the engine docs instruct; `reinstate` logs a WARN naming that residual and its
  remedy immediately before the lift.
- **aws-kms** — the shared CMK is never modified, so `reinstate` also makes *pre-erasure*
  ciphertext decryptable again, because erasure was enforced purely by the tombstone gate rather
  than by destroying key material. On aws-kms, the tombstone store's durability and integrity
  **is** the erasure boundary, and a reinstate is a full un-erasure — reinstate only through
  `ForgetSubjectService.reinstate(...)`, so the un-erasure is on record.

Operational notes for the postgres/sqlite/filesystem generation scheme:

- A subject supports at most **126 completed erase → reinstate → re-encrypt cycles**; the mint
  then fails loudly with guidance to use a fresh subject id (the generation byte caps at 127 and
  must never wrap — a wrapped generation would collide with a destroyed one).
- **Back up and restore the generation records with the tombstones** (postgres and sqlite:
  `erased_key_generations` with `forgotten_subjects`; filesystem: the `<hash>.generation` files with
  the `<hash>.forgotten` files), and erase only through `deleteKey`. The generation record is
  written by `deleteKey`. When it finds no key it records the generation a lost key had, one above
  the highest recorded one, so the first key of a subject that never had one is then generation 2.
  `reinstate` records generation 1 for a tombstone that has no record at all, as `1.0.0` leaves it
  for a key that was already gone. It cannot rebuild a higher one: with a record lost in a partial
  restore the next key can reuse a destroyed generation, and that subject's pre-erasure ciphertext
  fails loudly (`CryptoMappingException`) instead of reading as `[REDACTED]`.
- **Accepted residual:** the generation byte is routing metadata outside the GCM tag. An attacker
  with write access to stored ciphertext can roll a *reinstated* subject's current-generation
  blob down to a destroyed generation, turning it into `[REDACTED]` (surfaced via the
  `streamrune.crypto.subject_redacted` metric and its WARN log) instead of a loud tag failure.
  This is bounded to subjects that actually went through erasure + reinstate; for everyone else a
  flipped version byte still fails loudly (`CryptoMappingException`).

### Durable erasure on vault and aws-kms (production)

Because vault and aws-kms erasure is enforced by a tombstone rather than by destroying a
per-subject key, `Builder#build()` on both engines **fails closed**: it throws
`IllegalStateException` unless a `org.streamrune.crypto.ForgottenSubjectStore` is supplied via
`forgottenSubjectStore(...)` — there is no silent in-memory default.

- `InMemoryForgottenSubjectStore` is process-local — acceptable for tests/ephemeral use only. Its
  tombstones vanish on restart, silently un-forgetting subjects.
- `JdbcForgottenSubjectStore` (in `streamrune-postgres-crypto`) persists tombstones in the shared
  `forgotten_subjects` table and survives restarts; `SqliteForgottenSubjectStore` (in
  `streamrune-sqlite-crypto`) does the same in the SQLite file. The Spring/Micronaut/Quarkus
  auto-configs take the forgotten-subject store of Vault and AWS KMS, and the forget signal of
  **every** engine (filesystem and the backend's key-store engine included), from the selected
  backend's `CryptoBackend` whenever a `DataSource` bean is present: the PostgreSQL ones with
  `streamrune.backend=postgres`, the SQLite ones with `sqlite`. With no `DataSource`, the Vault and
  AWS KMS engine beans fail to build instead of silently falling back to an in-memory store.
- `forgotten_subjects` (and, for postgres, `encryption_keys` and `erased_key_generations`) live in
  the opt-in `db/crypto-migration` Flyway location. When schema auto-initialization is on (the default) and the
  configured `CryptoEngine` reports it needs crypto tables (`CryptoEngine.requiredCryptoTables()`),
  `PostgresEventStoreFactory.initializeSchema()` auto-applies `db/crypto-migration` too (on its
  own Flyway history table), so durable erasure works out of the box through the shipped auto-config
  path. If you manage the schema yourself and omit that migration, `SchemaValidator
  .validateCryptoTables(...)` fails fast at startup with an actionable message instead of only
  throwing on the first `@Encrypted` operation or the first `forget(...)`. Apply it yourself with a
  *separate* Flyway run on `flyway_schema_history_crypto` — **never** by adding the location to your
  main `flyway.locations`, which aborts with `Found more than one migration with version 1` because
  both series start at `V001` (see *Applying the crypto migrations* in
  `streamrune-crypto/streamrune-postgres-crypto/README.md`).

Wrap any backend in `org.streamrune.crypto.CachedCryptoEngine` (from `streamrune-crypto-api`) to
cache decrypt results and avoid a key round-trip on every read:

```java
CryptoEngine engine = CachedCryptoEngine.builder()
    .delegate(PostgresCryptoEngine.builder().dataSource(dataSource).build())
    .maximumSize(10_000)
    .expireAfterWrite(Duration.ofMinutes(5))   // decrypted PII never lives in cache indefinitely
    .build();
```

The cache always applies a bounded TTL (default `CachedCryptoEngine.DEFAULT_EXPIRE_AFTER_WRITE`,
5 minutes) even when you set none — decrypted plaintext must not linger past erasure. In a
multi-replica deployment, also wire a `CryptoForgetSignal` (e.g. `PostgresCryptoForgetSignal`) via
`CachedCryptoEngine.Builder#forgetSignal(...)` so a `deleteKey` on one replica promptly evicts the
forgotten subject's cached plaintext on peer replicas, instead of relying solely on the TTL. The
framework auto-configs wire the selected backend's signal automatically for every engine when a
`DataSource` is present: `PostgresCryptoForgetSignal` on PostgreSQL, and on SQLite an in-process
signal (one instance has no peer to tell; see [On the SQLite backend](#on-the-sqlite-backend)
for what it does when an engine fails). The rest of this section concerns the PostgreSQL signal.

**A cache miss waits at most 250 ms for its subject's lock stripe.** `CachedCryptoEngine` makes a
cache-miss decrypt and a `deleteKey` of the same subject exclusive on a lock stripe, so a decrypt
cannot cache a value the erasure has just invalidated. `deleteKey` holds the stripe across the
backend's erasure, which may itself wait for a lock the decrypting thread holds: on SQLite an
erasure waits for the database's write lock, which a projection batch holds while its updater
decrypts. So a cache-miss decrypt waits at most 250 ms for the stripe; past that it calls the
backend without the stripe and caches nothing, so it cannot leave a forgotten subject's plaintext in
the cache. An interrupted wait takes the same uncached path and keeps the thread's interrupt status.

**What a replica that cannot hear does.** A replica hears its peers' forgets only while its `LISTEN`
is in effect. Before the first one takes effect, and while its LISTEN connection is lost and being
re-established (it retries every second), a forget published by a peer never reaches it, and it
keeps serving what it has cached. Each time its `LISTEN` takes effect — the first time and after
every reconnect — it evicts its whole plaintext cache before it handles any forget, so every
subject is read from the key store again and a subject forgotten meanwhile finds its key gone. A
subject's plaintext therefore outlives a peer's forget on a replica that could not hear it for at
most as long as that replica stays unable to hear, and never longer than the write TTL. The
`LISTEN` comes first and the eviction second: evicting first would leave a moment in which a read
caches a subject whose forget was published before the `LISTEN` and never arrives. A decrypt in
flight while the cache is evicted does not leave its result cached either.
`CryptoForgetSignal.isListening()` tells you whether the replica hears right now, and the framework
health indicators report the `crypto-forget-listen` component `DEGRADED` while it does not (see
[the production guide](../production.md#health-checks)).

A LISTEN connection whose server vanished without closing it (a crashed host, an instance replaced
behind a virtual IP) raises no error: it only stops delivering. So after 30 seconds without a
notification the replica asks its LISTEN connection to answer, and waits at most 5 seconds. A
connection that does not answer is closed and replaced like a lost one: the replica reports
`DEGRADED`, listens again on a new connection and evicts its whole cache. Until that probe fails —
about 35 seconds after the last thing it heard — the replica still reports that it listens and
serves what it cached; the eviction when it listens again ends that.

**When an eviction fails.** The cache fails closed. If evicting a forgotten subject throws, the
engine evicts its whole cache instead. If that throws too — or the eviction of the whole cache when
the `LISTEN` takes effect throws — the engine stops using its cache: every decrypt goes to the key
store, nothing is read from or stored in the cache, `CachedCryptoEngine.isCacheDisabled()` is
`true`, an `ERROR` is logged once and the `crypto-plaintext-cache` health component reads `DOWN`
until the replica is restarted. A replica never serves from a cache it could not evict. The failure
then reaches the channel: a `RuntimeException` is logged and the replica keeps listening; a JVM
`Error` (an `OutOfMemoryError`, for one) ends the listen thread for good, which
`CryptoForgetSignal.isListeningTerminated()` reports and `crypto-forget-listen` shows as `DOWN`. That
replica hears no forget until it is restarted, and the write TTL alone bounds what it cached.

Every time the LISTEN connection comes back, the whole plaintext cache goes. A connection that keeps
dropping and reconnecting (it retries every second) therefore also keeps the cache cold: every
decrypt goes to the key store. A `crypto-forget-listen` component that keeps switching between
`DEGRADED` and `UP` is worth investigating for that reason too.

A database that is alive but cannot answer the probe within 5 seconds — a stalled backend, a network
brown-out — is treated as lost in the same way: while the stall lasts the replica replaces the
connection and evicts its whole cache about every 36 seconds (30 seconds of silence, the 5-second
probe, the 1-second wait before it connects again and the time to connect), and the component keeps
switching between `DEGRADED` and `UP`. That is the safe direction for erasure; the price is a cold
cache, and with a PostgreSQL key store key reads that arrive just when the database is struggling.

The LISTEN session is named in `pg_stat_activity.application_name` after the application's own name
(from the `ApplicationName` of its JDBC URL or data source), followed by
`-streamrune-crypto-forget-listen`, and `streamrune-crypto-forget-listen` alone when the application
sets none: look for that name when you check that a replica listens. Do not look for the `LISTEN`
statement in `query` — after 30 seconds without a notification the liveness probe blanks it.

**What the TTL still bounds.** A replica whose `LISTEN` never takes effect (below) serves its cache
until the write TTL. A forget delivered late — the notification is delayed between the database and
a listening replica — is applied when it arrives, and that replica serves the subject from its cache
until then. A LISTEN connection through a transaction-pooling proxy (PgBouncer in transaction mode)
is the case the replica cannot see: its `LISTEN` returns normally and its probe is answered, but the
proxy hands each statement to whichever server connection is free, so the notifications never reach
it. The replica reports that it listens, `crypto-forget-listen` reads `UP`, and it serves what peers
forget until the write TTL. The LISTEN connection must reach PostgreSQL directly or through a
session-pooling proxy; when the application's `DataSource` goes through a transaction pooler, hand
the signal a LISTEN pool of its own that does not (below).

`PostgresCryptoForgetSignal` publishes on a connection borrowed from the `DataSource` and listens on
one connection of its own: a dedicated pool of one connection per replica, never a slot of the
application pool — size `max_connections` for it. It opens that pool from the `DataSource`'s
connection settings: a `HikariDataSource`, a `DataSource` exposing
`getJdbcUrl()`, `getUrl()` or `getURL()` such as `PGSimpleDataSource`, or — on Quarkus — the Agroal
datasource, whose URL, credentials (or credentials provider) and JDBC properties the Quarkus
integration copies. A `DataSource` of any other shape (a proxy or wrapper hiding the pool) cannot be
read: the replica logs `Crypto-forget LISTEN disabled` at startup and keeps publishing, but serves a
subject that *another* replica forgot from its cache until the cache write-TTL elapses. Treat that
WARN as a failed erasure guarantee, not noise: either build the `CachedCryptoEngine` yourself (with
the backend's auto-config switched off) and hand it a LISTEN pool through
`new PostgresCryptoForgetSignal(dataSource, () -> listenPool)` — a pool of one connection, dedicated
to the signal, that validates connections on borrow; the signal closes it — or set
`expireAfterWrite` to the longest delay you can accept between a forget and the last plaintext read.

`InMemoryCryptoEngine` (from `streamrune-test`) is a test fixture only; do not use it in production.

### `CryptoShreddingModule` — encrypt on serialize, `[REDACTED]` after forget

`org.streamrune.crypto.CryptoShreddingModule` is a Jackson `SimpleModule` constructed from a
`CryptoEngine`:

```java
ObjectMapper mapper = new ObjectMapper();
mapper.registerModule(new CryptoShreddingModule(cryptoEngine));
```

When the module is registered:

- On **serialize**, each `@Encrypted` component is encrypted under `encrypt(subjectId, ...)` and
  stored as Base64 ciphertext.
- On **deserialize**, the component is decrypted back to plaintext before the record's constructor
  runs. Only `@Encrypted` components are touched: every other component reads back exactly as
  it would without the module — a `BigDecimal` keeps its scale, an `Instant` or `Duration` its
  nanoseconds.
- After the subject's key is erased with `deleteKey`, decryption cannot succeed and the component
  deserializes to the constant `CryptoShreddingModule.REDACTED` (`"[REDACTED]"`). The ciphertext in
  the log is untouched — it is simply unrecoverable.

**Your own checks must accept `[REDACTED]`.** The constructor of a record runs on every read, also
after the subject was forgotten. One that refuses the text, for example an e-mail check, makes the
event unreadable: commands on the aggregate fail, projections stop or give the batch up, and sagas
are quarantined. Let the check pass `CryptoShreddingModule.REDACTED`, or check the value in the
decider, which sees only new values. The same goes for the state of an aggregate or a saga and for
read models.

You rarely register the module by hand. The event store does it for you when it is made
crypto-aware (below), and the saga store does the same for saga state.

### Making the event store crypto-aware

The event store must serialize events through a `CryptoShreddingModule`. Wire the engine into the
store through the **`eventStoreFactoryProvider`** overload of the `StreamRune` builder, which threads
the engine (and the type registry) into the store you construct. Its lambda returns the factory
itself rather than an already-built store; the facade calls `create()` on it:

```java
static final AggregateType CUSTOMER = AggregateType.of("customer");

StreamRune runtime = StreamRune.builder()
    .eventStoreFactoryProvider(settings ->               // ConfiguredEventStoreFactoryProvider
        new PostgresEventStoreFactory(dataSource, settings.typeRegistry())
            .cryptoEngine(settings.cryptoEngine()))      // engine reaches the store here
    .cryptoEngine(engine)                                // collected into EventStoreSettings
    .registerEventType("CustomerRegistered", CustomerRegistered.class)
    .register(CUSTOMER, CustomerCommand.class, c -> AggregateId.of(c.customerId()), new CustomerDecider())
    .build();
```

Do **not** try to combine a pre-built `.eventStore(store)` with `.cryptoEngine(engine)` on the
`StreamRune` builder — that throws `IllegalStateException` at build time, because the facade cannot
thread the engine into a store it did not construct. A pre-built store must have the engine set on its
own factory (`new PostgresEventStoreFactory(...).cryptoEngine(engine).create()`) and you must then
**not** call `.cryptoEngine(...)` on the `StreamRune` builder.

## Quick example

Erase a subject: delete the key, then purge any read models holding their rows.

```java
// stores: the application's BackendStores (the integration's bean, or new PostgresBackend().open(...))
ForgetSubjectService forget = ForgetSubjectService.builder()
    .cryptoEngine(engine)
    .auditStore(auditStore)                              // records the erasure in the audit log
    .purgers(List.of(
        new CustomerReadModelPurger(),                   // one per read model with the subject's rows
        stores.snapshotPurger(                           // the aggregate snapshots (required, see below)
            subjectId -> List.of(StreamId.of(CUSTOMER, AggregateId.of(subjectId.value()))))))
    .queryCache(cachingQueryBus)                         // evicted after the last purger (optional)
    .build();

ForgetResult result = forget.forget(SubjectId.of("customer-42"), UserId.of("dpo-admin"));
if (!result.fullyErased()) {
    // key is gone, but these read models (or, when !result.queryCacheEvicted(), cached query
    // answers) may still hold the subject's data — call forget again
    List<String> retry = result.failedPurgers();
}

// Later, a legitimate re-registration under the same id: lift the tombstone, on record as
// GDPR_REINSTATE (see "reinstate(SubjectId) — undoing an erasure" above)
forget.reinstate(SubjectId.of("customer-42"), UserId.of("dpo-admin"));
```

`forget(SubjectId, UserId)` deletes the crypto key first (the terminal-erasure step — see
*`reinstate(SubjectId)`* above for exactly what each backend can and cannot undo afterwards), then
runs each registered `SubjectDataPurger` in turn, then evicts the query cache when one is set (see
*Cached query answers are evicted* below), and last calls the engine's `afterErasure`, a
best-effort clean-up of its storage that never fails the forget (see
[What an erasure leaves behind](#what-an-erasure-leaves-behind)). Every engine tombstones the subject even when it
never had a key, so a later `encrypt` for that id is refused until a reinstate: issue a forget only
for subject ids known to exist. The `UserId` — who requested the erasure — is
recorded in the audit log and may be `null`. When it equals the subject id (the subject asked for
its own erasure), the audit rows store the subject's hash in its place, so the raw id never sits
beside its own hash (see *Request identities are not erased* below). If `deleteKey` itself throws, `forget` audits a
`FAILURE` and rethrows; no purger runs, because the key was not deleted. A purger that throws does
**not** abort the erasure and is not rethrown (the key is already gone): the failure is audited per
purger, counted as `streamrune.gdpr.purge_failed` when the builder was given `metrics(...)`, the
remaining purgers still run, and the returned `ForgetResult` reports it — do not tell the data
subject the erasure completed while `fullyErased()` is `false`.

The audit row and the WARN line of a failed purge, query-cache eviction or export collector name the
failure by its exception type and, when a `SQLException` caused it, that exception's type and
SQLState, for example `purge of read model 'customer-view' failed:
org.springframework.dao.DataIntegrityViolationException caused by org.postgresql.util.PSQLException
(SQLState 23503)`. They never carry its message: these components work on the subject's data, and
the message can quote it (pgjdbc puts the key that a foreign key still references into the message
of the refused `DELETE`, beside the hash the row stores). The message reaches the caller only:
`ForgetResult`'s `detail`, the cause of `GdprExportException`. The `FAILURE` row of a failed
`deleteKey` or `reinstate` carries the engine's message; the shipped engines name the subject by
its hash there.

An `Error` after the key is gone (from the `SUCCESS` audit write, a purger, a per-purge audit write,
or a `VirtualMachineError` of the metrics backend, whose other failures are logged and dropped like
every metrics failure) does not cut the erasure short either: every purger is still attempted,
then the first `Error` propagates instead of a `ForgetResult`. It carries a suppressed note saying
the crypto-shred completed, whether the `SUCCESS` audit row is missing, and which purgers purged and
which failed; any later `Error` rides along on it as a suppressed exception. Treat it as a partial
erasure, not a failed one: re-run `forget` once the cause is fixed. It is idempotent (`deleteKey`
is a no-op on a deleted key) and runs every purger again.

A purger's `name()` is read once, when `ForgetSubjectService.builder()...build()` runs, before any
key can be deleted; `forget` never calls it. Each purger needs a name of its own: `build()` throws
`IllegalArgumentException` naming every name two or more purgers share, so with the auto-configured
service two purger beans under one name stop the application from starting. A `name()` that throws,
or returns `null` or a blank string, does not stop the build: the purger is named by its class name
(the simple name; for an anonymous class, its binary name without the package) in the
`ForgetResult`, the audit rows and the metric, and a WARN at build time names the class so you can
fix it. Two such instances of one class share that class name, so they are refused as well. An
`Error` from `name()` propagates from `build()`. Every purger name goes through
`LogSanitizer.sanitizeForLog` before it lands in a log line, an audit summary or the refusal
message (control characters stripped, 64 characters at most); `ForgetResult` keeps the name as the
purger gave it.

A controller may return the `ForgetResult`: Spring Boot, Quarkus and Micronaut write it as
`{"subjectId": …, "keyDeleted": …, "purgeOutcomes": [{"purgerName": …, "succeeded": …, "detail": …}],
"queryCacheEvicted": …}`. `purgeOutcomes` is present also when it is empty; Micronaut leaves out a
`null` detail by default. `detail` is the message of the purger's exception, so return a type of your
own to a caller who must not see it. `ForgetResult.toString()` shows the hash of the subject id and
no `detail`.

A `SubjectDataPurger` deletes one read model's rows for the subject:

```java
public final class CustomerReadModelPurger implements SubjectDataPurger {
    private final JdbcTemplate jdbc;
    CustomerReadModelPurger(JdbcTemplate jdbc) { this.jdbc = jdbc; }

    @Override public String name() { return "customer-summary"; }

    @Override public void purge(SubjectId subjectId) {           // must be idempotent
        jdbc.update("DELETE FROM customer_summary WHERE customer_id = ?", subjectId.value());
    }
}
```

## Full example

Export a subject's data (GDPR Article 15, "right of access") before erasing it. Registered
`SubjectDataCollector`s each contribute a section:

```java
ExportSubjectDataService exporter = ExportSubjectDataService.builder()
    .collectors(List.of(new CustomerProfileCollector(customers)))
    .auditStore(auditStore)
    .build();

SubjectExport data = exporter.export(SubjectId.of("customer-42"), UserId.of("dpo-admin"));
// -> immutable SubjectExport with one JSON section per collector, in registration order
```

A collector returns its section as a JSON value made of plain Java types:

```java
public final class CustomerProfileCollector implements SubjectDataCollector {
    private final CustomerReadModel customers;
    CustomerProfileCollector(CustomerReadModel customers) { this.customers = customers; }

    @Override public String name() { return "profile"; }

    @Override public Object collect(SubjectId subjectId) {
        return customers.find(subjectId.value())
            .map(CustomerProfileCollector::section)
            .orElse(null);                                       // no data: the section is omitted
    }

    private static Map<String, Object> section(Customer customer) {
        Map<String, Object> section = new LinkedHashMap<>();     // keeps the order, allows null
        section.put("email", customer.email());
        section.put("registeredAt", customer.registeredAt().toString());
        section.put("addresses", customer.addresses());          // a List<String>
        return section;
    }
}
```

The types are `Map` with `String` keys, `Collection`, `String`, `Boolean`, `null` inside a map or a
collection, and the numbers `Byte`, `Short`, `Integer`, `Long`, `BigInteger`, `BigDecimal`, and
finite `Float` and `Double`; maps and collections nest at most 256 levels. Any other type, such as a
record, a date, an enum or a JSON library's tree node, ends the export as a failure of that
collector, because JSON libraries disagree about how to write it: write a date as the text you want
the subject to read. A JSON mapper turns a record into a map (`mapper.convertValue(view, Map.class)`).
Use a mapper that writes dates as text: a Jackson 2 mapper writes them as numbers by default, and the
export takes a number as it is. Write bytes as Base64 text, as a `byte[]` is refused. Use a mapper
without the `CryptoShreddingModule`, which would put the ciphertext of an `@Encrypted` field into the
export. The export holds an unmodifiable copy of each section, in order, with every number in the
precision the collector gave it; a JavaScript client rounds an integer above 2^53, so return such
ids as `String`.

A controller may return the `SubjectExport` itself: Spring Boot, Quarkus and Micronaut write it as
`{"subjectId": "customer-42", "requestedAt": "2026-04-16T10:00:00Z", "sections": {"profile": {…}}}`
with the JSON mapper they configure by default, Jackson 2, Jackson 3 or Micronaut Serde. `sections`
is present also when it is empty. To change the JSON on Micronaut, declare a
`Serializer<SubjectExport>` bean or return a type of your own: the integration imports the type into
Serde itself, and a `@SerdeImport` of your own with a mixin may be ignored. The Micronaut integration
imports `SubjectExport` and `ForgetResult`, with the types they hold, and no other type of the
framework: import or map any other type a controller returns. An object Serde cannot write answers
`500`, and Micronaut logs the object's `toString()`. Authorize the caller before the export: the
service records who asked, but checks nothing. `SubjectExport.toString()` shows the hash of the
subject id and the section names, never the data.

`export(SubjectId, UserId)` throws `IllegalStateException` if no collector was registered, and
`GdprExportException` (carrying the partial sections and the failing collector's name) if a collector
throws an exception or returns a payload that is not a JSON value. An `Error` from a collector (for
example `OutOfMemoryError`) is audited as FAILURE and rethrown unchanged.

A collector's `name()` is read once, when `build()` runs; every export keys that collector's
section by it, and `export` never calls it. Each collector needs a name of its own: `build()` throws
`IllegalArgumentException` naming every name two or more collectors share, since one section would
otherwise replace the other and the export would be incomplete without anything failing. With the
auto-configured service, two collector beans under one name stop the application from starting. A
`name()` that throws, or returns `null` or a blank string, does not stop the build: the collector's
section is keyed by its class name (the simple name; for an anonymous class, its binary name without
the package), and a WARN at build time names the class so you can fix it. Two such instances of one
class share that class name, so they are refused as well. An `Error` from `name()` propagates from
`build()`. Every collector name goes through `LogSanitizer.sanitizeForLog` before it lands in a log
line, an audit summary, the refusal message or the `GdprExportException` message (control
characters stripped, 64 characters at most); the `SubjectExport` keeps a name as the collector gave
it, since it is the key a consumer parses.

After a successful erasure, reading an event for the forgotten subject yields `[REDACTED]` in place of the
PII:

```java
// Before forget:
CustomerRegistered(customerId="customer-42", email="ada@example.com", fullName="Ada Lovelace")

// After forget.forget(SubjectId.of("customer-42"), ...):
CustomerRegistered(customerId="customer-42", email="[REDACTED]", fullName="[REDACTED]")
```

## Saga state is encrypted too

`@Encrypted` fields on **saga state** are crypto-shredded on the same footing as event fields.
`PostgresSagaStore` registers a `CryptoShreddingModule` on its ObjectMapper when a `CryptoEngine` is
supplied, so `@Encrypted` saga-state fields are encrypted at rest and fall within the scope of a
`forget(...)`.

`PostgresSagaStore(DataSource, ObjectMapper)` is the **only** constructor — the mapper is never
implicit. Build it with `PostgresSagaStore.createObjectMapper(cryptoEngine)`:

```java
SagaStore sagaStore =
    new PostgresSagaStore(dataSource, PostgresSagaStore.createObjectMapper(cryptoEngine));
```

Passing `null` for the engine (or supplying your own mapper without `CryptoShreddingModule`) yields
a **crypto-blind** store: `@Encrypted` saga-state fields are written as **plaintext**, are never
decrypted, and are outside the scope of `forget(...)` — deleting the subject's key does nothing to
them. That is a deliberate, visible choice at the call site; there is no one-argument constructor
that makes it for you. The auto-configurations (Spring/Quarkus/Micronaut) always pass the
application's `CryptoEngine` when one is configured.

## Dead-lettered commands are encrypted only when the command carries `@Encrypted`

A command that fails on infrastructure is recorded in the command dead-letter queue
(`dead_letter_queue.payload`) as JSON, so it can be replayed later. That payload is the **command
record**, not the events the command would have produced. The bus serializes it with
`DeadLetterRetryRunner.createObjectMapper(cryptoEngine)` — the auto-configured bus always does, and
a bus you build yourself must be given that mapper with `.objectMapper(...)` — so the command's own
`@Encrypted` components are stored as ciphertext under the subject's key, and `forget(...)` makes
them unreadable along with the events. A retry runner reads the entries with the same kind of
mapper; an entry whose subject was forgotten while it waited decrypts to `[REDACTED]` and is never
replayed (see [Retry and resilience](retry-and-resilience.md)).

A command that carries personal data **without** `@Encrypted` is stored as plaintext. Annotating
only the events it produces is not enough: the queued copy keeps the name and email readable after
the key is deleted, until the retention sweeper (`streamrune.dead-letter.retention-max-age`, default
7 days) deletes the row. An unkeyed command's entry is not replayed automatically under the default
`streamrune.dead-letter.unkeyed-replay=operator-only`, so unless an operator retries or discards it,
it stays for that whole window rather than being removed by a successful replay within seconds. Annotate the personal data on the command exactly as on its events:

```java
public record RegisterCustomer(
        String customerId,
        @Encrypted(subjectId = "customerId") String email,
        @Encrypted(subjectId = "customerId") String fullName) implements Command {}
```

An erasure therefore reaches every copy of the subject's data only when all of these hold: the
events, saga state and commands mark their personal data `@Encrypted` (deleting the key covers
them), a purger removes every read-model row, snapshots are purged (next section), the query
cache is evicted (see *Cached query answers are evicted* below), and every projection that keeps
the subject's data either handles an event that says the subject is forgotten or has its purger run
again once it has passed the forget (see *A projection batch in flight during a forget* below).
The request identities — `event_stream.metadata.userId`, `audit_log.user_id`,
`event_audit_log.user_id` and `dead_letter_queue.user_id` — are outside erasure by design (see
*Request identities are not erased* below).

## Copies an erasure does not reach

Besides a dead-lettered command without `@Encrypted` and the request identities (see the section
above), two places keep a copy in the clear. `forget` does not touch them, and
`ForgetResult.fullyErased()` can be `true` while they still hold personal data:

- **The payload of an outbox entry.** Your `OutboxEventMapper` writes it, and it is stored as it is,
  without encryption. With an integration a delivered row stays 7 days and a skipped one 30 days by
  default; an application you wire yourself runs its own `OutboxRetentionSweeper`. A `FAILED` one
  stays until an operator replays or skips it. Send the subject's id and let the consumer ask
  for the data. A consumer that must get the data has a copy of its own: publish an event of the
  erasure, so that it can delete it.
- **The text of an exception.** The dead-letter tables, the audit table and the outbox store the
  message of the failure, and the log has it too. A message such as `"no such customer: " + email`
  puts the address there. Name the id in the messages of your exceptions, not the value.

## Aggregate snapshots: a forget needs a snapshot purger

A snapshot stores an aggregate's state as it was when the snapshot was taken. Every field of that
state not marked `@Encrypted` is stored in the clear: a name or an email the state copied from an
event, an age computed from a birth date, an email domain kept for analytics. Deleting the key
turns the `@Encrypted` fields of a snapshot into `[REDACTED]` on the next load, like any other
post-forget read, and does nothing for the rest. That data survives in the last snapshot taken
before the forget **indefinitely**: no new snapshot overwrites it without new commands against that
exact aggregate, and nothing else deletes the row.

**`ForgetSubjectService.Builder.build()` therefore refuses a service that does not purge
snapshots.** One of its purgers must be a
[`SnapshotPurger`](../../../streamrune-core/src/main/java/org/streamrune/core/gdpr/SnapshotPurger.java),
or the application must state `withoutSnapshotPurge()`; otherwise `build()` throws
`IllegalStateException` with what to add. Both together are refused too. The backend's stores build
the snapshot purger: `BackendStores.snapshotPurger(streamsForSubject)` (`stores` below: the
integration's `BackendStores` bean, or the stores `new PostgresBackend().open(...)` returns without one). For
`PostgresEventStore` it is a
[`PostgresSnapshotStorePurger`](../../../streamrune-postgres/src/main/java/org/streamrune/postgres/PostgresSnapshotStorePurger.java),
which purges the snapshots of the subject's streams from `snapshot_store`:

```java
ForgetSubjectService.builder()
    .cryptoEngine(engine)
    .purgers(List.of(
        new CustomerReadModelPurger(jdbc),
        stores.snapshotPurger(
            subjectId -> List.of(StreamId.of(CUSTOMER, AggregateId.of(subjectId.value()))))))
    .build();
```

(`CUSTOMER` is the `AggregateType` the customer decider is registered under; the mapping here says
the customer's stream carries the subject id as its aggregate id.)

You supply the mapping because `snapshot_store` is keyed by `(aggregate_type, aggregate_id)` (a
typed stream), not `subject_id` — unlike your own read models (typically `DELETE ... WHERE
subject_id = ?`), there is no indexed subject column to purge against, and the framework has no
general way to derive one: whether a stream's aggregate id equals a subject id, or an aggregate's
state merely CARRIES a subject's PII under an unrelated stream, is a decision only your domain
model can answer. You supply that mapping (`Function<SubjectId, Collection<StreamId>>`) — the same
kind of lookup every other `SubjectDataPurger` performs internally against its own read model.

**A command in flight cannot put a purged snapshot back.** A command loads its aggregate, decides,
appends, and saves a snapshot only after the append, so a forget can run between its load and its
save. The state it loaded before the forget still holds, in plain fields, what it copied from the
subject's `@Encrypted` fields while the key existed. `PostgresSnapshotStorePurger` therefore does not
delete the stream's row: it clears the row's state (`state_type` and `state_payload` become `NULL`)
and raises its `purge_generation`, and creates the row in that form for a stream that has no
snapshot yet. Every load reads the generation with the snapshot row, and the command bus saves the
snapshot with the generation its load saw. The save is one conditional upsert that writes only while
the row still has that generation, so a state loaded before the purge is never stored after it; the
command itself succeeds, the store logs at INFO that the snapshot was not stored, and the bus counts
it in `streamrune.snapshots.refused`. The purge and
the save upsert the same primary key, so PostgreSQL serializes them on every replica, whichever
`AggregateLocker` the command bus uses. A row without a state is no snapshot: the next command
replays the stream's events, whose `@Encrypted` fields read `[REDACTED]` on a replica whose cache does
not hold the subject's plaintext (see the next paragraph), and its snapshot is stored again. A purge that fails, or a process that dies during it, leaves either every
stream of the subject purged or none (one statement), and calling `forget` again converges.

This holds as long as a load after the purge cannot decrypt the subject's fields. On the replica
that ran the forget that is immediate. On a peer replica with `CachedCryptoEngine`, a plaintext
decrypted before the forget stays cached until the forget signal evicts it (see *What a replica that
cannot hear does* above): a command on that replica in this interval loads the subject's data in
the clear even after the purge, and its snapshot is stored. Keep the forget signal wired, or set
`streamrune.crypto.cache.enabled=false`, if that interval matters to you.

**Rows without a state, and deleting rows by hand.** After a forget, `snapshot_store` keeps one row
per stream the mapping named, with `version` `0`, no `state_type` and no `state_payload`, including
streams that never had a snapshot and streams that do not exist (a forget of an unknown subject id
whose mapping derives the stream from the id). These rows are markers, not snapshots: an ad-hoc
query that lists snapshots filters them with `WHERE state_payload IS NOT NULL`. Do not delete them
by hand while commands may be in flight: a deleted row loses its generation, so a command that
loaded the stream before the forget can store its snapshot again. Purge through
`ForgetSubjectService`, which keeps the row.

A save that names no load — `saveSnapshot(streamId, version, state)` or `saveSnapshot(streamId,
version, state, snapshotVersion)`, which a test or a tool may call — saves at generation `0` and
throws `IllegalStateException` on a stream whose snapshot was ever purged; load the stream and save
with `AggregateHistory.snapshotPurgeGeneration()` instead.

A store of your own that keeps snapshots implements the same guard: its `SnapshotPurger` must make
every save of a state loaded before the purge write nothing, which is what
`EventStore.saveSnapshot(streamId, version, state, snapshotVersion, snapshotPurgeGeneration)` and
`AggregateHistory.snapshotPurgeGeneration()` are for.

**With an integration**, declare the purger as a bean: the auto-configured `ForgetSubjectService`
runs every `SubjectDataPurger` bean, and the purger `BackendStores.snapshotPurger` builds is one.
Build it from the integration's `BackendStores` bean:

```java
import java.util.List;
import org.streamrune.core.backend.BackendStores;
import org.streamrune.core.gdpr.SnapshotPurger;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.StreamId;

// Spring: a @Bean method
@Bean
SnapshotPurger customerSnapshotPurger(BackendStores stores) {
    return stores.snapshotPurger(
        subjectId -> List.of(StreamId.of(CUSTOMER, AggregateId.of(subjectId.value()))));
}

// Quarkus: a producer method
@Produces
@Singleton
SnapshotPurger customerSnapshotPurger(BackendStores stores) {
    return stores.snapshotPurger(
        subjectId -> List.of(StreamId.of(CUSTOMER, AggregateId.of(subjectId.value()))));
}

// Micronaut: a method of a @Factory class
@Singleton
SnapshotPurger customerSnapshotPurger(BackendStores stores) {
    return stores.snapshotPurger(
        subjectId -> List.of(StreamId.of(CUSTOMER, AggregateId.of(subjectId.value()))));
}
```

`snapshotPurger` builds a new purger on every call; declare one bean per mapping.

**What the mapping returns.** The streams whose snapshots may hold the subject's data in the clear —
the streams of every aggregate whose state copies something from the subject's `@Encrypted` fields.
An application whose states hold no personal data at all (ids, flags, amounts) returns an empty list
(`subjectId -> List.of()`): the purger then purges nothing, and the forget service still has the
snapshot purger it requires. When the subject is not the aggregate id — orders that carry a
customer id, with the customer as the subject — the mapping looks the streams up: an index of
stream ids per subject that the application keeps, or a read model with a subject column (`SELECT
order_id FROM order_summary WHERE customer_id = ?`). A read model applies events after the command
that appended them, so a forget that runs while it trails the event store misses the newest
streams; keep the personal data out of such states, or call `forget` again once the read model has
caught up.

**The rule is checked on the purger object the service receives.** A wrapper or decorator around a
snapshot purger, and a purger for another store, must implement `SnapshotPurger` themselves. A
proxy that implements only the bean's declared type hides the marker; declare the bean as
`SnapshotPurger`, as above (or as `PostgresSnapshotStorePurger`), to be safe on every integration. On
Quarkus a normal-scoped producer (`@ApplicationScoped`) declared as `SubjectDataPurger` hands over
a client proxy without the marker; the integration looks through the proxy to the instance, so it
still counts. A snapshot purger whose scope is not active at startup (`@RequestScoped`) cannot be
looked through and does not count: give it `@Singleton`, `@ApplicationScoped` or the marker as its
declared type.

Without one, the application does not start: Spring when the context builds the service (with
`spring.main.lazy-initialization=true`, when the service is first injected), Quarkus and Micronaut
in their startup validator, which builds it on the startup event. The message names
the bean to declare and the property that opts out: `streamrune.gdpr.snapshot-purge=none` builds
the service with `withoutSnapshotPurge()`. The default is `required`; any other value fails startup,
and `none` beside a `SnapshotPurger` bean fails it too. An application that declares its own
`ForgetSubjectService` bean builds it by hand and the builder's rule applies to it directly.

**`withoutSnapshotPurge()` (`snapshot-purge=none`) is for an application that has never stored a
snapshot** — not for one that has stopped. Under `SnapshotPolicy.never()`, no *new* rows are written
to `snapshot_store`, but rows a stream accumulated before the switch persist indefinitely, never
read again and never overwritten (see the *Switching an actively-snapshotted aggregate to
`never()`* caveat in [`snapshot-versioning.md`](snapshot-versioning.md#caveats)), and they hold
exactly the data this section is about. Keep the purger while the table may still hold rows from
before the switch, or empty the table once by hand when you make the switch. The integrations'
default policy snapshots every `streamrune.snapshot-every-n-events` (100) events, so an integration
application stores snapshots unless it declares a `SnapshotPolicy.never()` bean from the start. A
custom `EventStore` that keeps snapshots elsewhere implements `SnapshotPurger` for its own store.

## Cached query answers are evicted

A `@Cacheable` query answered before the erasure holds the subject's data as it was then: an
`@Encrypted` field the handler decrypted, or a read-model row a purger is about to delete. Left in
the `CachingQueryBus`, that answer would be served until its TTL ran out, after the key was
shredded and the row purged. `forget(...)` therefore evicts the query cache given to
`ForgetSubjectService.builder().queryCache(cachingQueryBus)`:

- **Every query type, every caller's partition.** The service cannot tell which cached answers
  hold the subject, so it evicts them all (`CachingQueryBus.evictAll()`). Erasures are rare; the
  cost is one cache miss per query type afterwards.
- **After the last purger.** A query answered while a purge is running may cache the row that
  purge then deletes; only an eviction after it removes that answer. A load still in flight when
  the eviction runs drops its own answer once stored, so it is not served either.
- **Only when the key was deleted.** A forget whose `deleteKey` throws changed nothing and evicts
  nothing. After the key is gone, an eviction failure never stops the erasure, and it is handled
  like a failed purge: it is logged at WARN, counted in `streamrune.gdpr.purge_failed` under the
  name `query-cache`, recorded as a `FAILURE` audit row `query-cache eviction failed: ...`, and
  reported as `ForgetResult.queryCacheEvicted() == false`, so `fullyErased()` is `false`. An `Error`
  is also thrown once the erasure's other steps are done, like any other post-shred `Error`.
- **Wired for you.** With `streamrune.query-cache.enabled=true`, the Spring, Quarkus and Micronaut
  integrations pass their `CachingQueryBus` to the auto-configured `ForgetSubjectService`. Two
  `CachingQueryBus` beans with no default fail startup (Spring: `ifAvailable` finds more than one
  candidate; Quarkus: an ambiguous `Instance`; Micronaut: a non-unique bean) rather than leave one
  of them un-evicted. A `ForgetSubjectService` you build yourself evicts only if you call
  `queryCache(...)`.
- **This process only.** The cache is in memory. Another instance of the application keeps its
  cached answers until their TTL runs out, because a forget raises no event the other instances
  see. In a multi-instance deployment, give `@Cacheable` queries whose answers carry personal data
  a TTL you can accept as the longest time such an answer may outlive an erasure, or evict on
  every instance yourself (for example from a purger that broadcasts the eviction).

## A projection batch in flight during a forget

A projection reads a page of events, decrypts it, and writes its rows afterwards. A forget can run
in between: the page was decrypted while the key existed, the purger runs and deletes the subject's
rows, `forget` returns `fullyErased() == true`, and then the projection writes the page, putting the
subject's decrypted data back into the read model. Neither the key deletion nor the purger can reach
a page already in memory, on this replica or on another, and the framework cannot tell which rows a
projection writes for which subject. Close the window in the projection, in one of two ways:

- **Handle an event that says the subject is forgotten (recommended).** Append an event such as
  `CustomerForgotten` to the subject's stream as part of the erasure, and let every projection that
  keeps the subject's data delete or redact its rows when it handles that event. A projection
  handles events in global order, so a page decrypted before the forget is written before the
  projection reaches that event, and the event's handler removes what the page wrote. It also covers
  a projection that is far behind and a rebuild. The purger still runs at once for rows that are
  already there.

  **Precondition: no event after the forgotten event carries the subject's data.** The handler runs
  once; an event appended after it whose `@Encrypted` fields still decrypt — because it was
  encrypted while the key existed — is written by the projection after the handler ran, and
  nothing removes it. On the subject's own stream the decider closes this by refusing every command
  once the state is forgotten. For the subject's data on other streams (an order that carries the
  customer's address), choose one:
  - append the forgotten event after `forget` returns: every later `encrypt` for the subject is
    refused, so no event after it can carry the subject's data;
  - let the projection treat the subject as forgotten from that event on: it records the subject
    and refuses or redacts every later write for it;
  - combine with the second way below, which covers every event up to the head read after the
    forget.
- **Run the purgers again once the projections have passed the forget.** Read the head of the
  global stream after `forget` returns (`EventStore.lastGlobalOffset()`), wait until the checkpoint
  of every projection that keeps the subject's data (`OffsetStore.getLastOffset(name)`) is at or
  above it, and call `forget` again (idempotent; it runs every purger again). Every page decrypted
  before the forget has then been written, because it held only events at or below that head. It
  does not cover an `AT_LEAST_ONCE_IDEMPOTENT` projection whose leader is still writing a page while
  a new leader moves the checkpoint past the head; the event above covers that too.

`fullyErased()` cannot see either window: it reports that the key is deleted, that every registered
purger succeeded and that the query cache is evicted, at the moment `forget` returns. Nor does it
cover a peer replica whose `CachedCryptoEngine` still holds the subject's plaintext until the forget
signal evicts it (see *What a replica that cannot hear does* above): a snapshot or a projection page
built there from that cache after the forget holds the subject's data in the clear. Tell the data
subject the erasure is complete once `fullyErased()` is `true` and the projections are closed in
one of the two ways above.

## Request identities are not erased

Every command records who issued it, in plaintext, and a forget does not touch it:

| Where | What | Why it stays |
|---|---|---|
| `event_stream.metadata` → `userId` | the request identity of the command that appended the event | events are immutable; the metadata is not encrypted |
| `audit_log.user_id` | the request identity of every audited command and query | the audit trail must survive the erasures it records |
| `event_audit_log.user_id` | the request identity of every audited event | the same |
| `dead_letter_queue.user_id` | the request identity of a dead-lettered command, used when it is replayed | a replay runs as the original caller; the row is deleted by the retention sweeper |

The request identity is `RequestContext.userId`: in the authenticated-principal mode it is what the
`AuthenticatedUserResolver` returns, which for most identity providers is the login name or the
e-mail address; in the trusted-gateway mode it is the `X-User-Id` header (see
[Authorization](authorization.md#where-the-identity-comes-from-security)). If that is personal data,
it is a second copy of the user's identity that no erasure removes. Make it an opaque id: register
an `AuthenticatedUserResolver` of your own that returns a stable, non-personal id for the principal
(the identity provider's subject claim, or a UUID you keep beside the account), so these columns
identify nobody once the account's own data is erased.

The GDPR audit rows are the one place the framework hashes the requester: when the requester id
equals the subject id, `forget`, `reinstate` and `export` store the subject's hash
(`SubjectId.redacted()`) in `audit_log.user_id`, the same value as `audit_log.aggregate_id`. A
requester id that names the same person in another form (an e-mail principal erasing a UUID subject)
cannot be recognized and is stored as given.

## When a forget does not finish: call it again

There is no durable job behind `forget(...)`. If the process dies, or a step fails, anywhere
between the engine's tombstone, the key deletion, the audit rows and the purges, **call
`forget(subjectId, requester)` again** for the same subject. The re-call completes the erasure from
any point a previous call stopped at:

| Where the previous call stopped | What is left | What the re-call does |
|---|---|---|
| Before or inside `deleteKey` (a `FAILURE` row if the engine threw, no row if the process died) | Nothing changed, or the tombstone is recorded and the key file or Vault key still exists | Records the tombstone again (a no-op) and deletes the key |
| After `deleteKey`, before the `SUCCESS` row | Key deleted, tombstone recorded, no audit row | Writes the `SUCCESS` row and runs every purger |
| Between purgers, or between a purge and its audit row | Some read models purged, some audit rows missing | Runs every purger again (a no-op where the rows are gone) and writes their rows |
| After the last purge row | Erasure complete | Repeats every step harmlessly; the audit log gains one more attempt |

Every step is safe on what a partial run left behind: `deleteKey` is idempotent, the audit log is
append-only (a repeated row is one more attempt on record), purgers must be idempotent, and the
eviction clears whatever is cached. A partial run never makes the subject readable again: every
engine records the tombstone before, or in the same transaction as, the key deletion, so a deleted
key always has its tombstone. These guarantees are pinned crash point by crash point in the
framework's tests.

**Detecting an incomplete erasure.** An erasure is incomplete when any of these holds:

- `forget(...)` threw: an exception from `deleteKey` (a `GDPR_FORGET` `FAILURE` row records it), or
  an `Error` carrying the crypto-shred-completed note (it says whether the `SUCCESS` row is missing
  and which purgers failed).
- `forget(...)` returned a `ForgetResult` with `fullyErased() == false`.
- The audit log lacks, for the subject's hash (`SubjectId.redacted()`, stored in
  `audit_log.aggregate_id`), a `GDPR_FORGET` `SUCCESS` row with no summary (the shred row)
  followed by a `SUCCESS` row `purged read model '<name>'` for every registered purger. This is
  the check that catches a process that died mid-erasure: the missing `SUCCESS` row, or a missing
  per-purger row after it.
- The audit log holds, for the subject's hash, a `FAILURE` row `query-cache eviction failed: ...`
  newer than its last shred row: cached query answers may still hold the subject's data until
  their TTL runs out.

A process that dies before `deleteKey` writes anything leaves no audit row at all, so record each
erasure request in your own store before calling `forget(...)`, and mark it done only when
`fullyErased()` returned `true`; re-call every request still open. See the production guide's
runbook for the audit-log queries.

## What an erasure leaves behind

`deleteKey` makes the subject's values unreadable through StreamRune at once, on every backend.
Whether the key's bytes are also gone from every copy of the storage depends on where the backend
keeps them. Copies taken *before* the erasure hold the key on every backend except AWS KMS, which
never deletes one: a restore brings the key back, so re-apply the erasures recorded since the
restore point (see the [production guide](../production.md#backup-restore-and-disaster-recovery)).

**SQLite key store.** Every connection must carry `secure_delete=ON`: `SqliteDatabase` refuses a
pool without it at startup, and the erasure reads it back on the connection that deletes. SQLite
then overwrites the key's row with zeros in its page, and zeroes every page the delete frees. The
page as it was before stays in the database file and the `-wal` file until a checkpoint and a
truncation of the `-wal` file. `ForgetSubjectService.forget` asks the engine for that last, after the
purgers and the query-cache eviction (`CryptoEngine.afterErasure`): the engine runs `PRAGMA
wal_checkpoint(TRUNCATE)`, which also removes the earlier images of the rows the purgers deleted
from read models in the same file. A `deleteKey` called without `ForgetSubjectService` leaves the
truncation to its caller's `afterErasure`.

- **The truncation is best effort and short.** It waits about 200 ms for the connections that still
  read the `-wal` file, and holds the file's write lock for that wait plus the checkpoint's copy into
  the database file; the other writers wait that long. When a read
  keeps the file in use longer (a long report, a large `VACUUM INTO`, a WAL-shipping replicator such
  as Litestream, which keeps a read transaction open on purpose), it gives up with a WARN naming the
  subject's hash; the forget has completed all the same. The next forget's truncation removes what
  this one left, as does SQLite when the last connection to the file closes cleanly (it
  checkpoints and deletes the `-wal` file), and so does `PRAGMA wal_checkpoint(TRUNCATE)` run by
  an operator once the reader has finished.
- A process that dies between the erasure's commit and the truncation leaves the same earlier page
  images; the rerun of `forget`, or the next forget, removes them.
- **A rare stale copy can stay in the database file.** When rows are deleted, SQLite rebalances
  pages and rebuilds them; a rebuild can leave an old copy of a row it kept in the page's unused
  space, and when that row is erased later, only its live copy is overwritten. In a test workload
  of 6,000 mints and erasures, 2 of about 2,400 erased keys kept such a copy. It stays until the
  page is rewritten, and an online backup copies it. A `VACUUM` rewrites the whole file without
  them: run it after erasures, followed by `PRAGMA wal_checkpoint(TRUNCATE)`, with the application
  stopped or in a quiet hour. It holds the write lock for the whole rewrite, so every store write
  waits for it and fails after `busy_timeout`; it needs free disk space of up to twice the file's
  size, and the `-wal` file grows by about the file's size until the truncation.
- **Back up with `VACUUM INTO`.** It writes a compacted copy that holds no deleted row and no stale
  copy. The online backup API copies pages as they are, stale copies included.
- A WAL-shipping replicator keeps the `-wal` frames it shipped, with the key's earlier page images,
  for as long as its own retention says, as a PostgreSQL WAL archive does.
- With Vault, AWS KMS or the filesystem engine on the SQLite backend, no engine truncates the `-wal`
  file after a forget: the purged rows' earlier page images stay in it until later writes overwrite
  their frames or the last connection closes. SQLite's automatic checkpoints are passive: they copy
  pages into the database file and let the next writes start the `-wal` file from its beginning
  again, but they neither truncate nor clear it, so old frames stay until new frames overwrite
  those offsets. Run `PRAGMA wal_checkpoint(TRUNCATE)`
  after forgets when that matters.
- The file system keeps what it keeps: the blocks of a truncated file and earlier versions on a
  copy-on-write file system or an SSD stay on the device until reused. Put the database on an
  encrypted volume.

**PostgreSQL key store.** `deleteKey` deletes the key's row, and PostgreSQL does not overwrite a
deleted row. Its bytes stay:

- in the table's heap page, until the page is compacted or the space reused. A plain `VACUUM` (or
  autovacuum) compacts the page: the rows inserted after the dead one move over it, but when the
  dead row is the page's most recently inserted one, its bytes are left in the page's free space.
  `VACUUM FULL encryption_keys` (or `pg_repack`) rewrites the table
  without the deleted rows. It holds an `ACCESS EXCLUSIVE` lock on the key table while it runs, so
  every encrypt and decrypt waits for it; run it after erasures in a quiet hour, for example nightly.
  The rewritten table's old file is deleted, and its blocks are left to the file system;
- in the WAL. The key is in the record of its original insert, and the erasure writes a full image
  of the key's page into the WAL when it is the page's first change since a checkpoint (with data
  checksums on, the default of `initdb` since PostgreSQL 18, a hint-bit change logs one too). These records stay in `pg_wal`
  until the segment is recycled, in a WAL archive for as long as the archive keeps it, and on every
  streaming replica, which replays the same records into its own pages;
- in physical backups (`pg_basebackup`, volume snapshots, a point-in-time-recovery base backup):
  one taken after the erasure copies the pages and the WAL as they are, so it holds the key unless
  the table was rewritten before it and the WAL segments it copies all start after the
  erasure. A logical dump (`pg_dump`) copies live rows only.

So the bytes are gone from the live database once `VACUUM FULL encryption_keys` has run and the WAL
segments of the erasure are recycled, and from backups and WAL archives once every one that spans
the erasure has expired. Keep the retention of base backups and of the WAL archive within your
erasure deadline, encrypt both, and restrict who can read them. No statement of the engine can
shorten these windows: overwriting the key column before the delete writes a new row version and
leaves the old one, and the full page image is logged either way. To keep key bytes out of the
database and its backups altogether, put `encryption_keys` in a database of its own with its own
backup policy, or use Vault or AWS KMS.

**Filesystem.** `deleteKey` deletes the subject's key file and any stray `*.tmp` link to it; the
file system marks the blocks free without overwriting them, so the bytes stay on the device until
reused, in every block-level snapshot of the volume taken before they are, and in earlier versions
on a copy-on-write file system; a file-level backup taken after the erasure does not copy the
deleted file. Keep the key directory on an encrypted volume and bound the retention
of its snapshots.

**Vault.** `deleteKey` deletes the subject's transit key. Vault encrypts everything it stores
under its barrier key, so what its storage backend keeps of the deleted entry cannot be read
without unsealing Vault; a Vault snapshot or a backup of its storage taken before the erasure
restores the key.

**AWS KMS.** Nothing is deleted. The erasure is the tombstone, which the engine checks before
every use of a data key, and `reinstate` lifts it, after which the engine reads the subject's
values again. The shared CMK and every wrapped data key stay valid: a principal allowed
`kms:Decrypt` on the CMK can unwrap a value's data key under the encryption context
`{"streamrune-subject": "<SHA-256 hex of the subject id>"}`, which anyone who knows the subject id
can compute, and decrypt the value without StreamRune. Protect the tombstone store as the erasure
itself, restrict `kms:Decrypt`, and do not count an AWS KMS erasure as destroying key material.

## On the SQLite backend

With `streamrune.backend=sqlite` every engine works: the SQLite key-store engine
(`streamrune.crypto.sqlite.enabled=true`, keys in the application's SQLite file), the filesystem
engine, and Vault and AWS KMS with their tombstones in `forgotten_subjects` of the SQLite file. `streamrune.crypto.postgres.enabled=true` with `sqlite` fails the start, and so does
`streamrune.crypto.sqlite.enabled=true` with `postgres`. Without an integration, build the engine
from `new SqliteCryptoBackend().keyStoreEngine(dataSource, settings)` before you open the backend's
stores, as the [SQLite guide](../sqlite.md#plain-java) shows.

SQLite has one write lock per database file, and a projection batch holds it while the projection's
updater runs. That decides where an erasure may run:

- **Never inside a projection batch.** The SQLite engine's `deleteKey` and `reinstate`, and
  `SqliteForgottenSubjectStore`'s `forget` and `reinstate` (which Vault and AWS KMS write through),
  refuse with `IllegalStateException` when the current thread runs a projection batch or replay on
  the same file. An erasure that committed or rolled back with the batch would not be durable when
  it returns: a rollback would bring the key back, after a cache or a key backend had acted on the
  erasure. Call `ForgetSubjectService.forget` from a command handler, a saga step or other
  application code, never from a projection's updater.
- **A key minted inside a batch commits with it.** A projection writing an `@Encrypted` field of a
  subject without a key makes the SQLite engine mint one, on the batch's own connection, inside the
  batch's transaction: the key commits with the batch, or rolls back with it and with every value
  encrypted under it, and the rerun mints it again. After such a rollback a `CachedCryptoEngine`
  keeps the plaintext it cached for a ciphertext that no row holds, unreachable, until the cache's
  write TTL; and while the batch is open, `isKeyAvailable` on another connection does not see the
  key, so treat it as advisory.
- **Not inside an application transaction on the same file.** StreamRune never joins one, so a mint
  waits `busy_timeout` for the write lock that transaction holds and fails, saying so.
- **An erasure attempted inside a batch can also fail a concurrent one.** The engine refuses it, but
  through a `CachedCryptoEngine` it first waits for its subject's lock stripe; when another thread's
  erasure of a subject on the same stripe holds that stripe while it waits for the write lock the
  batch holds, that other erasure fails after `busy_timeout`. The cure is the first rule.

With the SQLite key-store engine the keys sit in the same file as the ciphertext, so a backup of the
file holds them too; see [Backup and restore](../sqlite.md#backup-and-restore). What an erasure
leaves in the file, the `-wal` file and later backups: see
[What an erasure leaves behind](#what-an-erasure-leaves-behind).

**The forget signal is in-process.** `InProcessCryptoForgetSignal` hands a forget to every engine on
the same database file in this JVM, on the thread of the `deleteKey` that published it. Each
subscriber is isolated, so one that fails never keeps the forget from the others, and the erasure
returns once its key deletion committed:

- An exception a subscriber throws is logged at WARN, and its signal keeps delivering.
- Any other `Error` (a `LinkageError`, an `AssertionError`) ends the signal that subscriber belongs
  to, for good: its engines hear no forget until the application is restarted,
  `CryptoForgetSignal.isListeningTerminated()` is `true`, `crypto-forget-listen` reads `DOWN` and
  an `ERROR` is logged. What those engines cached stays bounded by the write TTL, and an engine
  whose own eviction threw has already stopped serving what that eviction should have removed (see
  **When an eviction fails** in [the cache section above](#durable-erasure-on-vault-and-aws-kms-production)).
  The other engines on the file keep hearing.
- A `VirtualMachineError` (`OutOfMemoryError`, `StackOverflowError`) ends no signal: it reaches the
  caller of `deleteKey`, or `ForgetSubjectService.forget`, once every other engine on the file has
  had the forget. The key deletion has committed by then, so calling the erasure again converges:
  `deleteKey` of a deleted key deletes nothing, publishes the forget again and is audited again.
  An erasure that fails this way must be called again: the error can stop the forget before it
  reaches an engine, and until the retry that engine may still serve the subject's plaintext,
  bounded by the write TTL, while `crypto-forget-listen` reads `UP`.

An `Error` an engine's first eviction throws when it subscribes (in its constructor) ends the signal
in the same way, removes that engine from it and reaches the code that built the engine.
`CachedCryptoEngine` catches anything a signal's publish throws, other than a `VirtualMachineError`,
so a signal of your own cannot fail an erasure that committed either.

## Configuration

| Setting | Where | Effect |
|---|---|---|
| `.cryptoEngine(engine)` on the `StreamRune` builder | must be paired with `eventStoreFactoryProvider(...)` (or `eventStoreFactory(ConfiguredEventStoreFactory)`) | makes the event store crypto-aware |
| `@Encrypted(subjectId = "...")` | on a `String` record component | field is encrypted under that subject's key |
| `CachedCryptoEngine` TTL | `.expireAfterWrite(Duration)` | bounds how long decrypted PII stays cached (default 5 minutes) |
| `streamrune.crypto.cache.enabled` | Spring/Quarkus/Micronaut property (default `true`) | when `false`, the `CachedCryptoEngine` wrapper is skipped entirely on all three integrations, and the AWS KMS engine's data-key cache is off too, so neither decrypted PII nor a key that decrypts it is ever retained in heap — the deliberate no-cache GDPR posture, stronger than shortening the TTL |
| `streamrune.crypto.aws.data-key-cache.maximum-size` / `.expire-after-write` | Spring/Quarkus/Micronaut properties (defaults `1000` and 5 minutes) | the AWS KMS engine's cache of plaintext data keys: entries per map (`0` disables it) and how long a key lives after it was stored; ignored size when `streamrune.crypto.cache.enabled=false` |
| `ForgetSubjectService.builder().queryCache(bus)` | auto-wired by the integrations when `streamrune.query-cache.enabled=true` | every `forget(...)` evicts the `CachingQueryBus` after its last purger, in this process (see *Cached query answers are evicted*) |
| `SnapshotPurger` among `purgers(...)`, or `withoutSnapshotPurge()` | required by `ForgetSubjectService.Builder.build()` | the forget purges the subject's snapshots (`BackendStores.snapshotPurger(...)`: `PostgresSnapshotStorePurger` or `SqliteSnapshotStorePurger` for `snapshot_store`, which keeps each row without a state), or the application states it has never stored one; neither, or both, is refused (see *Aggregate snapshots*) |
| `streamrune.gdpr.snapshot-purge` | Spring/Quarkus/Micronaut property: `required` (default) or `none` | `required`: the auto-configured `ForgetSubjectService` needs a `SnapshotPurger` bean or startup fails; `none`: built with `withoutSnapshotPurge()` (refused beside a `SnapshotPurger` bean) |

### Startup fail-fast

If any registered event or state type has an `@Encrypted` component (directly or in a nested
record) but **no `CryptoEngine` is configured**, building the event store **fails fast with
`IllegalStateException`** rather than silently persisting that PII as plaintext. The check runs in
`EncryptedTypeGuard.check(...)` (`streamrune-crypto-api`, the public entry point a custom event
store calls too) from every builder of a `PostgresEventStore` and from the constructors of
`InMemoryEventStore` —
`PostgresEventStoreFactory.create()` (the path all three integrations use),
`PostgresEventStore.create(...)` and `PostgresEventStore.builder().build()` — before the database is
touched. A custom `EventTypeRegistry` that does not implement `registeredTypes()` is refused there
too, because it cannot be checked. Each integration additionally validates its command types on
boot.

The check follows the declared types: components, type arguments, wildcards and type variables by
their upper bound, arrays, and the permitted subtypes of a sealed interface. It cannot see behind
`Object`, a raw type or an interface that is not sealed, whose value is known only when it is
written. Declare a record that carries `@Encrypted` components by its own type or behind a sealed
interface.

One path is not checked. Command types registered with the plain-Java `StreamRune` builder are not
scanned, so a dead-lettered command's `@Encrypted` components are encrypted only when the bus's
`.objectMapper(...)` is `DeadLetterRetryRunner.createObjectMapper(cryptoEngine)`.

This is deliberate: an `@Encrypted` field with no engine is a compliance bug, so StreamRune refuses to
start rather than leak.

## Caveats

- **`deleteKey` requires a persistent `ForgottenSubjectStore` on vault and aws-kms.** Both engines'
  `build()` fails closed (`IllegalStateException`) without one — see *Durable erasure on vault and
  aws-kms* above. Never delete the shared aws-kms CMK itself to erase a single subject — that
  destroys every subject's data.
- **`reinstate(SubjectId)` never recovers key material a *completed* `deleteKey` destroyed on
  filesystem/postgres/sqlite/vault** — it only allows a fresh key to be minted; pre-erasure ciphertext
  stays unreadable through the engine (what storage keeps of a deleted key: see
  [What an erasure leaves behind](#what-an-erasure-leaves-behind)). On postgres/sqlite/filesystem "unreadable" means the designed
  replay-tolerant form — `[REDACTED]` via the key-generation scheme — even after the subject is
  re-keyed; on vault a completed-erasure reinstate is refused outright (re-register under a new
  subject id). After a **crashed** erasure on filesystem/vault the key material outlived the
  tombstone, so `reinstate` revives the pre-erasure key — re-run `deleteKey` first (see
  *`reinstate(SubjectId)` — undoing an erasure* above). On aws-kms the shared CMK is untouched, so
  `reinstate` always restores access to pre-erasure ciphertext — treat the aws-kms tombstone store
  as the actual erasure boundary.
- **A subject id holds no half of a surrogate pair.** `SubjectId` refuses one with
  `IllegalArgumentException`: the key stores hash the id's UTF-8 bytes, where every such half is
  `?`. `1.0.0` accepted it, and the data it wrote for such a subject lies under the id with `?` in
  the place of each half. To erase that subject, call `forget` with the `?` form. Every subject
  whose id has that form shares the key, so the call erases all of them; check first whose they are.
  An append whose `@Encrypted` field names such a subject is refused with `UnstorableValueException`
  before a key is created.
- **`CryptoEngine.reinstate(SubjectId)` writes no audit record.** Reinstate through
  `ForgetSubjectService.reinstate(SubjectId, UserId)`, which records a `GDPR_REINSTATE` row naming
  the requester (see *`reinstate(SubjectId)` — undoing an erasure* above).
- **`@Encrypted` components must be `String`.** A non-`String` component throws
  `CryptoOperationException` at type-scan time.
- **`@JsonUnwrapped(prefix/suffix)` over an `@Encrypted`-carrying record is supported — on
  jackson-databind 2.19+.** The encrypting writer survives Jackson's rename derivation and the
  prefixed/suffixed field is ciphertext at rest. Reading the unwrapped
  record back requires jackson-databind ≥ 2.19 (2.18 cannot populate creator properties of an
  unwrapped *record* target at all — fields deserialize as `null` even without encryption). One
  level of `@JsonUnwrapped` is supported: Jackson does not round-trip a record unwrapped inside an
  unwrapped record.
- **`@JsonFormat(shape = ARRAY)` is not supported on records carrying `@Encrypted` components.**
  Positional array serialization bypasses the encrypting writer and carries no property name for
  the decrypt side to resolve, so serialization fails closed with `CryptoOperationException`
  instead of ever writing the PII as plaintext. Serialize such records as JSON objects.
- **The wire form of an `@Encrypted`-carrying record must be a plain JSON object with per-property
  slots.** Any class-level mechanism that replaces the property-based bean
  serializer fails closed with `CryptoOperationException` at write time instead of leaking
  plaintext: `@JsonValue`, class-level `@JsonSerialize(using = …)`, `@JsonSerialize(converter = …)`,
  `@JsonSerialize(as = …)`, and using the record as a **Map key** (JSON object keys stringify via
  `toString()`, dumping every component). A single opaque wire value has no slot for ciphertext +
  subjectId, so no encrypted round-trip can exist — remove the override, or drop `@Encrypted` and
  encrypt at the container level. *Property-level* overrides on **another type's field** of the record type are a
  separate, deliberately unguarded blind spot — see *Property-level (de)serializer overrides …*
  below.
- **The subjectId component referenced by an `@Encrypted` field must itself be serialized.**
  `@JsonIgnore` on the subjectId component would let the write *succeed* — the
  encrypting writer reads the subjectId reflectively off the live record — while the stored JSON
  carried no subjectId property, so every later read would find no subjectId and silently return
  the Base64 ciphertext as the field value: permanently undecryptable data with zero error signal.
  Serializer construction therefore fails closed with `CryptoOperationException` naming the field,
  the subjectId component, and the remedy. Renaming
  the subjectId with `@JsonProperty` is fully supported (write and read resolve it through the
  same rename mapping, including under `@JsonUnwrapped` prefixes) — use a rename, not
  `@JsonIgnore`, when the Java name must not appear on the wire.
- **By-name property filters must not name an `@Encrypted` component or its subjectId.**
  `@JsonIgnoreProperties` / `@JsonIncludeProperties` on a property *referencing*
  an `@Encrypted`-carrying record (directly, via mixin, on a `List`/`Map`/array member whose
  content is the record, or a declared-`Object` member) is applied when the record's serializer is
  contextualized for that property — after every construction-time check — and would drop the
  subjectId writer (ciphertext stored without its key reference: permanently undecryptable) or the
  encrypting writer itself (the PII silently vanished from the stored event). Class-level
  `@JsonIgnoreProperties` / `@JsonIncludeProperties` on the record itself (and per-class config
  overrides) would remove the writers through a second, equally silent route. Both fail closed
  with `CryptoOperationException` at write time. Matching uses external/wire names (renames and naming
  strategies honored); filters naming only unrelated properties keep working. To keep a name off
  the wire, use a `@JsonProperty` rename — never filter the subjectId or the encrypted field.
- **An active `@JsonView`, or a `@JsonFilter`, must not hide an `@Encrypted` component or its
  subjectId.** Two more routes reach the same corruption as the by-name filters
  above, but decide it *per serialization* instead of per contextualization, so no
  construction-time check can see them: `@JsonView` is applied from a **separate** filtered-writer
  array that Jackson only consults when the writer sets an active view (`writerWithView(...)`), and
  a `@JsonFilter`'s per-property decision comes from a filter supplied at write time. Both fail
  closed with `CryptoOperationException` **at write time**, where the active view and the actual
  filter are known:
  - a view that excludes the subjectId writes ciphertext with no key reference (permanently
    undecryptable — the record then reads back as `customerId=null, email=<raw Base64>`, silently);
  - with `MapperFeature.DEFAULT_VIEW_INCLUSION` disabled (Spring Boot's default), a view that does
    not name the `@Encrypted` component drops the PII from the stored event entirely;
  - a `@JsonFilter` can do either, per property.

  The checks are **write-time by design, and only fire on the shapes that actually corrupt**: the
  same view-annotated record serializes normally under a matching view or with no active view at
  all, and a `@JsonFilter` that keeps both properties keeps working — the filter is *asked*, per
  bean, rather than the annotation being refused. `@JsonUnwrapped` forms are covered too (the
  message names the prefixed wire names). Keep the `@Encrypted` component and its subjectId in
  every view the mapper writes with, and never filter either out.
- **Class-level `@JsonDeserialize(using/converter/builder)` is not supported on
  `@Encrypted`-carrying records.** All three routes replace the bean deserializer
  before the decrypting wrapper can hook, so every read would construct the record with the raw
  Base64 ciphertext as the field value — silently: ciphertext in aggregates/read models/APIs, no
  `[REDACTED]` after a forget, no redaction observability, and snapshots re-encrypting the
  ciphertext one nesting level per cycle. Reads therefore fail closed with `CryptoOperationException`
  at deserializer construction. Writes are unaffected and correct, so data written under the
  annotation is fully recoverable — just remove the override. Property-level `@JsonDeserialize` on
  components *of* the record keeps working (the decrypting deserializer still wraps). Overrides on
  **another type's field** of the record type are the deliberately unguarded blind spot below.
- **Never put a property-level `@JsonSerialize`/`@JsonDeserialize` override on a field whose type
  carries `@Encrypted` components — this is unguarded, and the write side leaks PLAINTEXT PII.**
  The constraint is symmetric and covers every per-property form on the *referencing* field:
  `@JsonSerialize(using = …)`, `@JsonSerialize(contentUsing = …)`, `@JsonSerialize(converter = …)`,
  `@JsonSerialize(contentConverter = …)`, `@JsonSerialize(keyUsing = …)` and the matching
  `@JsonDeserialize(using/contentUsing/converter/contentConverter)`. Each replaces the record's own
  (de)serializer *for that one property*, with no `BeanSerializerModifier`/`BeanDeserializerModifier`
  hook firing for the record.

  The two sides fail very differently, and the write side is the severe one:

  | Side | What happens | Recoverability |
  |---|---|---|
  | **Write** | The override writes the record itself, so the encrypting property writers never run: the `@Encrypted` value lands in the append-only event store as **plaintext PII**, with no ciphertext and no error. Verified against jackson-databind 2.19.2 for all four of `using`, `contentUsing`, `converter`, `contentConverter`. | **None.** No key was ever minted, so no later `forget(subjectId)` can reach it — the plaintext is permanent unless the events are rewritten out-of-band. |
  | **Read** | The override receives that property's raw JSON, so the record is constructed holding the **Base64 ciphertext as the field value** — silently, with no `[REDACTED]` after a forget and no redaction metric. | **Full.** The stored ciphertext and subjectId are correct; removing the override restores correct reads. |

  Both routes are *observable* (`findSerializer`/`findDeserializer(AnnotatedMember)`), and both are
  deliberately left unguarded because the same annotation expresses a legitimate pattern that a
  guard cannot distinguish from a bypass:

  - a custom (de)serializer that pre-processes and then **delegates back** to the mapper
    (`provider.defaultSerializeValue(…)` / `ctxt.readValue(…)`) encrypts and decrypts correctly —
    only running the user's code tells the two apart;
  - a `converter` whose **output type is the record itself** (a normalizing pass-through) likewise
    keeps encrypting correctly — verified — so even the converter forms have a benign shape;
  - a read-side false positive is a replay DoS (every aggregate load and projection rebuild stops),
    and a write-side false positive stops the application persisting events at all.

  So: put custom (de)serializers on the **containing** type, or on components *of* the record
  (both fully supported), never on a field *of* the `@Encrypted`-carrying record type itself.
- **`deleteKey` sweeps a crashed mint's stray hard link (filesystem backend).** A hard crash between claiming a fresh key file (`Files.createLink`)
  and removing its temp name leaves TWO directory entries for the key inode. `deleteKey` therefore
  deletes the primary key file **and** sweeps the subject's stray `*.tmp` links, so the AES key
  cannot stay readable through a leftover link after an erasure that reported success. The mint
  itself does not heal such an orphan — cross-process it could delete a peer's live in-flight temp
  (see *The filesystem mint does not delete stray `*.tmp` files before minting* below) — so the erasure-time sweep is the load-bearing one.
- **An encrypt racing a completed erasure cannot resurrect a Vault transit key.**
  Vault transit **upserts** the named key, so an `encrypt` whose
  tombstone pre-check passed while a concurrent `deleteKey` completed in full would land its POST
  after the transit DELETE and re-create a live key for the erased subject. `encrypt` therefore
  re-checks the tombstone after the Vault call, best-effort deletes the resurrected key (enabling
  `deletion_allowed` first) and throws `SubjectForgottenException` instead of returning the
  ciphertext. One residue remains: a client that crashes or times out between its Vault POST and
  the post-check — or whose best-effort delete fails, which it logs at ERROR without throwing —
  leaves the stray key behind, carrying only brand-new random material that decrypts nothing (the
  subject's historical ciphertexts used the already-deleted key, and no post-forget ciphertext was
  returned), so it is compliance hygiene, not recoverable PII. Detect it by comparing live transit
  keys against tombstones: `vault list transit/keys` (adjust the mount) — any key named
  `subject-<hash>` whose `<hash>` appears in `SELECT subject_id FROM forgotten_subjects` is
  residue. Remove it by re-running the forget for that subject (`deleteKey` is idempotent), or
  manually: set `deletion_allowed=true` via `transit/keys/subject-<hash>/config`, then
  `vault delete transit/keys/subject-<hash>`.
- **A cross-process encrypt racing a completed erasure cannot re-mint a filesystem key
  — but the guarantee is POSIX-local.** The filesystem engine's
  encrypt-vs-deleteKey serialization is a per-JVM stripe lock, so with several JVMs sharing one
  key directory (two replicas on a shared volume; an admin job running forgets beside the app) an
  `encrypt` whose tombstone pre-check passed while another process's `deleteKey` ran to
  completion could mint a brand-new live key for the erased subject after the forget had already
  reported success. `encrypt` therefore re-checks the tombstone after the mint race resolves — on both the `link(2)` winner leg (it removes its
  freshly created key file plus stray `*.tmp` links and throws `SubjectForgottenException`) and
  the loser leg (it refuses to adopt, and removes, a race-window key when the tombstone is
  visible — the only live guard left if the winning process died before its own re-check) — and
  refuses outright when a key file coexists with a tombstone. Sound because `deleteKey` writes
  the tombstone *before* deleting the key file: a mint claiming after the erasure's delete
  necessarily sees the tombstone; one claiming before is removed by that delete.
  **Visibility scope (NFS).** The re-check assumes POSIX-coherent metadata — one kernel: a local
  filesystem, all sharing JVMs on one host, or a volume mounted by a single node. NFS clients
  cache attributes and directory entries (`acregmin`/`acdirmin`, negative-entry caching), and
  close-to-open consistency governs file *content* on open — it does not make one client's
  freshly created tombstone promptly visible to another client's `Files.exists`, and the
  erasure's own `deleteIfExists`/sweep resolve names through the same client cache. Across NFS
  *clients* the re-check therefore narrows the resurrection window to the attribute-cache
  timeout (commonly 3–60 s) but cannot close it. For hard cross-client erasure ordering, run
  every writer of a key directory on one host, mount with `actimeo=0`/`noac` (per-operation
  server round-trips), or use the postgres/vault/aws-kms backends, whose erasure serialization
  lives in the shared database.
  **Residue (crash window).** A mint that dies between its `createLink` and its
  re-check leaves a key file (possibly plus a `*.tmp` link) beside the tombstone. This is the
  filesystem twin of the Vault crashed-client residue: brand-new random material returned to
  nobody — nothing was ever encrypted under it, every later `encrypt` refuses while the
  tombstone exists, and every `decrypt` answers `KeyNotFoundException` from the tombstone —
  compliance hygiene, not recoverable PII. It is self-identifying: a `<hash>.subjectId` file
  whose `<hash>.forgotten` sibling exists. Remove it by re-running the forget for that subject
  (`deleteKey` is idempotent: tombstone re-write no-ops, key delete + sweep clear the residue)
  or by deleting the key file and its `*.tmp` links manually.
- **The filesystem mint does not delete stray `*.tmp` files before minting
  — pre-erasure orphans persist until the erasure sweep.**
  Every matching temp is crash residue only within one JVM. With several JVMs sharing a key
  directory, a matching temp can be a peer process's *live* pre-link mint, and deleting it would
  make that peer's `createLink` fail: a legitimate concurrent first-encrypt (and the command
  carrying it) would die with `CryptoOperationException` instead of adopting the race winner's
  key. Temp sweeping therefore happens only under the subject's governing tombstone — `deleteKey`'s erasure sweep and the post-mint
  refusal — where killing an in-flight mint is the documented erasure-wins semantics.
  **Operational note:** a mint that crashes between writing its temp and claiming it leaves an
  inert orphan (`<hash>.subjectId<random>.tmp` holding a never-claimed key that nothing was
  encrypted under) until the subject's erasure sweeps it. `find <key-directory> -name '*.tmp'`
  finds them; while the subject's primary key file is live (or absent with no
  tombstone) such an orphan is safe to delete at any time — but prefer letting the erasure sweep
  handle it unless directory hygiene matters, since a hit may also be a peer's in-flight mint if
  taken while the application is running.
- **Filesystem erasure is fsynced step by step, and so are the key mint, `reinstate` and
  the first use of a key.**
  `deleteKey` forces the tombstone (file, shard directory, key directory and any directory it
  created above it) to stable storage before it records the generation, forces the
  `<hash>.generation` record (before its rename, then the renamed entry) before it deletes the key
  file, and forces the delete before it returns. When there is no key file it records and forces the
  generation before the tombstone. Without that, nothing orders those steps on disk: a
  power loss after `ForgetSubjectService` had audited the erasure as complete could keep the
  key-file delete but lose the generation record (the next `reinstate` + `encrypt` re-mints the
  destroyed generation, and the subject's pre-erasure events fail with `CryptoMappingException`
  instead of reading as `[REDACTED]`), lose the tombstone too (a retried command re-mints without
  any `reinstate`), or lose the delete itself (the key file comes back and pre-erasure PII decrypts
  again) — and nothing re-runs a forget that reported success. A power loss mid-erasure leaves
  only the residue a crash leaves (the crashed-erasure notes above), which re-running the forget
  completes; a failed fsync fails the erasure loudly before the next step runs. Directory fsync
  needs a POSIX filesystem: on Windows/NTFS a directory cannot be opened to force it, so it is
  skipped there and directory-entry durability is whatever NTFS provides. A subject's first
  `encrypt` forces the new key's bytes while the key is still a temp file, publishes it with
  `link(2)`, removes the temp name, and forces the shard directory, the key directory and any
  directory it created before the key is used — also when it loses a mint race and adopts another
  process's key. An event committed under a fresh key therefore never outlives the key across a
  power loss: a power loss earlier in the mint loses only a key nothing was encrypted under (and
  leaves at most an inert `*.tmp` that the subject's erasure sweeps), and the next `encrypt` loads
  the surviving key or mints a new one. A mint whose fsync fails returns no key, and the same engine
  instance forces that published key again before its next `encrypt` uses it. A mint refused by a
  concurrent erasure forces its cleanup before reporting the refusal, and `reinstate` forces the
  tombstone removal before it returns (a power loss before that brings the tombstone back, which
  fails closed: `encrypt` keeps refusing until `reinstate` is re-run). The same rule covers a key
  file an engine instance did not mint: one a peer instance or process sharing the directory
  published (and may not have forced yet, or died before forcing), or one this application's
  previous run published. The first `encrypt` in an engine instance that would use such a key
  forces the key file, its shard directory and the key directory before it encrypts anything under
  it, and fails with no ciphertext if that fsync fails (the next `encrypt` forces it again). A power
  loss before those forces can only take a key that no instance had forced yet — and no ciphertext
  exists under such a key, because every instance forces a key before its first `encrypt` under
  it; the next `encrypt` loads the surviving key or mints a new one. The instance then remembers
  the key file (by a fingerprint of its content, for the 16,384 most recently used keys), so later
  encrypts cost no fsync, and a key file replaced under the same name — erased, reinstated and
  re-minted by another process — is forced again on its first use. `decrypt` never forces: it
  produces no ciphertext, and every ciphertext it can read was written by an `encrypt` that had
  already forced its key. The key directory itself is assumed provisioned, or created by a mint
  that completed its forces: a first use forces nothing above the key directory, so a key
  directory a peer's first-ever mint created and died before forcing can still be lost with every
  key under it. When several instances or processes share a key directory, create it ahead of
  first use.
- **`[REDACTED]` is a sentinel, not proof of erasure.** A field whose plaintext literally equals
  `"[REDACTED]"` round-trips unchanged while its key exists; confirm an
  erasure by its audit row (`GDPR_FORGET` with `SUCCESS` for the subject's hash) or by the subject's
  tombstone, not by string comparison. `CryptoEngine.isKeyAvailable(subjectId)` is no proof either:
  it is `false` also for a subject that never had a key and for a key that was lost.
- **The audit log stores `userId` as plaintext, by design** — the audit trail must survive the
  subject's erasure. Do not put the subject's PII in audit fields, and make the request identity an
  opaque id (see *Request identities are not erased*). A GDPR audit row whose requester is the
  subject itself stores the subject's hash instead.
- **Purgers must be idempotent.** A `forget(...)` may run more than once; purging a subject with no
  rows, or purging twice, must be a safe no-op.
- **Give every purger a literal, stable, unique `name()`.** It is the label in the audit trail, the
  `purge_failed` metric tag and `ForgetResult.failedPurgers()`; a shared name is refused at build
  time. A class name stands in when `name()` fails, but it changes when the class is renamed or
  moved.
- **Give every collector a literal, stable, unique `name()`.** It is the section key in the
  `SubjectExport`, which a consumer parses; a shared name is refused at build time. A class name
  stands in when `name()` fails, but it is an internal detail that changes when the class is
  renamed or moved.
- **Cache TTL matters after erasure.** A too-long `CachedCryptoEngine` TTL keeps decrypted PII
  readable in memory after `deleteKey`; keep it short, or set `streamrune.crypto.cache.enabled=false`
  to skip the cache entirely (on AWS KMS this also turns the data-key cache off).

## Related guides

| Guide | What it covers |
|---|---|
| [audit.md](audit.md) | Recording who requested each erasure and export — the audit trail behind GDPR actions |
| [authorization.md](authorization.md) | Restricting who may issue `forget`/`export` requests |
| [../concepts.md](../concepts.md) | Aggregates, events, and the immutable event store crypto-shredding erases against |
