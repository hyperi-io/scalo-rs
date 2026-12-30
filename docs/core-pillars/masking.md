# Log masking

The logger redacts credentials and personal data in every line before it is written, by field name and by what the text looks like. The setup and the writer are in [logging.md](logging.md). Exported spans are masked by the same rules: see [tracing.md](tracing.md#masking).

---

## Sensitive-field masking

Applied at the write boundary, however a value reaches a log line. One rule decides whether a name holds a credential, `logger::is_credential_name`, grippo's `scrub::field` rule: a name does when its last words spell one of the `default_sensitive_fields()`, case-insensitively. The name is read word by word, so separators and camelCase don't hide a field: `db_password`, `x-api-key`, `api.key` and `secretAccessKey` all match. A term of six letters or more also ends a last word part-way, as in `PGPASSWORD`. A term earlier in the name doesn't count, so `token_count`, `tokenizer`, `mapping`, `author`, `bypass` and `session_count` stay in clear.

Two cases differ. A trailing qualifier such as `value`, `header`, `pem`, `hash` or `raw` is dropped first. That makes `password_hash` and `ssl.key.pem` match. And `password`, `passwd`, `passphrase`, `pw`, `authorization` and `authorisation` match as any whole word, as in `password_confirmation`.

Letters in any script count, case-folded, so `ПАРОЛЬ` matches `пароль`. A name matches in the letters it is written in. `"p\u0061ssword":` in JSON text reads as `password`, but `pa\x73sword=`, `%70assword=`, `api\_key=` and `password` spelled with a Cyrillic or accented letter keep their values. List a name in another script as a sensitive field. A field with no letter or digit can match no name: `setup` rejects it with `LoggerError::SensitiveField`, and `MaskingLayer` and `mask_sensitive_string` skip it with one warning.

The default list covers passwords, tokens, API keys, secrets, keys a qualifying word makes a credential (`signing_key`, `tls_key`, `ssh_key` and the rest, where `routing_key` is not one), auth and session values, certificates, connection strings, and personal data (`ssn`, `credit_card`, `card_number`, `cvv`, `pin`, `email`, `phone`). `tfn` and `medicare` are not on it, and `logger.scrub.pii.regions: [au]` masks them by value. scalo-py's logger uses the same list and the same rule, and both are checked against one corpus, `crates/scalo/tests/fixtures/credential_masking_parity.json`.

JSON mode walks the object tree, and a key naming a credential masks its whole value at any depth. A bare `key` or `value` is judged with its parent's name, so `"tls": {"key": ...}` and `"accepted_headers": [{"values": [...]}]` mask while `"partitioner": {"key": ...}` does not. Inside an array, a two-item array whose first item names a credential, the form a header list takes, masks its second item. A two-item array directly under a key is a list. Under a key holding the word `headers`, such as `request_headers`, every pair's value is masked whatever the header's name. That includes `["accept", "application/json"]`. Every string, the message included, is then masked by gitleaks' secret rules and as text, as below.

Extend rather than replace:

```rust
let mut fields = logger::default_sensitive_fields();
fields.push("employee_ref".into());
setup(LoggerOptions { sensitive_fields: fields, ..Default::default() })?;
```

For a value with no recognisable name or pattern, use `SensitiveString` from
[config](config.md) -- it serialises as `***REDACTED***` regardless of caller.

---

## Masking text

Text-mode lines, and every string in a JSON line, are masked for:

- the password in `scheme://user:password@host`, up to the last `@` a host follows, so one holding `@`, `/`, `?` or `#` goes whole. Nothing tells such a password from an `@` later in the path or query, so `https://u:p@host/x?to=ops@example.com` is masked through to `example.com`. `logger::mask_url_userinfo(text, mask, keep_user)` applies the same rule to any string, and `logger::url_passwords(text)` returns every non-empty password it masks, in order, read by the same scanner.
- the token after the word `bearer`.
- signed URL parameters. See [Signed URL parameters](#signed-url-parameters).
- the scheme and credentials after an authorization key, or after any credential key whose value opens with an authentication scheme. See [Authorization and schemes](#authorization-and-schemes).
- the value after `key: value` and `key=value` whose key names a credential. See the rules for values below.

A quoted value runs to its closing quote, past escaped quotes. One that no unescaped quote closes, such as `"abc\"`, runs to its next quote instead, so honouring escapes never masks less than ignoring them. One with no closing quote at all is masked to the end of its line, or, for a double-quoted value after `:`, which may cross lines, to the end of the text short of a line break that ends it.

A `Name(...)` value such as `Some("...")` goes whole: the name is letters, digits and `_`, parentheses nest, and a quoted string inside may hold `)`, span lines, and close at its next quote when no unescaped one follows. One that does not close within 4096 bytes is masked to the end of the text, short of a line break that ends it. An unquoted value runs on across digit groups, so `pin: 1234 5678` goes whole. For `key::value` and Rust paths, see [Double-colon keys](#double-colon-keys).

All of it writes `[CREDENTIAL_FIELD_REDACTED]` in place. A coloured text line holding a credential is written without its colour, since its escapes split `name=value` apart.

| Input | Output |
| --- | --- |
| `password=secret123` | `password=[CREDENTIAL_FIELD_REDACTED]` |
| `{"clientSecret": "secret123"}` | `{"clientSecret": "[CREDENTIAL_FIELD_REDACTED]"}` |
| `x-api-key: secret123` | `x-api-key: [CREDENTIAL_FIELD_REDACTED]` |
| `Authorization: SSWS secret123` | `Authorization: [CREDENTIAL_FIELD_REDACTED]` |
| `postgres://svc:p@ss/w@db/app` | `postgres://svc:[CREDENTIAL_FIELD_REDACTED]@db/app` |
| `token_count=5` | unchanged |
| `partition_key=order_id` | unchanged |

---

## Secrets and personal data

Beyond URL passwords and bearer tokens, masking reads names, not values. grippo's bundled secret rules (gitleaks' set and grippo's own) also run over every string, and a secret one finds becomes that rule's token, such as `[AWS_ACCESS_TOKEN_REDACTED]`. Personal data is masked by value, as scalo-py's logger does: an email address becomes `[EMAIL_REDACTED]`, and cards, IBANs and phones under `logger-phone` (it needs `protoc`) take their own tokens. A percent-encoded address (`%40` or `%2540` for the `@`) is masked the same way. An opaque provider user id such as Okta's `00u1sentinel2abc3` isn't read as personal data, and stays unless its field name spells a default field.

---

## Hashed tokens

With `logger.hash_redaction: true` a secret or personal value becomes `[<RULE>_<32 hex>]`, the first 16 bytes of HMAC-SHA384 over it, so one address logs as one `[EMAIL_...]` token a search can follow. The key is `LOG_SCRUB_HASH_KEY` (16 bytes or more, else `setup` fails with `LoggerError::HashKey`), or a random key per process when unset. Share the key with scalo-py and both hash alike. A value masked for its field name is hashed the same way, as `[CREDENTIAL_FIELD_<32 hex>]`.

---

## Scrub options

The `logger.scrub` options add to what masking checks. Every option is off or empty by default. An option that names nothing fails `setup` with `LoggerError::Scrub`. The keys and their formats are scalo-py's so one `logger.scrub` block serves both. With `metrics` on, each masked value adds to `log_redactions_total`, labelled by the rule that found it.

```yaml
logger:
  scrub:
    pii:
      regions: [au]
    except_fields: [fields.request_digest]
```

### Matching

- `pii.regions` masks national ids for these regions. `au` masks the ABN, ACN, Medicare and TFN, each confirmed by its check digit and a keyword before it, as in `TFN 123 456 782`.
- `secrets.config_file` is a gitleaks-format TOML whose rules run beside the bundled ones. In a line over `logger.max_line_bytes` the rules read 4,096 characters past each cut, and a JSON line can cut a string at 128 bytes. Set the limit to 0 if you log a secret longer than 4,096 characters.

### Allowlists

- `allow` holds allowlists in gitleaks' format (`regexes`, `stopwords`, `regexTarget`, `condition`) that spare a find of any check.
- `allow_rules` is the same, each with `rules` naming the rule ids it spares.
- `allow_marker` set to `honour` lets a `gitleaks:allow` in a line spare it from the secret rules. It is `ignore` by default, since whoever writes part of a line can write the marker.

### Observing and leaving alone

- `observe_rules` lists rule ids whose finds are left in place, and `log_redactions_total` doesn't count them.
- `except_fields` lists JSON field paths left in clear, exact or everything below a `.*`, such as `fields.request_digest`.
- `log_fp` lists log values left alone by default to check like any other, such as `epoch_ms`, or `all`.
- `skip_log_fp` lists log values to leave alone, such as `digit_columns`, the one checked by default.

---

## Credentials in text

Three kinds of credential in text have rules of their own: an authorization header, a double-colon key and a signed URL.

### Authorization and schemes

After a key holding `authorization`, such as `Proxy-Authorization` or `HTTP_AUTHORIZATION`, an unquoted value is the scheme and the credentials after it, masked together. The credentials are comma-separated items, so a `Digest username="u", response="r"` list goes whole. An item runs to white space, `,`, `}` or `"`, takes a quoted string after `=` whole, and never crosses a line, so `Authorization: Basic abc status=401` keeps `status=401`. After `=` an item ends at `&`, which separates form fields there, so `Authorization: SharedAccessSignature sr=x&sig=y` masks whole while `authorization=Basic abc&page=2` keeps `&page=2`. A key that ends in a word about the credential, such as `authorization_url`, is left alone.

After any other credential key, a value whose first word is an authentication scheme is read the same way, so `x-api-key: Token abc` and `header_value=Basic abc` mask whole. The schemes are the IANA registry's (`Basic`, `Bearer`, `Concealed`, `Digest`, `DPoP`, `GNAP`, `HOBA`, `Mutual`, `Negotiate`, `OAuth`, `PrivateToken`, `SCRAM-SHA-1`, `SCRAM-SHA-256`, `vapid`) and `ApiKey`, `AWS4-HMAC-SHA256`, `NTLM`, `SharedAccessSignature`, `SharedKey`, `SharedKeyLite`, `Splunk`, `SSWS` and `Token`, in any case. Any other first word keeps the word after it, so `password: abc later` keeps `later`, while `auth=basic user=bob` loses `user=bob`.

### Double-colon keys

A key may be joined to its value by `::`, so `password::abc` becomes `password::[CREDENTIAL_FIELD_REDACTED]`. A word after `::` with a single `:` behind it ends a path, such as the log target `app::auth:`, and isn't read as a key. A path such as `aws_sdk_secretsmanager::client` is left in clear, since `secretsmanager` isn't a credential word. A JSON line's root `target` is never masked, since it is the module path tracing writes and holds no user data.

A Hiera-style key such as `profile::db::password: x` is left in clear, here and in scalo-py, because in text it reads exactly like a log target. The `=` form, `profile::db::password=x`, is masked.

### Signed URL parameters

The value of `sig`, `Signature`, `X-Amz-Signature`, `X-Amz-Security-Token` and `X-Goog-Signature`, named in any case right after `?` or `&` and followed by `=`, is masked up to the next `&`, white space, quote or the end of the text. So an Azure SAS URL keeps everything but its `sig=`, and S3 and GCS presigned URLs lose their signatures. A name that only holds `sig`, such as `signal=`, `design=` or `?signature_type=`, is left alone.
