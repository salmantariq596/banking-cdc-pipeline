# PII-masked topics

Copies of the customer and account CDC topics with personal data masked
([ADR-0008](../adr/0008-masked-topics.md)). Set `PII_HMAC_KEY` in `.env`, then:

```bash
make masking
docker logs -f banking-pii-masking
```

Output: `banking.masked.CUSTOMERS` and `banking.masked.ACCOUNTS`. Consume with
`isolation.level=read_committed`.

These topics are **not access-controlled yet**: the source topics, which hold unmasked data, are
readable by the same clients.

Changing `PII_HMAC_KEY` changes every pseudonym; treat it as a migration (ADR-0004). The app
resumes where it left off, so events already written keep the old value, and the same is true after
a masking rule changes. There is no rebuild procedure yet.
