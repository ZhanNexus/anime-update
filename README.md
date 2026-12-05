# AnitoSho Update

## Sources

Source adapters live in `source/`. Each adapter exposes `create_source()` and returns the shared `ReleaseSource` contract:

- `name`: unique identifier used to isolate release IDs and bootstrap state.
- `interval`: polling delay in seconds.
- `fetch_releases(session)`: async list of `{"id", "title", "description"}`.
- `fetch_detail(session, release_id)`: async normalized detail with `status`, `url`, `source_name`, `size`, `downloads` (`[(label, url)]`), `subtitles` (`{url: language}`), and `screenshots` (`[url]`). Detail may also include `title` and `description` to refresh feed metadata.

The main loop owns polling, subscriptions, persistence, pending retries, paste creation, and sending. New adapters should normalize their source-specific data to this contract rather than adding source-specific branches to `main.py`.

Both AnimeTosho and CijaNepoi are enabled by default. Configure enabled adapters with a comma-separated environment variable:

```dotenv
ENABLED_SOURCES=anitosho,cijanepoi
```

For example, `ENABLED_SOURCES=anitosho` runs AnimeTosho only. The release database migration assigns existing records to the `anitosho` source and preserves their statuses and saved paste URLs.

## Subscriptions

Subscriptions are isolated per source. Add one with `/subscribe --anitosho <regex>` or `/subscribe --cijanepoi <regex>`. The legacy `/subscribe <regex>` command defaults to AnimeTosho.

`/listsubs` displays globally unique IDs with source prefixes, such as `anito-1` and `cija-1`. Remove a subscription with `/unsubscribe <id>`; no source flag is needed. Existing global subscription files migrate to AnimeTosho, while source-grouped subscription files are migrated to prefixed IDs.
