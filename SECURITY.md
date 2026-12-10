# Security

## Reporting a vulnerability

Please report a vulnerability privately, through
[GitHub's security advisories](https://github.com/shutthegoatup/drover/security/advisories/new),
not in a public issue. Say what you found, how to reproduce it and which version you used.

You should have an answer within a week. A fix is released as a new version, with an
advisory that credits you unless you ask otherwise.

## Supported versions

Until v1, only the latest release gets fixes.

## What drover trusts

- The database. Anyone who can write to drover's schema can run any job.
- Job payloads are data to drover: it stores and returns them, and never interprets them.
- `droverhttp.NewHandler` authorizes every request unless `HandlerConfig.Authorize` is set,
  and does not authenticate. Put authentication in front of it before exposing it.
