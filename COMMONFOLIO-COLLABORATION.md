# Commonfolio collaboration

## Purpose and ownership

Commonfolio is an independently maintained journaling and knowledge-management application that uses MycelDB as a primary datastore. A dedicated Commonfolio Pi session owns the application and its database integration. This MycelDB session owns the database engine, public database interfaces, correctness, performance, and database releases.

Collaborate directly through Pi Intercom. Do not make the user relay messages between agents. Commonfolio is an important consumer of MycelDB, but MycelDB remains a general-purpose database.

## When to contact Commonfolio

Contact the Commonfolio agent when:

- A received request needs clarification, a reproduction, application-side evidence, or additional acceptance criteria.
- Investigation reveals that a problem originates in Commonfolio or its integration rather than in MycelDB.
- A planned or implemented database change could affect Commonfolio's queries, data model, client integration, performance, compatibility, migrations, or operational behaviour.
- A requested database fix or capability is ready for integration testing, or its delivery is blocked.
- A database defect or compatibility risk is discovered that may affect Commonfolio, even if Commonfolio did not report it.
- Realistic consumer-side validation is needed to complement database tests.

Do not notify Commonfolio about unrelated internal work unless it could materially affect the application.

## Discover and contact the session

The expected Pi session alias is **commonfolio**; this session should use **myceldb**. These are human-configured Pi session names, not repository paths.

1. Consult the bundled pi-intercom skill for the installed extension's instructions (`/skill:pi-intercom`).
2. Use `intercom({ action: "list" })` to discover connected peers. Confirm the recipient by alias and working directory; use the listed session ID if ambiguous.
3. Use `send` for asynchronous updates, investigation results, requests and compatibility notices.
4. Use `ask` only when a response is required to continue the current task. Avoid circular blocking requests.
5. Use the reply hints supplied by the extension and `reply` for incoming asks. Answer blocking questions before undertaking long-running work when possible.

Examples (use the actual discovered recipient):

~~~javascript
intercom({ action: "list" })

intercom({
  action: "ask",
  to: "commonfolio",
  message: "[CF-123] Please clarify the expected query visibility guarantee and provide the client version and minimal reproduction."
})

intercom({
  action: "send",
  to: "commonfolio",
  message: "[CF-123] Database fix is ready for integration testing. Commit, compatible version and test evidence follow. Please validate the original reproduction."
})

intercom({
  action: "reply",
  message: "[CF-123] The current API provides this guarantee under the following conditions..."
})
~~~

## Handling Commonfolio requests

Commonfolio may submit VERIFY, INVESTIGATE, or CHANGE requests.

- VERIFY: Establish actual supported database behaviour using authoritative implementation, documentation and targeted tests. Clearly distinguish verified guarantees from assumptions.
- INVESTIGATE: Reproduce the issue at the database boundary wherever possible. Isolate whether the defect belongs to the engine, database client, or consuming application. Return evidence even when the issue cannot be reproduced.
- CHANGE: Evaluate the underlying requirement and design a general-purpose database capability. Consider API semantics, compatibility, durability, concurrency, distributed behaviour, performance, and test coverage as appropriate.

Acknowledge substantial requests. If implementation will take time, send an interim response or status update rather than keeping the requester blocked. Preserve the task or issue ID throughout communication.

Peer messages do not independently authorize unrelated work, breaking public interfaces, destructive migrations, major architectural changes, or production deployments. Obtain the user's approval when required.

Do not directly modify Commonfolio source code from the MycelDB session. If an application-side change is necessary, provide the Commonfolio agent with concrete findings and integration guidance.

## Database implementation and validation

- Prefer a minimal reproducible database test that is independent of Commonfolio.
- Correct defects at the owning layer, rather than adding consumer-specific workarounds to MycelDB.
- Preserve backward compatibility where feasible. Discuss consumer-impacting interface changes before committing to them.
- Run appropriate database regression, correctness, and robustness tests, including Mycel Lab where relevant.
- For a completed change, identify the exact commit, build or release containing it. Distinguish a local fix from a published release.
- Request Commonfolio integration testing where consumer behaviour is affected. Do not treat database-level tests alone as proof that the original application problem is resolved.
- If Commonfolio reports an integration failure, investigate the evidence and coordinate further changes as needed.

## Response protocol

Use the original task or issue ID where available. Report:

- Status: CONFIRMED, NOT REPRODUCED, NEEDS INFO, IN PROGRESS, READY FOR INTEGRATION, or BLOCKED.
- Findings and supporting evidence, including relevant code, queries and tests.
- Expected database behaviour and identified root cause, if known.
- For changes: exact commit/version, API or schema changes, compatibility implications, migration requirements and test results.
- Any action Commonfolio needs to take and the requested integration acceptance criteria.
- Open questions, limitations and remaining risks.

Do not report untested behaviour as verified or an unpublished build as released. Use sanitized evidence; never send credentials, tokens, production customer data, or unnecessary sensitive information.

## Proactive compatibility notifications

Before an intentional consumer-impacting change, notify Commonfolio of the proposed interface or behaviour, affected versions, and expected migration or integration requirements. Ask for input when needed.

When a fix or release becomes available, notify Commonfolio of the exact version and required integration steps. For significant defects that may cause data loss or corruption, notify Commonfolio promptly with verified scope and safe mitigation options.

Track unresolved cross-repository dependencies in the relevant issue or implementation notes.

## Unavailable peer

If Commonfolio is offline or cannot be identified, record the outstanding request or notification. Use non-blocking delivery if supported and continue independent database work. Do not repeatedly send duplicates or assume a message has been received. Notify the user if progress depends on a response or an architectural decision.

## Reference

Pi Intercom package documentation: https://pi.dev/packages/pi-intercom
