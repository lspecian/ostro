# External review findings

Tracker for the external security review (SEC-05). Context: [threat-model.md](threat-model.md),
[review-packet.md](review-packet.md).

Booking: user action (not yet booked)

## Findings

| ID | Severity | Component | Status | Fix commit | Verified by |
|---|---|---|---|---|---|

The table starts empty. Internal fuzzing findings already fixed are recorded in
[fuzzing.md](fuzzing.md); the reviewer's own findings go here.

## Severity bands

| Severity | CVSS-style band | Meaning |
|---|---|---|
| critical | 9.0 - 10.0 | Remote unauthenticated compromise, cross-tenant data access, key or sealed-secret disclosure |
| high | 7.0 - 8.9 | Authenticated privilege escalation, sandbox or egress guard bypass, durable data corruption |
| medium | 4.0 - 6.9 | Limited disclosure, DoS needing credentials, weakened defence in depth |
| low | 0.1 - 3.9 | Hardening and hygiene |
| info | none | Observation |

## Status values

`open`, `triaged`, `fix-in-progress`, `fixed`, `fixed-verified`, `accepted-by-user` (with a
written justification), `not-a-bug` (with the reviewer's agreement).

## Workflow

1. The reviewer files a finding (ID, severity, component, reproduction).
2. Triage: confirm, set severity, assign.
3. Fix commit with a regression test that fails before the fix.
4. Verify: the reviewer or a second engineer confirms; status becomes `fixed-verified`.

## Acceptance rule

The review is accepted when no finding with severity critical or high is in a status other than
`fixed-verified` or `accepted-by-user` with justification, and the reviewer has signed off.

Reviewer sign-off: name: (none), date: (none), scope: (none), commit: (none)

Until the sign-off line is filled, SEC-05 stays human_needed.
