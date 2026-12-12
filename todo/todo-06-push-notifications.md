# TODO 06 — Push notifications (iOS app, Apple Watch) via klopf (github.com/sijba-it/klopf, push.sijba.eu)

## Goal

When an agent finishes a reply, the user's iPhone (and, mirrored by iOS, Apple Watch) gets a
notification — switchable **per channel** in the app (e.g. on for the voice webhook, off for noisy
agents).

## Decisions

- **Own service: `klopf`**, deployed at `push.sijba.eu`, written in **Go** (static
  binary, small multi-arch image; stdlib HTTP/2 for APNs). Not part of the provisioner / admin:
  the provisioner holds Kubernetes RBAC, the relay holds the APNs key.
- **Registration is device-driven**: the app registers its device token with the relay
  (attested) and gets back an opaque push endpoint `https://push.sijba.eu/p/<id>`; it hands that
  endpoint to its Core. Cores never see the real token and can only reach the devices whose
  endpoint they were given. Anyone (hosted or self-hosted Core) can use it without onboarding.
- **Attestation from the start**: App Attest (iOS) and Play Integrity (Android) on registration;
  dev mode (off in prod) for simulator/debug builds. Go lib candidate covering both:
  `github.com/kacy/device-attestation` (verify license, maintenance, chain + counter checks
  before relying on it; the check is security-critical, review it ourselves).
- **Platforms**: APNs first, FCM second; per-endpoint `{platform, token}` behind the opaque id.
  UnifiedPush maybe later.
- **Sending backend**: write it ourselves (small) or run Gorush (`appleboy/gorush`) internally
  behind the relay - decide after a 1h spike (.p8 token auth, collapse-id, upkeep). Sygnal and
  uniqush-push are references only (Sygnal is Matrix-shaped).
- The APNs/FCM keys live only in the relay (Sealed Secret). Notification text is generic by
  default ("New reply in <channel>"); the relay never stores message content.
- Abuse limits: rate limit + max size per endpoint, revoke/rotate endpoint from the app, drop
  tokens APNs reports invalid (410).

## Pieces

1. **Relay** (new repo `sijba-it/klopf`, public like the others): `POST /v1/register`
   (attestation + device token -> opaque endpoint), `POST /p/<id>` `{title, body, channel,
   collapse_id}` (from a Core), `DELETE /p/<id>` (revoke); rate limits; APNs HTTP/2 with JWT;
   invalid tokens (410) removed and reported to the Core as 410.
2. **Core**: store the opaque push endpoints (never device tokens) + per-channel `notify` flag (SQLite); endpoints
   `POST /api/push/endpoints`, `PUT /api/push/channels/{id}`; on a *final* `reply`
   (not `reply_chunk`) with notify on, POST to `PUSH_RELAY_URL` (configurable, default
   `https://push.sijba.eu`). Skip when the app is currently connected on `/api/ws/replies`.
3. **App**: push entitlement + registration, send token to Core, per-channel "Notify" switch,
   tap opens the channel. Needs a new TestFlight build (`ios` branch flow).
4. **Tenant chart**: nothing per tenant beyond the default `PUSH_RELAY_URL` (no relay token: the
   endpoint itself is the capability).

## Interim

Pushover connector (`sijba-out-pushover`, `PUSHOVER_MATCH_SOURCES`) already covers per-source
phone/watch notifications without any of the above.

## Open

- Apple Developer: create APNs key, enable Push capability for the app's bundle id.
- Which events notify besides final replies (delivery failed, agent crashed?).
