# Web app notification integration

`clc-app-notifications.patch` contains the matching changes for the sibling
`clc-app` repository. The workspace permits writes only to `clc-notifications`
and `/tmp`, so the frontend was implemented and tested in
`/tmp/clc-app-notifications-fix`. The original app was not edited. Existing
wallet, account, catalog, `ISSUES.md`, and `NFC_PLAN.md` changes are excluded.

The patch adds cookie credentials and a persistent cryptographic installation
token; captures registration, user, and generation; guards account transitions,
delayed requests, ACKs, pushes, and multiple tabs; and commits inbox pages,
revisioned deletions, and cursors atomically. It uses the official
`centrifuge` 5.7.4 client with token refresh and automatic personal subscriptions.
Only live, unexpired foreground publications show a toast. A display ACK follows
the actual visible toast; history sync remains silent. Local display/read state
prevents duplicate Web Push display.

From this repository:

```sh
git -C ../clc-app apply --check "$PWD/patches/clc-app-notifications.patch"
git -C ../clc-app apply "$PWD/patches/clc-app-notifications.patch"
cd ../clc-app
vp install --frozen-lockfile
```

Set `VITE_WEBPUSH_BASE_URL` to the real notifications API, locally
`http://localhost:5005`, using the same session-cookie environment as clc-core.
The service supplies its public Centrifugo URL through `/realtime/token`.
The separate legacy `dev/webpush` mock on port 8787 does not implement these
authentication and realtime contracts; the environment example now targets the
real service.

Validation completed in the writable copy:

```sh
vp check --fix apps/web/src/features/notifications \
  apps/web/src/features/auth/hooks/use-identity-transition.ts \
  apps/web/src/routes/__root.tsx \
  packages/api/src/features/notifications packages/api/package.json apps/web/package.json

(cd apps/web && vp test run src/features/notifications \
  src/features/auth/hooks/-use-identity-transition.test.ts \
  src/features/auth/api/-identity-reset.test.ts \
  src/features/auth/hooks/-use-storage-owner.test.ts)

(cd packages/api && vp test run src/features/notifications/client.test.ts)
```

The targeted check passed for 43 files with no warnings or errors. The web tests
passed: 20 files, 159 tests. The shared transport tests passed: one file, three
tests. An SDK construction/refresh-error smoke check passed against the actual
distributed SDK JavaScript, and type checking used its actual distributed
declarations. `git diff --check` and `git apply --check` against the original app
passed.

Full `vp check` was also run. It stops on existing formatting issues in the
unchanged `README.md`, `cc_audit_market/index.html`, and
`cc_audit_settings/index.html`. These files were left untouched. A regular
dependency install could not complete because registry DNS requests failed with
`EAI_AGAIN`; the SDK files used for validation were obtained from its npm CDN,
and every added lockfile entry has its real registry SHA-512 integrity. Live
browser-to-Centrifugo delivery was not exercised. No app build was run, following
the app repository's instructions.
