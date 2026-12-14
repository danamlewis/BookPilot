# BookPilot Library Actions (Firefox)

This extension submits holds and loans from BookPilot without opening library tabs.
It uses Firefox's existing library session. Cookies, passwords, library email
and CSRF tokens stay between Firefox and the library. The local server receives
action outcomes.

## Installation

Open [BookPilot Library Actions](https://addons.mozilla.org/firefox/addon/bookpilot-library-actions/) in desktop Firefox 140 or newer, choose **Add to Firefox**, then follow the [local connection instructions](http://127.0.0.1:5000/library-arrivals/extension).

## Expected behavior

- **To Read → Refresh holds** checks each connected library's signed-in account
  for the number of holds used and the limit. These totals include holds placed
  outside BookPilot. They stay in the page, which rechecks the affected account
  after a library action. Missing counts and sign-in errors never imply zero holds.
- **Place a hold** checks your signed-in library session, submits one hold, and
  verifies the hold through the library before saving the book as **On hold**.
- If the library needs an email, the extension can use the address you saved
  under **Settings → Hold notification email**. It asks before sending that
  address to the selected library. After the hold is confirmed, it checks
  whether the library saved the address for future holds.
- **Borrow** uses your library's preferred loan period (or its only allowed period).
  It confirms a returned expiry before saving the book as **Borrowed**.
- Signed out, missing card, no usable notification email, unavailable preferred
  period, missing extension permission, and rejected library requests show errors.
  The book stays in discovery and is not newly saved.
- A timeout or ambiguous response after submission is saved as **Hold requested**
  or **Borrow requested**. Check the library account and confirm the result in
  Library activity. Requests are never automatically resubmitted.
- Library session access is scoped to the individual hosts you connect. The
  extension has no tabs, cookie-reading, browsing history, or all-sites permission.
- Local BookPilot runs on port 5000. The in-app browser cannot use Firefox's session;
  open BookPilot in Firefox. Private windows and container-specific sessions are
  outside this prototype's support; use your regular Firefox library session.

The extension requests optional OverDrive host access only when you select
**Connect library**. This permits browser-local authenticated requests to that
library. It does not copy your login information to Python or store it in BookPilot.

## Verification

`node tests/test_hold_email_extension.cjs` checks consent, email verification
and recovery without contacting a real library.
`node tests/test_library_extension.cjs` tests mocked browser requests, including
signed out, hold limits, successful hold verification, interrupted responses,
preferred-period borrowing, destination validation, and absence of tab creation.
`python -m unittest tests.test_library_bridge` tests one-use request intents,
expiry, replay protection, availability changes, local saves, and failed outcomes.
Live-library validation requires loading the extension and connecting a library.

## Build dependencies

The Firefox validator uses `web-ext` during development and CI. The extension ZIP
excludes npm packages. Two overrides in `package.json` select patched releases of
`css-what` for the selector libraries and `minimatch` for `multimatch`. Revisit
these overrides when updating `web-ext` and remove them once the dependency tree
resolves to patched versions on its own.

From the repository root, run `npm ci --prefix browser-extension --ignore-scripts`,
`npm audit --prefix browser-extension --include=dev` and
`python scripts/build_library_extension.py --lint` to verify the build.
