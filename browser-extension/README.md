# BookPilot Library Actions (Firefox)

This extension submits holds and loans from BookPilot without opening library tabs.
It uses Firefox's existing library session. Cookies, passwords, notification email,
and CSRF tokens stay in the browser; BookPilot receives only the action outcome.

## Installation

Open [BookPilot Library Actions](https://addons.mozilla.org/firefox/addon/bookpilot-library-actions/) in desktop Firefox 140 or newer, choose **Add to Firefox**, then follow the [local connection instructions](http://127.0.0.1:5000/library-arrivals/extension).

## Expected behavior

- **Place a hold** checks your signed-in library session, submits one hold, and
  verifies the hold through the library before saving the book as **On hold**.
- **Borrow** uses your library's preferred loan period (or its only allowed period).
  It confirms a returned expiry before saving the book as **Borrowed**.
- Signed out, missing card, missing hold notification email, unavailable preferred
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

`node tests/test_library_extension.cjs` tests mocked browser requests, including
signed out, hold limits, successful hold verification, interrupted responses,
preferred-period borrowing, destination validation, and absence of tab creation.
`python -m unittest tests.test_library_bridge` tests one-use request intents,
expiry, replay protection, availability changes, local saves, and failed outcomes.
Live-library validation requires loading the extension and connecting a library.
