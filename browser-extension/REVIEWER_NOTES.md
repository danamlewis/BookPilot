# BookPilot Library Actions: reviewer notes

This desktop Firefox extension is an optional companion to the local, open-source
BookPilot application: https://github.com/danamlewis/BookPilot

The uploaded package contains readable source JavaScript, HTML, an SVG icon, the
privacy disclosure, and the MIT license. It contains no minified/generated code,
remote executable code, runtime dependencies, user data, or signing credentials.
Reproduction instructions are in `SIGNING.md`; packaging uses an explicit runtime
file allowlist. Node/web-ext are development-only validation dependencies.

The extension connects only to local BookPilot on port 5000. Firefox match-pattern
host permissions do not support port restrictions, so content.js and background.js
separately enforce port 5000. Only the localhost/127.0.0.1 loopback hosts are
accepted. BookPilot creates short-lived, one-use action intents; background.js
claims each intent before contacting the verified library URL. Runtime URL
validation restricts requests to HTTPS library-name.overdrive.com hosts and the
expected numeric book ID. Each library host must first be explicitly granted
through the toolbar popup. There is no tabs, cookie-reading, browser-history,
webRequest, native-messaging, or all-sites permission.

The manifest accurately declares authentication information, personally identifying
information, website activity, and website content. The extension uses browser
session cookies and the library CSRF token with that same library. It reads the
configured hold email and returns it only to that library as part of a hold. The
local BookPilot server receives only transaction outcomes, never cookies, tokens,
or notification email. No data goes to the developer or an analytics service.

If OverDrive has no notification address or explicitly rejects a hold for a
missing email, the extension reads the optional saved address from the local
settings endpoint. It requests confirmation in the initiating tab, naming
the book and library host. The address never travels in page messages. After
approval and a confirmed hold, it checks the library's default and edits only
the new hold if the default is still empty. A failure to verify the email
does not resubmit the hold. No tabs permission is required.

To Read's **Refresh holds** uses a separate read-only message. The background
script validates the sender, library hostname and permission before fetching
the fixed account holds and limits paths. It returns only the count and limit
or a status to the page. After the first refresh the page rechecks the affected
host after a library action. The totals stay in page memory.

To test without credentials, run BookPilot locally and connect a library host in
the popup. **Check sign-in** reports the signed-out state. A hold/borrow attempted
while signed out displays an error and restores discovery/save state. Core request
logic also has mocked automated tests covering confirmed holds, missing sign-in,
limits, interrupted submissions, and borrowing. Isolated browser fixture instructions
are in `tests/library_action_fixture.py`; the fixture contacts no real libraries.

Successful live transaction testing requires the reviewer's own library account.
A borrowed book uses the configured preferred loan period. Holds verify the
returned hold status; loans verify the returned expiry. Ambiguous responses are
flagged for user review and never automatically retried. No personal test account
or real patron credentials are included with this submission. If further testing
access is required, please request a suitable test arrangement.
