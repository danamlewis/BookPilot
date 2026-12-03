# BookPilot Library Actions privacy policy

BookPilot Library Actions connects your local BookPilot application to library
websites you explicitly connect in Firefox. This extension has no telemetry,
advertising, developer-operated server, or analytics service.

## What it uses and where it goes

- **Library session information:** Firefox sends your existing session cookies to
  the selected library. The extension reads that library's CSRF token to authorize
  your requested hold or loan. It does not ask for, read, or store passwords, card
  numbers, or PINs. Cookies and CSRF tokens are not sent to BookPilot or its developers.
- **Hold notification email:** When you request a hold, the extension reads the
  email already configured at that library and sends it back to that same library
  as part of the hold request. It is not sent to BookPilot or its developers.
- **Book information and library activity:** Your local BookPilot instance supplies
  the selected book's ID, title, author, format, and library address. The extension
  requests that book's library page and sends a hold/borrow request to that library
  only when you choose the corresponding button. A sign-in check runs only when
  you click **Check sign-in**. It sends an action result to your local BookPilot
  instance so the application can save the book and track its library status.
- **Library connections:** Firefox retains the library-specific site permissions
  you grant. The extension's popup reads your saved library searches from the
  local BookPilot server to display connection controls.

Authenticated page contents and notification email exist transiently in browser
memory. The extension does not store them, send them to another library, or send
them to the developer. BookPilot stores reading history, selected-library searches,
book decisions, and action status in its existing local database. Its database
and local logs are controlled by the user, separately from the extension.

## Your controls

You choose which libraries to connect and explicitly initiate library transactions.
You can revoke a library permission or uninstall the extension in Firefox's Add-ons
Manager. Removing the extension does not delete BookPilot data or cancel library
holds/loans; manage those in BookPilot and your library account respectively.

This release supports regular Firefox windows and local BookPilot on port 5000.
Private windows, container-specific library sessions, and remote BookPilot servers
are not supported. The extension does not monitor other browsing activity.

## Mozilla permission disclosure

The manifest declares authentication information, personally identifying
information, website content, and website activity because the library operations
above use existing sessions, notification email, book metadata, and action results.
These declarations describe necessary functionality, not tracking or developer
collection. Firefox displays the declaration during permanent installation.

Source and support: https://github.com/danamlewis/BookPilot
