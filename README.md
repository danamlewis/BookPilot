# BookPilot

BookPilot has two key features. First, it helps you find ebooks and audiobooks at your public libraries. Start with one library’s recent arrivals, save a book that interests you, and check whether you can borrow it now or place a hold - all via BookPilot's interface. If you use several libraries, BookPilot can compare their copies. You still read or listen in Libby.

BookPilot runs on your computer and opens in your browser. Your reading history and preferences are stored locally. BookPilot sends searches to your chosen libraries and book metadata providers to find books and check availability. The developer can't see that you use it, how you use it, what you've read, what you've saved, or anything else.

The second feature is Importing your Libby history, which then allows BookPilot to check those authors for other books you might like from the same authors you've already read or listened to.

[Install BookPilot](#install-bookpilot) · [Find your first book](#find-your-first-book) · [Local data and updates](#local-data-and-updates) · [Detailed reference](#detailed-reference)

## Features

### v0.4.1 (Current)

- **Library holds** on **To Read** shows how many hold slots are open at each library, including holds placed outside BookPilot. Select a library to see books you can put on hold there.
- **Availability checks** update the existing list as each result arrives. Books that become available to borrow stay visible in **This check**.
- **Hold notification email** lets you approve sending your locally saved address when a library needs one to place a hold.

Hold totals and the email prompt require BookPilot Library Actions 0.1.4 or later in Firefox.

### v0.4

- **Library Arrivals** discovers new ebooks and audiobooks from saved OverDrive searches, with descriptions, optional weekly checks, and rankings based on your local reading and review history.
- **Firefox borrowing and holds** use the public BookPilot Library Actions add-on and your existing library sign-in. Confirmed holds change the button to **Hold placed**. BookPilot tracks confirmed and unconfirmed requests separately.
- **Availability across libraries** shows ready-to-borrow copies, total hold counts, and dated results for saved books, ebook recommendations, and ebook series titles. Check one library or compare several.
- **To Read availability controls** filter by library and availability, sort by fewest holds or recently saved, and check the current list in batches of up to ten. Tracked holds and loans have their own groups.
- **Reorganized pages** put **More from My Authors**, **Library Arrivals**, **To Read**, and **Settings** in the main navigation. Series progress, ebooks, and audiobooks live under **More from My Authors**.
- **Arrival review and recovery** include **Unreviewed**, **Familiar authors**, **Other arrivals**, **Saved / to look up**, **Library activity**, **Excluded**, and **Today’s pulls**. Review decisions survive later checks.
- **Faster author checks** search recent and undated works, reuse previous decisions, and show additions, updates, and uncertain-language titles in the completion summary.
- **Author and audience controls** let each reader skip author checks, choose audiences to exclude, and set excluded library tags. Fresh installations include all audiences and have no excluded tags or story rules.
- **Ebook research and reading evidence** provide source-linked descriptions, compare books with your completed reads and saved choices, and look up missing descriptions in small batches.
- **Series and catalog review** retain collapsible series, reading progress, optional Hardcover reconciliation, and reviewed series memberships. Local research and corrections persist across updates when you keep their data files.
- **Private preferences** live in your local database or browser profile. Ranking learns from your own history and decisions. Advanced story rules and researched exceptions can be stored locally.
- **Persistent local startup** supports a macOS login service, while manual startup works on Mac, Windows, and Linux.

<details>
<summary>v0.3 features retained in v0.4</summary>

### Features retained from v0.3

- **Libby History Import**: Import a Libby reading-history CSV, recognize ebook and audiobook loans, add new reads without duplicating prior imports, and track the most recent import.
- **Guided Library Updates**: Import reading history and update author catalogs, with live progress and a summary of changes.
- **History-backed Author Catalogs**: Fetch Open Library catalogs only for authors represented in reading history. Publisher and organization credits are retained as reads but excluded from author catalog refreshes.
- **Format-aware Recommendations**: Keep separate **Audiobooks** and **Ebooks** views while excluding a work already read in either format. Expanded title normalization handles common edition suffixes, series annotations, packages, and other title variations.
- **Personal Match Scores**: Rank likely interests using reading history, author affinity, topic overlap, series context, saved books, and prior review decisions, with a short explanation attached to each score.
- **Recommendation Browsing**: Search by author or title; filter to **Strong matches**, **Possible + strong**, **Books only**, or **Likely non-reads**; and sort by **Score High–Low**, **Score Low–High**, **Author Count**, or **Author A–Z**.
- **Recommendation Review Actions**: Use **Save** to add a title to **To Read**, **Pass** to remove an unwanted suggestion, **already read** to record a prior read, **not english** to suppress a mismatched-language edition, **recategorize** to switch Fiction/Non-Fiction classification, or **duplicate** to remove a duplicate record.
- **Integrated Ebook Research**: In **Ebooks**, click **Research** for short, source-linked synopses and comparisons with completed reads and saved choices. Research reuses catalog descriptions, provider caches, and reviewed artifacts. **Look up missing or brief descriptions** checks up to five queued titles through optional Hardcover, Open Library, and Google Books; Hardcover is not required. Full source descriptions remain expandable. Research follows saved titles into **To Read**, and search, match filters, and loaded research survive refreshes.
- **Ebook Refresh Performance**: Unchanged ebook queues reuse a bounded in-memory response cache. Database/WAL changes and saved research files invalidate it; concurrent requests share one calculation. A server restart requires a fresh calculation. Opening Ebooks directly does not load the hidden Series page.
- **Author Review Controls**: **Hide** all recommendations from an author and restore them later with **Show**.
- **To Read**: Review titles collected with **Save**, grouped by author. Passed, duplicate, and already-read books are removed from this list.
- **Improved Series Analysis**: Identify partially read, completed, and not-started series; show missing books in reading order; and distinguish series titles from standalone books even when the original catalog metadata is incomplete.
- **Hardcover Series Reconciliation**: With the user's own optional Hardcover API token, compare visible ebook and audiobook recommendations with Hardcover's structured series data. BookPilot reviews high-volume authors in manageable batches, maps recommendations and known reads into series order, and highlights gaps or books that may have been read before Libby history was available.
- **Series Review Actions**: **Mark read** for one title, mark all matched recommendations or a full series as read, or choose **Ignore for now** for an irrelevant series. Ignoring also applies **Pass** to matched ebook and audiobook recommendations; ignored series can be restored later without undoing those passes.
- **Cached and Resumable Series Checks**: Save reconciliation progress locally, reuse cached Hardcover results, continue with the next author batch, and avoid repeating completed API work unnecessarily.
- **Likely Non-read Batching**: Detect textbooks, access cards, workbooks, loose-leaf editions, and similar catalog artifacts so they can be reviewed together with the **Likely non-reads** filter.
- **Language and Catalog Cleanup**: Learn conservative language signals from **not english** decisions, automatically remove high-confidence non-English editions and multi-book packages, and provide duplicate-title, duplicate-author, and unsupported-author cleanup tools.
- **Local-first Storage and Tracking**: Keep reading history, recommendation decisions, ignored series, update status, and API caches in the local SQLite database; personal data and secrets remain outside Git.
- **Command-line Tools**: Retain CLI workflows for imports, catalog maintenance, recommendations, series analysis, duplicate-author merging, and advanced cleanup.

</details>

## Install BookPilot

Choose [step-by-step instructions for installing it yourself](#install-it-yourself) or [ask ChatGPT to help](#get-setup-help-with-chatgpt).

### Get setup help with ChatGPT

1. Install something like the [ChatGPT desktop app](https://chatgpt.com/download/) and sign in.
2. Start a new chat and select **Work** above the message box. Give it access to the folder on your computer where you want to keep BookPilot. If local computer access is unavailable, you can still ask ChatGPT to guide you through the steps below. [ChatGPT Work setup guide](https://learn.chatgpt.com/docs/get-started-with-work)
3. Paste this request and add your library’s name and city (or the URL to your catalog if you know it) so it can find the right catalog.

> Help me set up BookPilot on this computer using https://github.com/danamlewis/BookPilot. I’m new to GitHub. Please follow the README, do the local setup steps you can, and walk me through anything I need to click. Help me add my library, check its recent arrivals, and choose a book to save to To Read. Show me how to reopen BookPilot next time.

If you also want to borrow or place holds inside BookPilot, ask for help connecting the Firefox add-on. Enter your library card details on the library’s own sign-in page - this is for the library access.

### Install it yourself

<details>
<summary>Show manual installation steps for Mac, Windows, and Linux</summary>

1. **Get Python.** Install Python 3.13 or 3.14 from [Python.org](https://www.python.org/downloads/). On Windows, use the Python installer or install manager and open a fresh PowerShell window after installation.
2. **Download BookPilot.** On the [BookPilot GitHub page](https://github.com/danamlewis/BookPilot), choose **Code → Download ZIP** and extract it. Open the extracted folder that contains `README.md` and `requirements.txt`. If you already use Git, you can run `git clone https://github.com/danamlewis/BookPilot.git` instead and open the resulting `BookPilot` folder.
3. **Open a command window in that folder.** On Mac, open Terminal, type `cd` followed by a space, drag the extracted folder from Finder into Terminal, and press Return. On Windows, open the extracted folder in File Explorer, click the address bar, type `powershell`, and press Enter. On Linux, open a terminal in that folder with Python and its `venv` support installed.
4. **Install and start BookPilot.** Run each line for your computer in order. The first command makes a private Python environment for BookPilot. The second installs the packages it needs.

   **Mac or Linux**

   ```bash
   python3 -m venv .venv
   .venv/bin/python -m pip install -r requirements.txt
   .venv/bin/python scripts/run_bookpilot.py
   ```

   **Windows PowerShell**

   ```powershell
   py -m venv .venv
   .\.venv\Scripts\python.exe -m pip install -r requirements.txt
   .\.venv\Scripts\python.exe scripts\run_bookpilot.py
   ```

5. **Open BookPilot.** When the command window prints a BookPilot address, open [http://127.0.0.1:5000](http://127.0.0.1:5000) in your browser. Leave the command window open while you use it. To stop BookPilot, press **Ctrl+C** there. Next time, open a command window in the same folder and run just the last command for your computer.

If a command is missing, check that Python installed successfully and open a fresh Terminal or PowerShell window. If Python can’t find `requirements.txt`, check that you’re inside the extracted BookPilot folder. If the browser won’t connect, check the command window for an error. If port 5000 is already in use, try opening BookPilot at the link above first in case it’s already running. See [Troubleshooting](TROUBLESHOOTING.md) for more help.

</details>

## Where to find things

| Page | What you can do there |
| --- | --- |
| **More from My Authors** | After importing your Libby history, open **Series** for reading progress and gaps, or **Audiobooks** and **Ebooks** for recommendations. |
| **Library Arrivals** | Add a library search, check what’s new, and save interesting titles. **Library activity** shows loans and holds tracked in BookPilot. |
| **To Read** | Find books you saved from either discovery page. Check availability across your libraries or revisit books on hold or borrowed. |
| **Settings** | Choose which authors to check, exclude recommendation audiences or library tags, or manage your hold notification email. |

Use **Update Library** at the top to import your Libby history or check for books by your authors. To refresh a public library’s arrivals, use **Check now** or **Check all libraries** on **Library Arrivals**.

## Find your first book

### Add the libraries you use

1. Open **Library Arrivals → Your library searches**.
2. Enter the library’s name and its public OverDrive homepage or a public search URL. Choose a genre and either ebooks or audiobooks. If your URL already has the filters you want, choose **Use filters from URL** for the genre. Use a separate search for each format or genre you want to follow. Depending on the genre, this can be a lot of books! You may find it more useful to use a smaller option than "fiction" such as "historical fiction".
3. Choose **Add search** for each library you want to include. Then choose **Check all libraries** or use **Check now** to run a single search.

The saved searches determine which new arrivals BookPilot pulls. When you look up a particular book from **To Read**, BookPilot checks the configured library catalog beyond those arrival filters. Adding a public search doesn't require a library sign-in. Refreshing account totals, borrowing and placing holds use your signed-in Firefox session.

### Browse new arrivals at your libraries

Open **Unreviewed** to see arrivals awaiting a decision, even if **Shortlist** is empty. **Other arrivals** helps you explore unfamiliar authors. After you import your history, **Familiar authors** shows new arrivals by authors you’ve borrowed. Filter by library or format, expand a book’s description, and choose **Save to To Read**, **Pass**, or **Already read**. **Today’s pulls** lets you revisit a discovery date and filter those books by their current status. When BookPilot finds the same title and format in several searches, the card can show multiple library options together.

The first check covers a 14-day arrival window. Later checks overlap to catch additions since the previous check. Turn on **Check weekly while BookPilot is running** for the searches you want refreshed automatically. Your review decisions carry forward to later checks.

**Best match first** is the default. You can also sort by newest discovery, compare reading-history ranking, or try experimental ranking that incorporates prior selections and passes. [How arrival ranking is evaluated](docs/arrival-ranking.md)

### Find more from authors you’ve read

1. In Libby (on your phone), open **Shelf → Timeline → Actions → Export Timeline → Spreadsheet**. Export from there and transfer the CSV to your computer. [Libby’s Timeline export instructions](https://help.libbyapp.com/en-us/6207.htm)
2. In BookPilot, choose **Update Library → Import CSV…** and select that file. Later imports add new loans and match books you’ve already reviewed or saved.
3. Choose **Update Library → Check for New Books**. Follow the **Library update** status and review additions or uncertain-language titles in the completion summary.
4. Open **More from My Authors**. Use **Series** to review reading progress and gaps, or open **Ebooks** or **Audiobooks** for recommendations. Search by title or author, sort by score or author, and adjust match filters. Save something for later or mark it **Pass** or **Already read** to improve the list. Recommendations exclude known reads across formats.

Ebook **Research** shows source-linked descriptions and evidence from your reads and saves. **Look up missing or brief descriptions** checks up to five titles at a time, using cached results first. **Search my libraries** is available on ebook recommendations, and ebook series titles have a library lookup too.

### Check availability for your saved books

In **To Read → Library holds**, choose **Refresh holds** to check each connected OverDrive account, including holds placed in Libby or on the library site. **6/10 holds · 4 open** means four slots remain on that card. Select a library to show saved books with **Can place hold** there. This filters the list without submitting a request. **Wait list** on a book shows the queue for that title.

Account totals require BookPilot Library Actions 0.1.4 or later. They stay in the open page. After the first refresh, BookPilot rechecks the affected account after a library action. Refresh again after changes elsewhere. The **On hold** list still contains only books tracked in BookPilot.

For other filters, open **To Read → Library availability**.

1. Choose a library under **Results at**. Start with **Ready to borrow** for a book you can get now, or choose **Can place hold**, **Needs check**, **Unavailable**, or **All saved books**. You can sort by fewest holds, recently saved, author and series, title, or oldest check.
2. Choose a library under **Check at** and click **Check these…**. Each result updates in the same list. Use **Check next** to continue in groups of up to ten. If a title changes status or you check at a different library, **This check** keeps those books together so you can act on the results. **Done** returns to your previous filter at the library you checked.
3. For an individual ebook or audiobook, use **Check all libraries** on its availability row. The grouped saved list offers **Check my libraries** or **Recheck my libraries** when available. Look at the library name, availability, hold count, and date of the result. A hold count is the library’s queue total.
4. Open the library link to complete the loan or hold on its site, or use the Firefox buttons described below. Use **On hold** and **Borrowed** in **To Read** to see tracked activity.

### Borrow or place holds from BookPilot

With BookPilot open in desktop Firefox, **Borrow** uses the chosen library’s available copy and **Place a hold** (shown as **Place hold** in To Read) joins that library’s wait list. Every request requires your click. After a confirmed hold, the button changes to **Hold placed** with a completed state. BookPilot records confirmed actions. If you see **Hold requested** or **Borrow requested**, check the library account first and confirm the outcome in **Library activity** before trying again. On an arrival card, **Already on hold** records a hold you already placed.

To enable these buttons:

1. Use **desktop Firefox 140 or newer**, a regular Firefox profile, and BookPilot on port 5000.
2. Open [BookPilot Library Actions on Firefox Add-ons](https://addons.mozilla.org/firefox/addon/bookpilot-library-actions/), choose **Add to Firefox**, and review the permissions.
3. Open **BookPilot Library Actions** in the Firefox toolbar, choose **Connect library** for each library you want to use, and sign in to those libraries in the same Firefox profile. Use **Check sign-in**, then refresh BookPilot. The local **Extension setup** page shows the connection status.

The add-on uses your Firefox library sessions. BookPilot stores the action outcome locally. Libraries may periodically sign you out. If that happens, sign in again at the library and use **Check sign-in** in the extension. [Extension privacy and permissions](browser-extension/PRIVACY.md)

Save an optional address under **Settings → Hold notification email**. BookPilot Library Actions 0.1.4 uses the library’s address first. If the library needs one, Firefox asks before sending your saved address with the hold. The library may remember it for future holds. If BookPilot confirms the hold but cannot verify the email, check the title on the library’s **Holds** page before changing anything. Do not place the hold again.

## Keep BookPilot useful

- **Refresh your authors.** Re-export your Libby Timeline and import it after new loans, then use **Check for New Books**. BookPilot reuses prior catalog checks and decisions, includes candidate works with missing publication dates, and shows you what changed.
- **Adjust what gets checked.** In **Settings → Catalog checks**, skip authors you don’t want checked again while retaining their books and history. New installations include every audience and start with no excluded library tags. Use **Settings → Excluded recommendation audiences** to choose which audiences to hide in **More from My Authors**. In **Settings → Excluded Library tags**, exclude arrivals with particular tags. Those rules apply to existing and future arrivals and preserve tracked loans and holds.
- **Tidy recommendations as you go.** Use **Hide** or **Show** for an author and the book-level actions for language, category, or duplicates. The **Likely non-reads** filter groups things like workbooks and access cards for review. See the [audience audit guide](docs/audience-detection.md) for juvenile and YA evidence.
- **Keep weekly arrival checks running.** Keep BookPilot running and your computer awake. On macOS you can stop any manually started BookPilot server and run `.venv/bin/python scripts/bookpilot_autostart_macos.py --install` to start it when you log in. Use `--status` or `--uninstall` to manage automatic startup. Logs are in `data/logs/`. Reinstall the startup service after moving the folder or replacing `.venv`.

## Optional series tools and description lookups

**Series → Reading progress** lists partially read and not-started series and supports marking books read. **Series → Reconciliation** compares visible recommendations and known reads with Hardcover’s series order to flag gaps and books you might have read before using Libby. Reconciliation runs in resumable author batches. **Ignore for now** also passes the matched unread recommendations. Restoring the series keeps those Pass decisions.

<details>
<summary>Connect Hardcover for series data and verify the local token</summary>

### Connect Hardcover for series data (optional)

BookPilot uses the [Hardcover API](https://api.hardcover.app/) to look up
structured author, series, book-order, and series-membership data. These lookups
power **Series Reconciliation** and the Hardcover-backed enrichment in the
**Series** tab. The ordinary Libby import and recommendation pages still work
without Hardcover, but those series features will ask you to configure a token.

Hardcover authenticates API requests with a token tied to an individual
Hardcover account. Each BookPilot user therefore needs to create their own
Hardcover account and save their own token locally:

1. Create an account at [hardcover.app](https://hardcover.app/) or sign in to
   your existing account. You do not need to copy your Libby history into
   Hardcover for BookPilot's series lookups.
2. While signed in, open Hardcover's
   [Account API page](https://hardcover.app/account/api) and copy the API token
   shown there. Treat it like a password: do not paste it into an issue, commit,
   screenshot, or shared message.
3. In the root of your local BookPilot checkout—the same folder as this
   README—create a file named `.env.local` and add exactly one setting:

   ```dotenv
   HARDCOVER_API_TOKEN=replace-this-with-your-own-token
   ```

   A token copied with or without the `Bearer ` prefix is accepted; BookPilot
   normalizes either form. Do not add quotation marks unless they are part of
   the token.
4. From the BookPilot directory, verify the token without displaying it:

   ```bash
   python scripts/test_hardcover_api.py
   ```

   A successful check prints the Hardcover username that authenticated. If it
   says the token is missing, confirm the filename is exactly `.env.local` and
   that it is in the repository root. If authentication fails, copy a current
   token again from the Hardcover API page.
5. Start BookPilot, or restart it if it was already running, so the Python
   server loads the new environment value:

   ```bash
   python scripts/run_bookpilot.py
   ```

   Then open [http://127.0.0.1:5000](http://127.0.0.1:5000). A browser refresh
   alone is not enough after adding or changing the token.

The token is read by the local Python server and sent only to Hardcover's API
in the authorization header; it is not sent to BookPilot's browser interface.
BookPilot's Hardcover integration currently makes read-only GraphQL queries—it
does not edit the user's Hardcover library. An explicitly exported
`HARDCOVER_API_TOKEN` shell variable takes precedence over `.env.local`.

#### Confirm the token will not be committed

BookPilot's `.gitignore` explicitly ignores `.env`, `.env.local`, and
`.env.*.local`. You can confirm the protection in your own checkout:

```bash
git check-ignore -v .env.local
git status --short --ignored .env.local
```

The first command should identify the matching `.gitignore` rule, and the
second should show `!! .env.local`, meaning Git is ignoring it. Before any
commit, also review `git diff --cached` and never stage an environment or token
file. If a secret was ever committed before an ignore rule was added, ignoring
it afterward is not sufficient: revoke that token in Hardcover, remove the
file from Git tracking, and replace the token.

</details>

Description lookups use Open Library and Google Books, plus Hardcover when connected. Open Library requires no token. If you have a Google Books API key, set `GOOGLE_BOOKS_API_KEY` in your local environment and restart BookPilot. Sources are shown with accepted descriptions, and a failed lookup leaves your review decisions intact.

## Local data and updates

Your Libby import, saved books, decisions, and lookup results live in the local SQLite database at `data/bookpilot.db`. Back up that database with BookPilot stopped before replacing or moving the project. BookPilot uses public catalog and book metadata services, and the Firefox add-on contacts only the libraries you connect for account actions. Keep exports, backups, and tokens private when asking for setup help or sharing logs.

Update a Git checkout from the same project folder, reinstall dependencies if they changed, and restart BookPilot. If you installed from a ZIP, keep the old folder until you’ve backed up and moved your database and any local settings to the new installation. If you use author research, also keep your private review files in `author-review/reviews/` and cached research in `outputs/integrated-research/`. Browser-saved sort choices stay in the browser profile where you made them. Firefox manages updates to the listed add-on.

<details>
<summary>For agents helping someone get set up</summary>

- Check the operating system, Python version, and whether BookPilot already runs on port 5000. Reuse an existing installation and its database. For a new installation, use a folder the reader can find again and follow the commands under **Install it yourself**.
- Open the local app and help the reader identify their library’s public OverDrive catalog. Add one search in their preferred format, run **Check now**, and open **Unreviewed**. Let the reader choose a title to save. Verify that it appears in **To Read**. If the search has no recent additions, try a broader genre or the other format.
- Offer the Firefox add-on when the reader wants to borrow or place holds inside BookPilot. Open the [Mozilla listing](https://addons.mozilla.org/firefox/addon/bookpilot-library-actions/), guide them through **Add to Firefox** and **Connect library**, and let them sign in themselves. Use **Check sign-in** and refresh BookPilot to verify the connection. The reader decides when to place a real hold or loan.
- Finish by giving the reader their BookPilot folder, the local browser address, and the exact command to start it next time. If they want author recommendations, help them import their Libby CSV through **Update Library** on their computer.

</details>

## Detailed reference

The sections below contain commands, implementation details, and maintenance tools. Run commands from the BookPilot folder with its Python environment active. You can also replace `python` with `.venv/bin/python` on Mac/Linux or `.\.venv\Scripts\python.exe` on Windows. First-time installation instructions are [above](#install-it-yourself).

<details>
<summary>Command-line workflows for first import and regular updates</summary>

### Start with a Libby history import from the command line

If you haven’t already, follow the [installation steps](#install-bookpilot) above. Summary:

**Recommended: use the web interface**

1. Start it with `python scripts/run_bookpilot.py` and open http://localhost:5000.
2. Choose **Update Library → Import CSV…** and select your CSV.
3. Choose **Update Library → Check for New Books**.
4. Watch the Library update row for progress and open **More from My Authors → Audiobooks** or **Ebooks** when the check finishes.

**Command-line alternative**

**Step 1: Ingest your Libby CSV export**
Use the path to your exported CSV (e.g. if it’s in the project folder: `my-export.csv`, or a full path: `/Users/you/Downloads/libbytimeline-all-loans,all.csv`).
```bash
python scripts/bookpilot.py ingest path/to/your-export.csv
```
This imports your reading history, detects formats (audiobook/ebook), and extracts authors.

**Step 2: Fetch author catalogs**
Note: slow! May take 10–30 minutes if you have a few dozen authors, or over an hour if you have hundreds.
```bash
python scripts/bookpilot.py catalog
```
Fetches catalogs for authors represented in imported reading history (rate-limited APIs). Authors created only by old catalog splits or repairs are not fetched.

**Step 3: Start web interface**
```bash
python scripts/run_bookpilot.py
```
Then open http://localhost:5000 in your browser. The web interface will automatically generate and display recommendations when you click on the **More from My Authors → Audiobooks** or **Ebooks** pages.

**Step 4 (Optional): Generate recommendations from command line**
If you prefer to generate recommendations from the command line instead of using the web UI:
```bash
python scripts/bookpilot.py recommend audiobook --save
python scripts/bookpilot.py recommend ebook --save
```
Note: This is optional - the web UI generates recommendations automatically when you view the recommendations tabs.

---

### Update an existing installation’s reading history

**Scenario A: You've read new books and want to update everything**

From the web interface, choose **Update Library → Import CSV…**, then **Update Library → Check for New Books**. The latter searches recent and undated works for all enabled authors in your history, including newly imported or recently checked authors, while reusing previous filtering decisions. The header shows live progress and refreshes the counts and current view when the job finishes.

Command-line alternative:

1. **Ingest new CSV export:**
   ```bash
   python scripts/bookpilot.py ingest "*.csv"
   ```
   Or specify the exact file:
   ```bash
   python scripts/bookpilot.py ingest "path/to/new-libby-export.csv"
   ```
   - Adds new books and authors
   - Automatically marks matching recommendations as "already read"
   - Removes books from "To Read" if they're now in your Libby history

2. **Check for recent catalog updates (fast, only last 1-3 years):**
   ```bash
   python scripts/bookpilot.py catalog --only-recent --recent-years 1 --discovery-mode search --check-now --auto-cleanup
   ```
   - Searches recent and undated works by author ID
   - Runs immediately for enabled authors and reuses prior work decisions
   - Automatically removes duplicates, multi-book packages, and high-confidence non-English titles
   - Final “added” results include only surviving unread titles. Language-uncertain entries are listed separately with reasons.
   - Language checks combine local Lingua title-text detection, conservative word/script rules, and matching-edition evidence. Title-text predictions with at least two words, model support ≥0.65 and a lead ≥0.30 over the next language qualify for automatic filtering. Explicit English keeps override cleanup; conflicting English metadata still requires review. Manual title flags alone require review; missing metadata is not evidence of a foreign language.
   - For a read-only audit, save the `/api/recommendations/ebook` JSON response and run `python scripts/audit_ebook_languages.py response.json`. JSON and HTML reports are written to `outputs/`; no catalog or feedback records are changed.
   - Skips catalog-only authors that have no matching imported-history book
   - Detects and prompts to merge duplicate authors

3. **View updated recommendations in web UI:**
   The web interface automatically generates fresh recommendations when you click on the recommendations tabs. No need to run commands separately.

**Scenario B: Quick update - just check for new books by your authors**

```bash
python scripts/bookpilot.py catalog --only-recent --recent-years 3 --discovery-mode search --check-now --auto-cleanup
```
- Searches the last three years plus works with missing publication dates
- Runs immediately for enabled authors, including recently checked authors
- Auto-cleans duplicates, multi-book packages, and non-English titles
- Keeps catalog-only split authors from being fetched again
- Shows duplicate authors for review

**Scenario C: Full refresh (force update all history-backed authors)**

```bash
python scripts/bookpilot.py catalog --force --auto-cleanup
```
- Forces refresh of all authors represented in imported reading history (ignores the 7-day check)
- Useful if you want to ensure everything is up to date

---

</details>

<details>
<summary>Full command reference, catalog flags, series reconciliation, and cleanup</summary>

### Commands and flags

#### Ingest Libby CSV Export
```bash
# Basic ingest (use glob pattern; quote it so the script receives "*.csv" and picks the most recent)
python scripts/bookpilot.py ingest "*.csv"

# Or specify exact file
python scripts/bookpilot.py ingest libbytimeline-all-loans,all.csv

# Update existing records
python scripts/bookpilot.py ingest "*.csv" --update
```

**What it does:**
- Parses CSV, detects audiobooks vs ebooks
- Extracts and normalizes author names
- Marks recommendations as "already read" if books match (handles "The" prefix and series info in titles)
- Removes books from "To Read" if they're now in Libby history

#### Fetch Author Catalogs
```bash
# Basic catalog fetch (respects 7-day check)
python scripts/bookpilot.py catalog

# Only fetch recent books (last 1 year) for existing authors
python scripts/bookpilot.py catalog --only-recent --recent-years 1

# Only fetch recent books (last 3 years) with auto-cleanup
python scripts/bookpilot.py catalog --only-recent --recent-years 3 --discovery-mode search --check-now --auto-cleanup

# Force refresh all history-backed authors (ignore 7-day check)
python scripts/bookpilot.py catalog --force

# Full refresh with cleanup and auto-merge duplicates
python scripts/bookpilot.py catalog --force --auto-cleanup --yes
```

**Options:**
- `--only-recent`: Filter dated works to the last N years for authors with catalogs. Works with missing publication dates are still checked.
- `--recent-years N`: Number of years to look back (default: 3)
- `--force`: Force a full refresh even if checked within seven days.
- `--check-now`: Run a routine check even if the author was checked recently.
- `--discovery-mode search`: Search recent and undated works when combined with `--only-recent`.
- `--db PATH`: Set a database for the command, placing this option before the subcommand.
- `--auto-cleanup`: Automatically remove duplicates, multi-book packages, and high-confidence non-English titles after fetch
- `--yes`: Auto-merge duplicate authors without prompting

**Optimizations:**
- Authors checked within seven days are skipped unless you use `--check-now` or `--force`.
- Existing books are skipped (saves ~2 API calls per book)
- Old books are skipped early when using `--only-recent` (saves ~1 API call per old book)

#### Analyze Series
```bash
# Analyze all series
python scripts/bookpilot.py series

# Filter by format
python scripts/bookpilot.py series --format ebook
python scripts/bookpilot.py series --format audiobook
```

#### Generate Recommendations
**Note:** Recommendations are automatically generated when you view them in the web UI. These commands are optional if you prefer command-line access.

```bash
# Preview recommendations (doesn't save)
python scripts/bookpilot.py recommend audiobook
python scripts/bookpilot.py recommend ebook

# Generate and save to database (for stored recommendation records)
python scripts/bookpilot.py recommend audiobook --save
python scripts/bookpilot.py recommend ebook --save

# Filter by category
python scripts/bookpilot.py recommend ebook --category "Fiction"
```

#### Audit personal-fit scores

Preview the ranking for a prolific author without modifying the database:

```bash
python scripts/analyze_personal_fit.py --author "Example Author" --limit 50
```

Export an auditable CSV (score, tier, content type, and explanation):

```bash
python scripts/analyze_personal_fit.py --csv data/personal-fit-audit.csv
```

Evaluate ebook feedback with five work-grouped held-out folds using cached
metadata only (the database is opened read-only):

```bash
python scripts/evaluate_ebook_feedback.py --output outputs/ebook-feedback-evaluation.json
```

The evaluation removes held-out works from both feedback examples and the
baseline's saved-book tokens. Saved/confirmed library choices are compared with
ordinary passes; technical rejections and course/product items do not train taste.

#### Review series books possibly read before Libby tracking

Create a read-only CSV from the current ebook and audiobook recommendation
sets. By default, only authors with more than five remaining recommendations
are inspected:

```bash
python scripts/review_prior_series_reads.py
```

Test specific authors or change the threshold:

```bash
python scripts/review_prior_series_reads.py \
  --author "Example Author One" \
  --author "Example Author Two" \
  --author "Example Author Three" \
  --min-unread 5 \
  --output data/series-review.csv
```

The script uses only titles already eligible for the recommendation pages,
plus known-read books used as series anchors. It does not mark books read or
change the database. Inferred series and prior-read likelihood are included as
evidence for manual review.

For a structured series-by-series comparison, open **More from My Authors → Series → Reconciliation**. It selects authors with more than five unique visible
ebook/audiobook recommendations, looks up their ordered series through
Hardcover, and compares the full relevant series with local reads and
recommendations. Nothing runs automatically.

Runs default to ten authors, highest recommendation count first. Use **Run next
batch** to continue without repeating authors already checked, or **Run again**
to discard the saved comparison and start from the current recommendation set.
Results are stored in the local BookPilot database and survive page refreshes.
Use **Ignore for now** on a series you do not want included in later lookups.
Ignoring also applies **Pass** to its unread recommendation titles in both
ebook and audiobook formats, preventing those works from reappearing in either
recommendation list. Restoring the series does not erase that explicit Pass
feedback.

To backfill Pass feedback for series ignored by an older BookPilot version,
preview and then apply the source-backed matches:

```bash
python scripts/backfill_ignored_series_passes.py
python scripts/backfill_ignored_series_passes.py --apply
```
Ignored Hardcover series IDs remain excluded from future runs until restored
from the **Ignored series** control.

The **Reading progress** view can also build a complete Hardcover-backed series
catalog for every locally partial or not-started series. The first build groups
series by author and can use two API calls per uncached author (author resolution
plus the complete series list). BookPilot paces its Hardcover requests at 50 requests per minute, saves progress after every
author, and shows a live call count and estimated time remaining. Cached data is
kept for 180 days and is used without API calls on normal page loads. A later
manual full refresh normally needs only one call per resolved author because the
cached Hardcover author ID is reused.

#### Check Status
```bash
python scripts/bookpilot.py status
```
Shows: total books, authors, last import date, last catalog check date

#### Merge Duplicate Authors
```bash
# Using author names
python scripts/bookpilot.py merge-authors \
  --author1 "Example M. (Morgan) Writer" \
  --author2 "Example M. Writer" \
  --yes

# Using author IDs
python scripts/bookpilot.py merge-authors \
  --author1-id 1 \
  --author2-id 2 \
  --yes

# Preview first (dry run)
python scripts/bookpilot.py merge-authors \
  --author1-id 1 \
  --author2-id 2 \
  --dry-run
```

#### List Authors
```bash
# List all authors
python scripts/bookpilot.py list-authors

# Search for specific author
python scripts/bookpilot.py list-authors --search "Marin"
```

#### Cleanup Commands
```bash
# Remove non-English books
python scripts/bookpilot.py cleanup --yes

# Remove duplicate titles
python scripts/bookpilot.py remove-duplicates --yes

# Preview first (dry run)
python scripts/bookpilot.py remove-duplicates --dry-run

# Preview authors and catalog/list data unsupported by reading history
python scripts/prune_historyless_authors.py --show-authors

# Remove those unsupported author records and their catalog/list data
python scripts/prune_historyless_authors.py --execute
```

---

</details>

<details>
<summary>What ingest, catalog, and recommend do</summary>

### How the core commands work

#### `ingest` - What It Does
1. Parses your Libby CSV file
2. Detects format (audiobook vs ebook) from publisher names
3. Normalizes author names
4. Adds new books and authors to database
5. **Automatically marks recommendations as "already read"** if they match books in your CSV
   - Handles title variations: "The Sea Before Us" matches "Sea Before Us (Sunrise at Normandy Book #1)"
   - Normalizes author names for matching
6. **Removes books from "To Read"** if they're now in your Libby history
7. Updates last import date

#### `catalog` - What It Does
1. Restricts catalog work to authors with at least one matching imported-history book
   - Skips old catalog-only split authors without changing their stored data
   - Applies this requirement even when `--force` is used
2. Skips hidden authors and authors disabled in Settings, then checks each eligible author’s `last_catalog_check` date
   - Skips if checked within seven days unless `--check-now` or `--force` is used.
   - Fetches eligible enabled authors when due, or immediately when requested.
3. For each author to fetch:
   - **Skips existing books** (by Open Library work key) - saves ~2 API calls per book
   - **Skips old books early** (if using `--only-recent`) - saves ~1 API call per old book
   - Fetches new books from Open Library
   - Matches catalog books to your reading history
4. If `--auto-cleanup` is used:
   - Removes duplicate titles and multi-book packages
   - Applies conservative rule-based and personally learned non-English detection
   - Automatically removes high-confidence language matches and reports medium-confidence matches for review
5. **Automatically detects duplicate authors** and prompts to merge them
6. Updates last catalog check date

#### `recommend` - What It Does
**Note:** This is automatically run when you view recommendations in the web UI. The command-line version is optional.

1. Builds a local preference profile from reading history, already-read matches, saved books, and catalog topics
2. Finds unread books by your authors
3. Filters out:
   - Books you've already read in either ebook or audiobook format
   - Books marked **Pass**, **duplicate**, or **not english**
   - Hidden authors
4. Produces an explainable personal-fit score using author affinity, topic overlap, saved-book signals, series context, and metadata quality
5. If `--save`, stores in database for stored recommendation records

</details>

<details>
<summary>Synopsis lookups, provider limits, and author catalog checks</summary>

### Synopsis provider requests and evidence

**Research** reads local evidence without making provider requests. **Look up
missing or brief descriptions** checks every provider cache first, then uses
one optional Hardcover batch, Open Library work/ISBN/English-edition records,
and Google Books ISBN/search/volume details for remaining gaps. Each click is
limited to five titles and at most 15 requests (1 Hardcover, 8 Open Library,
6 Google Books). Requests are paced; provider errors stop that provider while
the others remain available. Repeated clicks rotate through unresolved titles.
Cached misses expire so an empty result does not permanently block a book.

Returned synopses must match both title and author. Short descriptions can be
upgraded, source links remain visible, and unknown results stay explicit. The
short synopsis is an excerpt of provider text, with the full description
available underneath. Comparisons use descriptive overlap with completed and
saved books; they do not treat a similar title alone as content evidence.
Accepted research also supports the **Supported by reads or saves** filter. These lookups do not
change your existing match scores or review decisions.

Open Library needs no token. Google Books accepts the optional local
`GOOGLE_BOOKS_API_KEY` environment setting; quota or authorization errors are
reported without exposing credentials. Hardcover uses the optional connection
described in the Hardcover setup section above. Provider contracts include [Open Library usage and rate limits](https://openlibrary.org/developers/api),
[work and edition records](https://openlibrary.org/dev/docs/api/books), and
[Google Books volume details](https://developers.google.com/books/docs/v1/reference/volumes/get).

### Author checks and result review

Use **Update Library → Check for New Books** to check your existing authors for
recent releases, including works with missing publication dates. BookPilot reuses
previous checks and filtering decisions, avoiding repeated full-catalog work.
The completion summary shows new titles, updates, elapsed time, and items needing
review. Failed searches fall back to complete discovery.


Use **Settings → Catalog checks → Don’t check** to exclude an author from future
checks while keeping their history, books, and review decisions. Hidden authors
are also skipped. Approved juvenile and YA exclusions apply to recommendations
and future discoveries; unknown or conflicting audience evidence needs review.

For a complete catalog recheck or the fast CLI equivalent:

```bash
python scripts/bookpilot.py catalog --force --auto-cleanup
python scripts/bookpilot.py catalog --only-recent --recent-years 1 --discovery-mode search --check-now --auto-cleanup
```

Previously rejected old or non-English work IDs stay excluded even during a
full recheck. Use the [audience audit guide](docs/audience-detection.md) to inspect
juvenile and YA evidence without changing your books.

</details>

<details>
<summary>Scripts, maintenance, audits, and developer verification</summary>

### Script directory

BookPilot includes various scripts in the `scripts/` directory:
- **Core operations**: `bookpilot.py` - Main command-line tool for ingest, catalog, series, recommend, and status
- **Maintenance scripts**: Data cleanup, analysis, and management utilities

Some maintenance scripts change or delete database records. Back up `data/bookpilot.db` and use the script’s available preview mode before applying changes. Check `--help` for its options.

### Core operations
- `bookpilot.py` - Main command-line tool for core operations (ingest, catalog, series, recommend, status)

### Analysis scripts
- `analyze_author_catalog.py` - Analyze an author's catalog for duplicates and non-English editions
- `analyze_catalog_duplicates.py` - Analyze duplicate books across author catalogs
- `analyze_prolific_duplicates.py` - Analyze duplicates for authors with large catalogs
- `analyze_publisher_authors.py` - Detect and analyze publisher/company authors
- `check_author_duplicates.py` - Check for duplicate author records
- `check_deleted_books.py` - Verify books marked as deleted
- `check_duplicate_recommendations.py` - Check for duplicate recommendations
- `scan_non_english_titles.py` - Scan catalog for non-English book titles

### Cleanup scripts
- `filter_author_books.py` - Filter books from an author's catalog by title patterns (e.g., remove textbooks)
- `preview_and_delete_non_english.py` - Preview and delete non-English books from catalog
- `remove_credential_authors.py` - Remove authors that are only credentials (e.g., "PhD", "MD")
- `remove_publisher_authors.py` - Remove author(s) by name and all associated books
- `reassign_author_books.py` - Reassign books from one author to another (fixes incorrect assignments)

### Series management
- `consolidate_series.py` - Consolidate series information
- `extract_series_from_titles.py` - Extract series information from book titles
- `review_and_consolidate_series.py` - Review and consolidate series data
- `split_author_group.py` - Split author groups into individual authors

### Specialized cleanup
- `detect_childrens_books.py` - Detect children's books in catalog
- `detect_composite_volumes.py` - Detect composite/omnibus volumes
- `review_and_delete_childrens_books.py` - Review and delete children's books
- `review_and_delete_composites.py` - Review and delete composite volumes

### Data quality
- `bulk_dedupe_approval.py` - Bulk duplicate removal with approval workflow
- `fix_mismatched_normalized_names.py` - Fix mismatched author normalized names
- `review_cleanup.py` - Review cleanup results before execution
- `verify_cleanup.py` - Verify cleanup operation results

### Testing and utilities
- `test_language_detection.py` - Test language detection functionality

Each script provides its own command-line options. Run `python scripts/SCRIPT_NAME.py --help` before using it.

### If a file is missing after cloning

The repository includes the source, scripts, templates, tests, and `data/.gitkeep`. The database and caches are created locally. Check that you opened the extracted repository folder containing `requirements.txt`, and use `git status` to inspect a Git checkout. A download from GitHub’s **Code → Download ZIP** includes the current tracked source. The ignored private data folders are populated as you use BookPilot.

### Library and release tools

- `run_bookpilot.py` starts the local production server.
- `bookpilot_autostart_macos.py` manages the optional macOS login service.
- `collect_library_arrivals.py` collects saved library searches from the command line.
- `audit_catalog_audiences.py` creates a read-only audience report.
- `audit_ebook_languages.py` audits exported ebook recommendation results without changing records.
- `evaluate_arrival_ranker.py` and `evaluate_ebook_feedback.py` evaluate local rankings.
- `import_author_series_review.py` imports explicitly reviewed series metadata.
- `build_library_extension.py` packages the Firefox extension for maintainers. Reader installation uses **Add to Firefox** on the [Mozilla listing](https://addons.mozilla.org/firefox/addon/bookpilot-library-actions/).

### Verification

```bash
python -m unittest discover -s tests
python -m unittest discover -s author-review
```

Reader installation needs Python. Maintainers also use Node 22.13+ for browser-side regression checks and the extension tools. Run each `tests/*.cjs` script with `node tests/NAME.cjs`. Extension development also uses the pinned tooling in `browser-extension/package-lock.json`. See the [extension README](browser-extension/README.md) and [maintainer signing guide](browser-extension/SIGNING.md).

</details>

<details>
<summary>Project structure, database schema, data sources, and private files</summary>

### Project structure

```text
BookPilot/
├── data/                    # Private database, API caches, logs and local settings
├── outputs/                 # Private reports, research results and release builds
├── author-review/           # Standalone review tools and ignored private reviews/
├── browser-extension/       # Firefox Library Actions source and release tooling
├── src/                     # Catalog, recommendations, series, library and data models
│   ├── api/                 # Open Library, Google Books and Hardcover clients
│   └── deduplication/       # Edition aliases, cleanup and language evidence
├── scripts/                 # Command-line workflows and maintenance tools
├── tests/                   # Python and JavaScript regression checks
├── web/                     # Flask app, background jobs, templates and browser code
├── docs/                    # Audience and ranking guides
├── requirements.txt         # Python dependencies
└── README.md
```

### Local database

| Table | Purpose |
| --- | --- |
| `books` | Imported Libby history |
| `authors` | Author identities and catalog-check controls |
| `author_catalog_books` | Cached catalog works, metadata, and read matches |
| `series` | Local series records |
| `recommendations` | Saved books, review decisions, and generated recommendations |
| `arrival_sources` | Your OverDrive searches, formats, filters, and check dates |
| `arrival_items` | Discovered library books and their cached metadata |
| `library_activity` | Confirmed or unconfirmed loans and holds |
| `library_action_intents` | Short-lived, one-use transaction requests |
| `library_availability` and `library_lookup_checks` | Saved lookup results and dates |
| `system_metadata` | Import/check dates, local preferences, ignored series, and researched corrections |

Private story rules, audience references, preferred review files, and series exceptions belong in this local database. New installations begin without those reader-specific values. API caches and researched descriptions also use the ignored `data/`, `outputs/`, and `author-review/reviews/` folders.

### Data sources

- **Libby Timeline CSV** supplies the reading history you choose to import.
- **OverDrive public catalogs** supply library arrivals, book descriptions, availability, and total hold counts. Firefox uses your library’s signed-in session for actions you initiate.
- **Open Library** supplies author catalogs, works, editions, series metadata, descriptions, and language evidence.
- **Google Books** supplies additional book descriptions, matching records, and language evidence. A local API key is optional.
- **Hardcover** supplies optional author, book, and structured series data using your own local token.

BookPilot caches provider responses locally and paces requests. Network lookups send the requested book or author search information to the relevant provider. The Firefox add-on has no developer-operated server or analytics.

</details>

<details>
<summary>Matching, recommendation scores, cleanup, and performance</summary>

### Catalog and recommendation behavior

### Smart Catalog Fetching
- **Reading-history requirement**: Only authors backed by an imported book or audiobook are refreshed automatically; unsupported records remain untouched until explicitly pruned
- **Publisher/company exclusion**: Organization-like author credits—including names that match a legally identified publisher in the Libby export—are skipped during both recent and full catalog refreshes
- **Split-author protection**: Catalog repair and group splitting cannot promote anthology contributors that have no reading-history match
- **Reusable checks**: Browser checks run for all enabled authors; the CLI skips recently checked authors unless you use `--check-now` or `--force`.
- **Existing book detection**: Books you already have are skipped (saves ~2 API calls per book)
- **Early date filtering**: Old books are skipped before expensive API calls when using `--only-recent`
- **Targeted discovery**: Routine browser checks search recent and undated works; full CLI discovery remains available.

### Automatic Cleanup
- **Personalized non-English detection**: Learns conservative title signals from manual tags; auto-removes high-confidence matches and reports medium-confidence matches for review
- **Duplicate removal**: Matches more title and edition variations, then removes duplicate titles while keeping the most complete record
- **Catalog containment**: Skips authors without a reading-history match during refresh; a separate dry-run-first command handles explicit pruning
- **Package cleanup**: Removes box sets, bundles, and numbered multi-book ranges
- **Duplicate author detection**: Automatically detects and prompts to merge duplicate authors after catalog fetch

### Smart Matching
- **Cross-format matching**: An ebook already read is excluded from audiobook recommendations, and vice versa
- **Title normalization**: Handles "The" prefix differences, series annotations, and common audiobook/print edition suffixes
- **Author normalization**: Matches authors even with middle initial differences (e.g., "Example Writer" vs "Example R. Writer")
- **Already-read detection**: Books in your Libby history automatically mark recommendations as "already read"

### Personal Recommendation Model
- **Local profile**: Uses reading history, already-read matches, catalog topics, saved recommendations, and existing feedback/suppression state
- **Explainable score**: Combines author affinity, topic overlap, series context, and metadata quality into a 0–100 personal-fit score
- **Ebook feedback ranking**: Reuses the local arrivals model to modestly promote books resembling saves or confirmed holds/borrows and lower books resembling repeated passes. Adjustments use half strength, are capped at eight points, and never hide books or change their metadata classification. Hover over a match badge for examples. Reading-history bonuses are not counted twice; technical rejections, conflicting feedback, sparse descriptions, and course/product examples are excluded from content learning.
- **Feedback-aware results**: Saved books strengthen positive signals, while passed, duplicate, non-English, already-read, and hidden items are excluded from recommendation views
- **Ranking controls**: Filter by match tier or likely non-read status and sort scores from high-to-low or low-to-high

### Operational notes

- API calls are paced and cached. Providers have separate request budgets and retry behavior.
- The CLI skips authors checked within seven days unless you use `--check-now` or `--force`. Browser **Check for New Books** runs immediately for enabled authors.
- Format detection uses publisher names (audiobook publishers like "Books on Tape")
- Series detection relies on Open Library metadata primarily
- Books marked as "already read" are automatically filtered from all recommendation views

</details>

## License and contributing

BookPilot uses the [MIT License](LICENSE). See [Contributing](CONTRIBUTING.md) for the project’s scope and contribution guidance, or [Troubleshooting](TROUBLESHOOTING.md) for setup help.
