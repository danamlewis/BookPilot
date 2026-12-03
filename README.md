# BookPilot

BookPilot has two key features. First, it helps you find ebooks and audiobooks at your public libraries. Start with one library’s recent arrivals, save a book that interests you, and check whether you can borrow it now or place a hold - all via BookPilot's interface. If you use several libraries, BookPilot can compare their copies. You still read or listen in Libby.

BookPilot runs on your computer and opens in your browser. Your reading history and preferences are stored locally. BookPilot sends searches to your chosen libraries and book metadata providers to find books and check availability. The developer can't see that you use it, how you use it, what you've read, what you've saved, or anything else.

The second feature is Importing your Libby history, which then allows BookPilot to check those authors for other books you might like from the same authors you've already read or listened to.

## Install BookPilot

Choose [step-by-step instructions for installing it yourself](#install-it-yourself) or [ask ChatGPT to help](#get-setup-help-with-chatgpt).

### Get setup help with ChatGPT

1. Install something like the [ChatGPT desktop app](https://chatgpt.com/download/) and sign in.
2. Start a new chat and select **Work** above the message box. Give it access to the folder on your computer where you want to keep BookPilot. If local computer access is unavailable, you can still ask ChatGPT to guide you through the steps below. [ChatGPT Work setup guide](https://learn.chatgpt.com/docs/get-started-with-work)
3. Paste this request and add your library’s name and city (or the URL to your catalog if you know it) so it can find the right catalog.

> Help me set up BookPilot on this computer using https://github.com/danamlewis/BookPilot. I’m new to GitHub. Please follow the README, do the local setup steps you can, and walk me through anything I need to click. Help me add my library, check its recent arrivals, and choose a book to save to To Read. Show me how to reopen BookPilot next time.

If you also want to borrow or place holds inside BookPilot, ask for help connecting the Firefox add-on. Enter your library card details on the library’s own sign-in page - this is for the library access.

### Install it yourself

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

## Where to find things

| Page | What you can do there |
| --- | --- |
| **More from My Authors** | After importing your Libby history, open **Series** for reading progress and gaps, or **Audiobooks** and **Ebooks** for recommendations. |
| **Library Arrivals** | Add a library search, check what’s new, and save interesting titles. **Library activity** shows loans and holds tracked in BookPilot. |
| **To Read** | Find books you saved from either discovery page. Check availability across your libraries or revisit books on hold or borrowed. |
| **Settings** | Choose which authors to check, exclude library tags, or manage your hold notification email. |

Use **Update Library** at the top to import your Libby history or check for books by your authors. To refresh a public library’s arrivals, use **Check now** or **Check all libraries** on **Library Arrivals**.

## Find your first book

### Add the libraries you use

1. Open **Library Arrivals → Your library searches**.
2. Enter the library’s name and its public OverDrive homepage or a public search URL. Choose a genre and either ebooks or audiobooks. If your URL already has the filters you want, choose **Use filters from URL** for the genre. Use a separate search for each format or genre you want to follow. Depending on the genre, this can be a lot of books! You may find it more useful to use a smaller option than "fiction" such as "historical fiction".
3. Choose **Add search** for each library you want to include. Then choose **Check all libraries** or use **Check now** to run a single search.

The saved searches determine which new arrivals BookPilot pulls. When you look up a particular book from **To Read**, BookPilot checks the configured library catalog beyond those arrival filters. Adding a public search doesn’t require your library credentials: the credentials are used only for directly borrowing a book or placing a hold.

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

Open **To Read → Library availability**.

1. Choose a library under **Results at**. Start with **Ready to borrow** for a book you can get now, or choose **Can place hold**, **Needs check**, **Unavailable**, or **All saved books**. You can sort by fewest holds, recently saved, author and series, title, or oldest check.
2. To check the books in the current list, choose a destination under **Check at**, then click **Check these…** to start. For example, filter to **Unavailable** at one library and check those books at another. The first batch starts immediately. Use the next **Check** button for each remaining batch of up to ten.
3. For an individual ebook or audiobook, use **Check all libraries** on its availability row. The grouped saved list offers **Check my libraries** or **Recheck my libraries** when available. Look at the library name, availability, hold count, and date of the result. A hold count is the library’s queue total.
4. Open the library link to complete the loan or hold on its site, or use the Firefox buttons described below. Use **On hold** and **Borrowed** in **To Read** to see tracked activity.

### Borrow or place holds from BookPilot

With BookPilot open in desktop Firefox, **Borrow** uses the chosen library’s available copy and **Place a hold** (shown as **Place hold** in To Read) joins that library’s wait list. Every request requires your click. BookPilot records confirmed actions. If you see **Hold requested** or **Borrow requested**, check the library account first and confirm the outcome in **Library activity** before trying again. On an arrival card, **Already on hold** records a hold you already placed.

To enable these buttons:

1. Use **desktop Firefox 140 or newer**, a regular Firefox profile, and BookPilot on port 5000.
2. Open [BookPilot Library Actions on Firefox Add-ons](https://addons.mozilla.org/firefox/addon/bookpilot-library-actions/), choose **Add to Firefox**, and review the permissions.
3. Open **BookPilot Library Actions** in the Firefox toolbar, choose **Connect library** for each library you want to use, and sign in to those libraries in the same Firefox profile. Use **Check sign-in**, then refresh BookPilot. The local **Extension setup** page shows the connection status.

The add-on uses your Firefox library sessions. BookPilot stores the action outcome locally. If a library asks you to set a hold notification email, update it at that library. **Settings → Hold notification email** can store an address locally for copying into the library’s settings. Note that the libraries tend to log you out every once in a while, so expect to have to re-add this every month or so in each library that you use. [Extension privacy and permissions](browser-extension/PRIVACY.md)

## Keep BookPilot useful

- **Refresh your authors.** Re-export your Libby Timeline and import it after new loans, then use **Check for New Books**. BookPilot reuses prior catalog checks and decisions, includes candidate works with missing publication dates, and shows you what changed.
- **Adjust what gets checked.** In **Settings → Catalog checks**, skip authors you don’t want checked again while retaining their books and history. New installations include every audience and start with no excluded library tags. Use **Settings → Excluded recommendation audiences** to choose which audiences to hide in **More from My Authors**. In **Settings → Excluded Library tags**, exclude arrivals with particular tags. Those rules apply to existing and future arrivals and preserve tracked loans and holds.
- **Tidy recommendations as you go.** Use **Hide** or **Show** for an author and the book-level actions for language, category, or duplicates. The **Likely non-reads** filter groups things like workbooks and access cards for review. See the [audience audit guide](docs/audience-detection.md) for juvenile and YA evidence.
- **Keep weekly arrival checks running.** Keep BookPilot running and your computer awake. On macOS you can stop any manually started BookPilot server and run `.venv/bin/python scripts/bookpilot_autostart_macos.py --install` to start it when you log in. Use `--status` or `--uninstall` to manage automatic startup. Logs are in `data/logs/`. Reinstall the startup service after moving the folder or replacing `.venv`.

## Optional series tools and description lookups

**Series → Reading progress** lists partially read and not-started series and supports marking books read. **Series → Reconciliation** compares visible recommendations and known reads with Hardcover’s series order to flag gaps and books you might have read before using Libby. Reconciliation runs in resumable author batches. **Ignore for now** also passes the matched unread recommendations. Restoring the series keeps those Pass decisions.

### Connect Hardcover for series data (optional)

**Build full series catalog** and **Reconciliation** require your own Hardcover API token. Basic recommendations, library searches, availability, borrowing, and holds work without it.

1. Sign in to [Hardcover’s Account API page](https://hardcover.app/account/api) and copy your token.
2. In the BookPilot folder, create or edit `.env.local` and add this line with your token.

   ```dotenv
   HARDCOVER_API_TOKEN=replace-this-with-your-own-token
   ```

3. With the project’s Python, run `scripts/test_hardcover_api.py` to verify the connection without displaying the token. On Mac or Linux, use `.venv/bin/python scripts/test_hardcover_api.py`. On Windows, use `.\.venv\Scripts\python.exe scripts\test_hardcover_api.py`.
4. Stop and restart BookPilot to load the setting. Keep `.env.local` private. Hardcover requests are read-only.

Description lookups also use Open Library and Google Books. Open Library requires no token. If you have a Google Books API key, set `GOOGLE_BOOKS_API_KEY` in your local environment and restart BookPilot. Sources are shown with accepted descriptions, and a failed lookup leaves your review decisions intact.

## Local data and updates

Your Libby import, saved books, decisions, and lookup results live in the local SQLite database at `data/bookpilot.db`. Back up that database with BookPilot stopped before replacing or moving the project. BookPilot uses public catalog and book metadata services, and the Firefox add-on contacts only the libraries you connect for account actions. Keep exports, backups, and tokens private when asking for setup help or sharing logs.

Update a Git checkout from the same project folder, reinstall dependencies if they changed, and restart BookPilot. If you installed from a ZIP, keep the old folder until you’ve backed up and moved your database and any local settings to the new installation. If you use author research, also keep your private review files in `author-review/reviews/` and cached research in `outputs/integrated-research/`. Browser-saved sort choices stay in the browser profile where you made them. Firefox manages updates to the listed add-on.

## For agents helping someone get set up

- Check the operating system, Python version, and whether BookPilot already runs on port 5000. Reuse an existing installation and its database. For a new installation, use a folder the reader can find again and follow the commands under **Install it yourself**.
- Open the local app and help the reader identify their library’s public OverDrive catalog. Add one search in their preferred format, run **Check now**, and open **Unreviewed**. Let the reader choose a title to save. Verify that it appears in **To Read**. If the search has no recent additions, try a broader genre or the other format.
- Offer the Firefox add-on when the reader wants to borrow or place holds inside BookPilot. Open the [Mozilla listing](https://addons.mozilla.org/firefox/addon/bookpilot-library-actions/), guide them through **Add to Firefox** and **Connect library**, and let them sign in themselves. Use **Check sign-in** and refresh BookPilot to verify the connection. The reader decides when to place a real hold or loan.
- Finish by giving the reader their BookPilot folder, the local browser address, and the exact command to start it next time. If they want author recommendations, help them import their Libby CSV through **Update Library** on their computer.

## Command-line reference

The browser covers routine use. For maintenance or automation, run these commands from the BookPilot folder with its Python environment active. Alternatively, replace `python` with the environment’s executable from the install steps.

```bash
python scripts/bookpilot.py status
python scripts/bookpilot.py ingest "path/to/libby-timeline.csv"
python scripts/bookpilot.py catalog --only-recent --recent-years 1 --discovery-mode search --check-now --auto-cleanup
python scripts/bookpilot.py series --format ebook
python scripts/bookpilot.py recommend ebook
python scripts/bookpilot.py --help
```

Use `catalog --force --auto-cleanup` for a full catalog recheck. Use `recommend ebook --save` to save generated results. For targeted cleanup, see `cleanup --help`, `remove-duplicates --help`, and `merge-authors --help`. Database maintenance is separate from normal browsing.

- **Audit recommendations.** Run `python scripts/analyze_personal_fit.py --author "Marin Vale" --limit 50` for a sample author, or pass `--csv data/personal-fit-audit.csv` to export scores and explanations. Run `python scripts/evaluate_ebook_feedback.py --output outputs/ebook-feedback-evaluation.json` for a held-out evaluation using cached metadata.
- **Review possible prior reads.** Run `python scripts/review_prior_series_reads.py` to produce a review CSV without marking books read. Use `--help` for author, threshold, and output options.
- **Repair historical series decisions.** Run `python scripts/backfill_ignored_series_passes.py` to preview matches for series ignored in earlier versions. Add `--apply` to record the matched passes after review.

See [Troubleshooting](TROUBLESHOOTING.md) and [Contributing](CONTRIBUTING.md) for more. BookPilot is available under the [MIT License](LICENSE).
