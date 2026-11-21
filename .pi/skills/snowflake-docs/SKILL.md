---
name: snowflake-docs
description: Read exact Snowflake SQL documentation offline — signatures, arguments, NULL behaviour, usage notes — from the local markdown cache or the docs' own .md/llms.txt endpoints. Use when checking Snowflake function semantics, datatype rules, syntax, or error behaviour, instead of relying on memory or scraping HTML.
---

# Snowflake documentation, without a browser

`docs.snowflake.com` publishes its own markdown for every page. There is no need
to render HTML or drive a browser: the whole site is available as `.md` files,
section indexes, and one 90 MB whole-docs file.

Verified endpoints (all read during the string-function research):

| What | URL | Notes |
|---|---|---|
| One page | `https://docs.snowflake.com/en/<path>.md` | The docs' markdown source. 2–10 KB per page. Requires the `/en/` prefix: without it you get a 301. |
| Top index | `https://docs.snowflake.com/llms.txt` | ~10 KB. Lists every section index, with page counts. |
| Section index | `https://docs.snowflake.com/en/<section>/llms.txt` | `- [Title](url.md)` lines. Hierarchical: `sql-reference` (258) → `sql-reference/functions` (1368), `user-guide` (1049), `sql-reference` covers DDL/types, `sql-reference/functions` covers every function. |
| Whole docs | `https://docs.snowflake.com/llms-full.txt` | ~90 MB, 9649 pages, one frontmatter block per page (`title:`/`source:`/`section:`). |

## Use the scripts, not raw curl

They are cache-first, so repeat reads are free, and they resolve page paths
against the indexes so you do not guess URLs.

```bash
S=.pi/skills/snowflake-docs/scripts

$S/sf-index                                  # which sections exist
$S/sf-index sql-reference/functions regexp   # every regex page (1368-page index, filtered)
$S/sf-doc sql-reference/functions/rlike      # read one page (cached or downloaded)
$S/sf-doc --refresh sql-reference/functions/lpad
$S/sf-grep -i "no default escape"            # grep cached pages, attributed by page
$S/sf-grep --bulk "implicitly anchors"       # grep all 9649 pages (~0.8 s)
```

Cache layout, `$SF_DOC_CACHE` (default `~/.cache/sf-docs`):

```text
pages/en/sql-reference/functions/lpad.md   per-page markdown, path mirrors the URL
index/llms.txt                             top index
index/en/<section>/llms.txt                section indexes
bulk/llms-full.txt                         optional whole-docs file
```

`sf-import <dir>…` imports already-downloaded `.md` dumps into the cache: it
maps basename → page path using the cached indexes and skips (never guesses)
names that are unindexed or ambiguous. Populate indexes first with
`sf-index <section>`.

## Workflow for a semantics question

1. **Locate the page.** `sf-index sql-reference/functions <name>` — do not guess
   the path. Aliases usually have no page of their own: `to_varchar.md`,
   `as_varchar.md` and `as_char.md` 404, while the content lives on
   `functions/to_char.md` and `functions/as_char-varchar.md`.
2. **Read the whole page**, not just the syntax block. The behaviour that
   matters is in `## Arguments`, `## Returns` and `## Usage notes`; edge cases
   usually appear as one bullet there ("If a negative value is specified…",
   "There is no default escape character.").
3. **Quote the rule, then the marker.** When writing findings up, name the page
   and mark unstated behaviour explicitly — a page being silent is common and
   must not be smoothed over into a guess.

## Gotchas, all hit in practice

- **Do not scrape the HTML.** It is a Next.js RSC shell: a 220 KB page for
  `functions-string` carries the article text only in a client-side payload, so
  tag-stripping yields nav fragments. If a `.md` 404s, either the path is wrong
  (fix with `sf-index`) or the page is JS-only (fall back to the
  `camoufox-browser` skill).
- **The `.md` body is MDX source, not clean prose.** Expect
  `<dl>/<dt>/<dd>` argument lists, `<code className="samp">` wrappers, and
  build macros like `%clt-no-impact%` or `%sf-intelligence%`. They are noise;
  the prose around them is the content.
- **`llms-full.txt` pages are delimited by a frontmatter block, not by a bare
  `---` line.** Page bodies contain `---` horizontal rules, so splitting on the
  fence fragments pages and silently drops the fragments that no longer carry a
  `source:` line. Detect pages by `---` followed by `title:` and `source:`.
- **Per-page `.md` is a superset of the `llms-full.txt` block** (verified on
  `lpad`: identical body, plus a `Categories:` breadcrumb the bulk file omits).
  The page cache is authoritative; the 90 MB file only buys one-pass search over
  pages you have not downloaded, so it is optional (`sf-grep --download`).
- **Names are lower-case** in URLs and `.md` filenames, even when the docs render
  them upper-case (`RLIKE` → `functions/rlike`).
- **Section indexes nest.** `sql-reference/llms.txt` deliberately omits the 1368
  function pages; they live in `sql-reference/functions/llms.txt`.
- **Be polite and bounded.** `curl --max-time 60`; serial is fast enough (one page
  is a few KB). Batch several pages in one `sf-doc` call rather than looping in
  the shell.

## Why this matters in this repo

The emulator's fidelity work rests on exact Snowflake semantics, and several
documented behaviours contradict both Postgres and DataFusion (see
`docs/string-functions.md`: `SUBSTR` with a negative length returning `''`,
`REGEXP_REPLACE`'s `occurrence=0` meaning *all*, `LIKE` having no default escape
character, `LEFT`/`RIGHT` returning `''` for negative lengths). Each of those was
settled by reading the page, not by inference. Cite the page; if it is silent,
say so.
