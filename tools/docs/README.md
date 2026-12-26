# Preview or publish a package documentation site

From the package directory containing `properdocs.yml`, use `docs-serve` to
preview in the project development shell, `docs-build` for a strict build, and
`docs-deploy --dry-run` to run the publication checks without uploading.
[Gometry](../../gometry/tools/docs/README.md) and
[h2corn](../../h2corn/tools/docs/README.md) have additional checks for their
reference pages and benchmark figures.

The preview installs the locked Bun dependencies and checks TypeScript on its
first build, then re-bundles assets on each reload. Restart the preview if you
want to repeat those checks after changing JavaScript dependencies or
TypeScript inputs. `docs-build` always runs both checks.

## Markdown exports

The exporter uses the same rendered content as the HTML site. `llms.txt` points
at each page's Markdown copy. Pages over 40,000 characters are split at existing
headings; the overview keeps the introduction and links to the sections by
name. An indivisible section can go over that target, but the build rejects an
export above 46,000 characters. Break up an oversized section at its source,
without splitting a code example or inventing a separate Markdown guide.

Ordinary headings identify their sections by slug. When that slug differs from
the original section ID (as for fully qualified API names), the Markdown also
contains an explicit anchor. These links jump in renderers that allow HTML
anchors; the “Web page” URL leads to the full HTML article. Internal links are
checked against the file containing the section.

## Review the public documentation

Use this review for package READMEs and the sites built by `docs-build`. Package
runbooks own their domain-specific checks.

- Start at the README or home page. Follow installation through one observable
  result with the released package, and on to its reference and support. Keep a
  small package's guide small. Each page should answer one reader's question in
  its opening, name its prerequisites, and have one intentional navigation or
  direct-search entry, under the same name readers see on the page. Keep deep
  links unless deliberately retiring or redirecting them. Keep contributor setup,
  development journals, version stamps and internal review
  material out of these surfaces. Describe the current release, not a matrix of
  historical releases. For release history, register `../tools/docs/changelog.py`
  in `hooks` and `Changelog: about/changelog.md` under About. Edit only the root
  `CHANGELOG.md`; local Git tags supply commit links and commit dates.
  Runtime and platform restrictions still belong on the page.
  Keep the product's distinctive language; an installation or reference page
  should still answer the question that brought the reader there.
- Generate reference entries from the exports, signatures and schemas being
  shipped. Link to them instead of restating unchecked defaults. At each entry
  explain applicable units, inputs, results, side effects, errors, limits and
  dependencies. Give each public symbol and option a canonical, searchable
  entry. For configuration include all input forms, precedence and operational
  consequences. Execute complete examples as shown. For code that builds on
  earlier steps, tell readers what to reuse in the preceding sentence. Explain
  what to replace or which output varies there too. Keep useful filenames;
  keep validation markers out of captions, copied code and Markdown exports.
  Warn at the operation that can lose data or
  incur substantial work. A breaking change updates all affected pages; the
  commit records the upgrade action, not the current reference.
- Check a performance claim against the equivalent workload, comparator,
  environment, metric, sampling and uncertainty. Publish the compact results
  used to generate the figure and the conditions readers need to interpret them,
  not raw runs, receipts or measured binaries. Keep the harness and instructions
  for rerunning it in the repository, not on the site. Do not turn a partial run
  into a headline. Likewise, name
  the interfaces, platforms and known differences behind a compatibility claim,
  and the trust boundary and residual assumptions behind a security claim.
- Review the **rendered** page: give informative figures a text alternative and a
  nearby conclusion or data table; do not rely on color or decorative images to
  explain a result. Check heading order, link labels, keyboard access, visible
  focus, contrast and reflow at 320 CSS pixels against WCAG 2.2 AA. Passing a
  markup check is not an accessibility review. Verify the README, examples,
  figures, navigation, search and generated API against the same release as the
  site; a figure or example is a release artifact too. A failed applicable check
  blocks publication. Extend an existing gate for a reader-visible defect
  rather than testing authoring conventions.
- Watch a cold load with a slow connection and CPU, then revisit the page with
  a warm cache. Compare the first visible frame with the settled page on a phone
  and desktop, in both color schemes. Text, marks, code and results should not
  move or change appearance as scripts and fonts arrive. Check **Rendered Fonts**
  in Chromium DevTools for the heading (Inter) and a code sample (JetBrains Mono)
  on both visits. A font can finish downloading without replacing the fallback,
  even with zero layout shift. When updating Material, pause the
  HTML response after the theme switch and again after the search form. Both
  controls should stay in place as the header fills in, including on either
  side of the search and drawer breakpoints. Check the package repository link
  in the header and drawer with external requests allowed. It should stay put
  without querying GitHub for a release or counters for the whole monorepo.
  Check that a nested page advertises its Markdown alternate without requesting
  a sitemap beside it. Remove the selector workaround in `browser/assets.ts`
  when Material limits alternate sitemap lookups to language links.
  On desktop, pause a reference page just before the article. “On this page”
  should already be on the right, not where the article will appear.
- Open a deep link into a long reference. Pause the HTML just after the linked
  heading and again a few sections later, before the theme scripts run. The
  first pause should not jump to the preceding section. At the second, the
  heading should already be below the sticky header, with the page title in
  place. Check that selecting text during the first pause prevents an early
  scripted jump. The browser still owns final fragment navigation and focus.
- Select a search hit, scroll past it and use Back and Forward. Verify the
  heading, address and reading position together. Check that the page is
  still readable without JavaScript.

Use ordinary links across pages. Swapping the article under the previous
document loses edits on Back and can restore the next page's scroll position
against the wrong content. Keep those checks when updating the theme, including
search links that change the query on the current page.

A dry run does not authorize an upload. For an authorized publication, deploy
the intended release checkout and check the public reference against the build.
