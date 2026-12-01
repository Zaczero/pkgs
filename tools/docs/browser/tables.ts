/**
 * Stack a table whose columns do not fit the text column.
 *
 * A table wider than its column would otherwise scroll sideways and hide columns without
 * a visible cue. When a table's natural width overflows, each row becomes a block titled
 * by its first cell, with every other value shown under its column header (`common.css`).
 * The check runs per table and again whenever the text column changes width, so a table
 * that fits keeps its ordinary layout. Explicit ARIA table roles keep row and column
 * relationships available to assistive technology after the display change.
 */

const TABLES = ".md-typeset__scrollwrap > .md-typeset__table > table:not([class])";

/** Copy each column header onto its cells; return false for a table that cannot stack. */
function prepare(table: HTMLTableElement): boolean {
    if (table.dataset.stackable !== undefined) return table.dataset.stackable === "true";
    const header = table.tHead?.rows[0];
    const names = header ? [...header.cells].map((cell) => cell.textContent?.trim() ?? "") : [];
    const rows = [...table.tBodies].flatMap((body) => [...body.rows]);
    // Spanning cells have no single header to show beside their value.
    const stackable =
        names.length > 1 &&
        rows.length > 0 &&
        [...table.rows].every(
            (row) =>
                row.cells.length === names.length &&
                [...row.cells].every((cell) => cell.colSpan === 1 && cell.rowSpan === 1),
        );
    table.dataset.stackable = String(stackable);
    if (!stackable) return false;
    table.setAttribute("role", "table");
    for (const group of [table.tHead, ...table.tBodies]) group?.setAttribute("role", "rowgroup");
    header!.setAttribute("role", "row");
    for (const cell of header!.cells) cell.setAttribute("role", "columnheader");
    for (const row of rows) {
        row.setAttribute("role", "row");
        [...row.cells].forEach((cell, index) => {
            cell.setAttribute("role", cell.tagName === "TH" ? "rowheader" : "cell");
            if (names[index]) cell.dataset.label = names[index];
        });
    }
    return true;
}

function fit(table: HTMLTableElement): void {
    const wrapper = table.closest<HTMLElement>(".md-typeset__scrollwrap");
    if (!wrapper || !prepare(table)) return;
    // Measure the ordinary layout; both writes happen before the next paint.
    delete table.dataset.stacked;
    if (wrapper.scrollWidth > wrapper.clientWidth + 1) table.dataset.stacked = "";
}

function layout(): void {
    for (const table of document.querySelectorAll<HTMLTableElement>(TABLES)) fit(table);
}

let observed: Element | null = null;
let width = -1;
const observer = new ResizeObserver(([entry]) => {
    const current = Math.round(entry.contentRect.width);
    if (current === width) return;
    width = current;
    layout();
});

function enhance(): void {
    const content = document.querySelector(".md-content__inner");
    if (content !== observed) {
        if (observed) observer.unobserve(observed);
        observed = content;
        width = -1;
        if (content) observer.observe(content);
    }
    layout();
}

enhance();
document.addEventListener("DOMContentLoaded", enhance);
// Web fonts change column widths after the first layout.
void document.fonts.ready.then(layout);

if (typeof document$ !== "undefined") {
    document$.subscribe(enhance);
}
