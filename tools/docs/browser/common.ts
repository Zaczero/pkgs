/** Page behavior shared by every documentation site, paired with `common.css`. */
const search = document.querySelector<HTMLInputElement>("#__search");
search?.addEventListener("change", () => {
    if (search.checked) return;

    // Enter clicks the best result without moving focus out of the query.
    // Otherwise the next search shortcut types into the hidden input.
    const active = document.activeElement;
    if (active instanceof HTMLElement && active.closest("[data-md-component=search]"))
        active.blur();

    // common.css keeps the real scroll position. Material's delayed unlock
    // must not restore its saved offset over a newly selected result.
    if (
        document.body.hasAttribute("data-md-scrolllock") &&
        CSS.supports("selector(:has(body))")
    )
        document.body.style.top = "";
});
