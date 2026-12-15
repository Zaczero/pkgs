import { rename, rm, unlink } from "node:fs/promises";
import { basename, dirname, join, posix } from "node:path";

/** Content key for immutable asset filenames. Hash the bytes after rewriting. */
export function assetHash(content: string | ArrayBuffer | Uint8Array): string {
    return Bun.SHA256.hash(content, "hex").slice(0, 16);
}

export async function finalizeAssets(
    site: string,
    siteURL: string,
    mapping: Record<string, string>,
    stylesheets: string[],
    fontFamilies: string[],
) {
    // Material treats every alternate representation as a language site.
    // Markdown alternates have no sitemap; only hreflang links belong here.
    for await (const path of new Bun.Glob("assets/javascripts/bundle*.js").scan({
        cwd: site,
    })) {
        const file = Bun.file(join(site, path));
        const source = await file.text();
        const patched = source
            .replaceAll('"link[rel=alternate]"', '"link[rel=alternate][hreflang]"')
            .replace(/\n\/\/# sourceMappingURL=\S+\s*$/, "\n");
        if (patched === source) continue;
        const target = join(dirname(path), `bundle.${assetHash(patched)}.min.js`);
        await Bun.write(join(site, target), patched);
        mapping[path] = target;
        await unlink(join(site, path));
        await rm(join(site, `${path}.map`), { force: true });
    }
    for await (const path of new Bun.Glob("assets/**/*").scan({ cwd: site })) {
        if (
            path.startsWith("assets/shared/") ||
            path.startsWith("assets/python/") ||
            !/\.(svg|ico|png|jpg|webp|avif|js|css)$/.test(path) ||
            /\.[0-9a-f]{6,64}(?:\.min)?\./.test(basename(path))
        )
            continue;
        const bytes = await Bun.file(join(site, path)).arrayBuffer();
        const target = path.replace(/(\.[^.]+)$/, `.${assetHash(bytes)}$1`);
        mapping[path] = target;
        await rename(join(site, path), join(site, target));
    }
    for (const path of stylesheets) {
        if (await Bun.file(join(site, path)).exists()) await unlink(join(site, path));
    }

    const canonical = new URL(siteURL);
    function localPath(value: string, page: string) {
        const url = new URL(value, new URL(page, canonical));
        if (
            url.origin !== canonical.origin ||
            !url.pathname.startsWith(canonical.pathname)
        )
            return;
        return decodeURIComponent(url.pathname.slice(canonical.pathname.length));
    }
    function rewrite(value: string, page: string) {
        const path = localPath(value, page);
        if (!path || !mapping[path]) return value;
        const url = new URL(value, new URL(page, canonical));
        const target = canonical.pathname + mapping[path];
        if (/^(?:https?:)?\/\//.test(value))
            return `${url.origin}${target}${url.search}${url.hash}`;
        return (
            (value.startsWith("/")
                ? target
                : posix.relative(dirname(page), mapping[path])) +
            url.search +
            url.hash
        );
    }

    // Both placements and both themes share these few bytes. An eager request
    // competes with the first paint, a lazy one leaves a hole in the header.
    const marks = new Map<string, string>();
    for await (const page of new Bun.Glob("**/*.html").scan({ cwd: site })) {
        const html = new HTMLRewriter()
            .on("*", {
                async element(element) {
                    if (element.tagName === "meta") {
                        const key =
                            element.getAttribute("property") ??
                            element.getAttribute("name") ??
                            "";
                        const content = element.getAttribute("content");
                        if (
                            content &&
                            (key === "og:image" || key === "twitter:image")
                        ) {
                            const changed = rewrite(content, page);
                            element.setAttribute("content", changed);
                            const path = localPath(changed, page);
                            if (path && !(await Bun.file(join(site, path)).exists())) {
                                throw new Error(`${page}: missing asset ${path}`);
                            }
                        }
                    }
                    for (const attribute of ["href", "src", "poster"]) {
                        const value = element.getAttribute(attribute);
                        if (!value) continue;
                        const changed = rewrite(value, page);
                        const isAsset =
                            attribute !== "href" ||
                            (element.tagName === "link" &&
                                /\b(stylesheet|icon|apple-touch-icon)\b/.test(
                                    element.getAttribute("rel") ?? "",
                                ));
                        const path = isAsset ? localPath(changed, page) : undefined;
                        if (path && path === mapping["assets/shared/fonts.css"]) {
                            // Start decoding the embedded faces before layout. Without
                            // this hint even a cached stylesheet can paint fallback first.
                            const font = JSON.stringify(
                                `1em ${fontFamilies.join(",")}`,
                            );
                            element.after(
                                `<script>document.fonts.load(${font}).catch(()=>{})</script>`,
                                { html: true },
                            );
                        }
                        if (path && !(await Bun.file(join(site, path)).exists())) {
                            throw new Error(`${page}: missing asset ${path}`);
                        }
                        if (
                            path &&
                            element.tagName === "img" &&
                            /\b(?:logo--on-(?:light|dark)|hero-wordmark)\b/.test(
                                element.getAttribute("class") ?? "",
                            )
                        ) {
                            let mark = marks.get(path);
                            if (!mark) {
                                const file = Bun.file(join(site, path));
                                if (!path.endsWith(".svg") || file.size > 1024)
                                    throw new Error(
                                        `Use a small SVG (≤1 KiB) for the header mark: ${path}`,
                                    );
                                mark = `data:image/svg+xml;base64,${Buffer.from(await file.arrayBuffer()).toString("base64")}`;
                                marks.set(path, mark);
                            }
                            element.setAttribute(
                                attribute,
                                mark + new URL(changed, canonical).hash,
                            );
                            continue;
                        }
                        // Keep script order without blocking the HTML parser.
                        if (path && element.tagName === "script")
                            element.setAttribute("defer", "");
                        element.setAttribute(attribute, changed);
                    }
                    const srcset = element.getAttribute("srcset");
                    if (srcset) {
                        let result = "";
                        let offset = 0;
                        while (offset < srcset.length) {
                            const leading = /^[\s,]*/.exec(srcset.slice(offset))![0];
                            result += leading;
                            offset += leading.length;
                            const token = /^\S+/.exec(srcset.slice(offset))?.[0];
                            if (!token) break;
                            const url = token.replace(/,+$/, "");
                            const changed = rewrite(url, page);
                            const path = localPath(changed, page);
                            if (path && !(await Bun.file(join(site, path)).exists())) {
                                throw new Error(`${page}: missing asset ${path}`);
                            }
                            result += changed + token.slice(url.length);
                            offset += token.length;
                            if (token.length !== url.length) continue;
                            const descriptor = /^[^,]*/.exec(srcset.slice(offset))![0];
                            result += descriptor;
                            offset += descriptor.length;
                        }
                        element.setAttribute("srcset", result);
                    }
                },
            })
            .transform(new Response(Bun.file(join(site, page))));
        let text = await html.text();
        for (const [original, target] of Object.entries(mapping)) {
            const fromUrl = `${canonical.origin}${canonical.pathname}${original}`;
            const toUrl = `${canonical.origin}${canonical.pathname}${target}`;
            if (text.includes(fromUrl)) {
                text = text.replaceAll(fromUrl, toUrl);
            }
        }
        await Bun.write(join(site, page), text);
    }
    for await (const page of new Bun.Glob("**/*.md").scan({ cwd: site })) {
        const path = join(site, page);
        const text = await Bun.file(path).text();
        await Bun.write(
            path,
            text.replace(/(?<=\]\()([^\s)]+)/g, (url) => rewrite(url, page)),
        );
    }
}
