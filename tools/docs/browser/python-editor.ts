/** Load the editor only when a reader chooses Edit. */
import { defaultKeymap, history, historyKeymap } from "@codemirror/commands";
import { python } from "@codemirror/lang-python";
import { HighlightStyle, indentUnit, syntaxHighlighting } from "@codemirror/language";
import { EditorView, keymap } from "@codemirror/view";
import { tags } from "@lezer/highlight";

const highlighting = HighlightStyle.define([
    { tag: tags.keyword, color: "var(--md-code-hl-keyword-color)" },
    { tag: tags.comment, color: "var(--md-code-hl-comment-color)" },
    { tag: tags.string, color: "var(--md-code-hl-string-color)" },
    { tag: tags.number, color: "var(--md-code-hl-number-color)" },
    { tag: [tags.bool, tags.null], color: "var(--md-code-hl-constant-color)" },
    { tag: tags.operator, color: "var(--md-code-hl-operator-color)" },
    {
        tag: tags.function(tags.variableName),
        color: "var(--md-code-hl-function-color)",
    },
    {
        tag: tags.standard(tags.variableName),
        color: "var(--md-code-hl-name-color)",
    },
    { tag: tags.className, color: "var(--md-code-hl-function-color)" },
    {
        tag: tags.definition(tags.variableName),
        color: "var(--md-code-hl-variable-color)",
    },
    { tag: tags.propertyName, color: "var(--md-code-hl-name-color)" },
    { tag: tags.punctuation, color: "var(--md-code-hl-punctuation-color)" },
]);

export function editExample(form: HTMLFormElement, doc: string) {
    const run = () => {
        form.requestSubmit();
        return true;
    };
    return new EditorView({
        doc,
        extensions: [
            python(),
            indentUnit.of("    "),
            history(),
            keymap.of([
                { key: "Mod-Enter", run },
                { key: "Shift-Enter", run },
                ...defaultKeymap,
                ...historyKeymap,
            ]),
            syntaxHighlighting(highlighting),
            EditorView.lineWrapping,
            EditorView.contentAttributes.of({
                "aria-label": "Python code",
                "aria-keyshortcuts": "Control+Enter Meta+Enter Shift+Enter",
                autocapitalize: "off",
                spellcheck: "false",
            }),
        ],
    });
}
