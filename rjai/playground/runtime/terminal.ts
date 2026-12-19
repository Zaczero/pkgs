/** Small, non-wrapping text screen for the playground. One cell per code point.
 * Interpret controls in the Worker, never send a DOM operation per guest write. */
export type Run = { text: string; color: number };
export class ScreenFull extends Error {}

export class Terminal {
  private rows: Run[][] = [[]];
  private x = 0;
  private y = 0;
  private size = 0;
  private color = 0;
  private escape = "";

  private reserve() {
    if (this.size === 65536) throw new ScreenFull();
    this.size++;
  }

  write(text: string, stderr = false) {
    for (const char of text) {
      if (char === "\x1b") this.escape = char;
      else if (this.escape) {
        if (this.escape === "\x1b" ? char === "[" : this.escape.length < 24 && /[0-9;?]/.test(char)) {
          this.escape += char;
          continue;
        }
        if (this.escape === "\x1b[2" && char === "J") {
          this.rows = [[]];
          this.size = this.y = this.x = 0;
        } else if (this.escape === "\x1b[" && char === "H") {
          this.y = this.x = 0;
        } else if (char === "m") {
          for (const code of this.escape.slice(2).split(";").map(Number)) {
            if (code === 0 || code === 39) this.color = 0;
            if (code >= 30 && code <= 37) this.color = code;
          }
        }
        this.escape = "";
      } else if (char === "\r") this.x = 0;
      else if (char === "\n") {
        if (this.y + 1 === this.rows.length) {
          this.reserve();
          this.rows.push([]);
        }
        this.y++;
        this.x = 0;
      } else {
        const row = this.rows[this.y];
        if (this.x === row.length) this.reserve();
        row[this.x++] = { text: char, color: this.color || (stderr ? -1 : 0) };
      }
    }
  }

  snapshot(): Run[] {
    const runs: Run[] = [];
    for (const [i, row] of this.rows.entries()) {
      if (i) runs.at(-1)!.text += "\n";
      if (!runs.length && !row.length) runs.push({ text: "", color: 0 });
      for (const { text, color } of row) {
        const last = runs.at(-1);
        // Bound DOM work even for a guest changing style on every character.
        if (last && (runs.length >= 512 || last.color === color)) last.text += text;
        else runs.push({ text, color });
      }
    }
    return runs;
  }
}
