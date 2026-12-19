import { expect, test } from "bun:test";
import { noteSender, type Note } from "./audio.ts";

test("chords share four voices and a tight loop cannot flood the page", () => {
  let time = 0;
  const notes: Note[] = [];
  const play = noteSender(note => notes.push(note), () => time);
  for (const pitch of [45, 52, 60]) play(pitch, 180);
  play(72, 20);
  for (time = 0; time < 100; time++) play(76, 20);
  expect(notes.map(note => note.pitch)).toEqual([45, 52, 60, 72, 76]);
  time = 180;
  play(43, 120);
  expect(notes.at(-1)).toEqual({ pitch: 43, ms: 120 });
});
