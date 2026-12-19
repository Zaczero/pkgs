/** Bound both the Worker's note traffic and the page's actual polyphony. */
const voices = 4;

export type Note = { pitch: number; ms: number };

/** Drop excess notes at the source, even if a guest loops without sleeping. */
export function noteSender(send: (note: Note) => void, now = () => performance.now()) {
  const available = Array<number>(voices).fill(0);
  return (pitch: number, ms: number) => {
    const time = now();
    const voice = available.findIndex(t => t <= time);
    if (voice < 0) return;
    available[voice] = time + Math.max(50, ms);
    send({ pitch, ms });
  };
}

/** Synthesize notes until the run closes its context. */
export function startAudio(context: AudioContext, signal: AbortSignal) {
  const master = context.createGain();
  master.gain.value = 0.075;
  master.connect(context.destination);

  let active = 0;
  return (pitch: number, milliseconds: number) => {
    // Messages can bunch up after the main thread stalls.
    if (context.state !== "running" || signal.aborted || active >= voices) return;
    const now = context.currentTime, end = now + milliseconds / 1000;
    const tone = context.createOscillator();
    const envelope = context.createGain();
    tone.type = "triangle";
    tone.frequency.value = 440 * 2 ** ((pitch - 69) / 12);
    envelope.gain.setValueAtTime(0, now);
    envelope.gain.linearRampToValueAtTime(1, now + 0.005);
    envelope.gain.exponentialRampToValueAtTime(0.001, end);
    tone.connect(envelope).connect(master);
    active++;
    tone.onended = () => { active--; };
    tone.start(now);
    tone.stop(end);
  };
}
