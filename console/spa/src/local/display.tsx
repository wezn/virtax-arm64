import { useEffect, useRef, useState } from "react";
import { Download, Pause, Play } from "lucide-react";
import { displayFrame } from "./api";

export function Display({ name, offline }: { name: string; offline: boolean }) {
  const [paused, pause] = useState(false);
  const [frame, setFrame] = useState("");
  const [message, report] = useState("Connecting…");
  const canvas = useRef<HTMLCanvasElement>(null);

  useEffect(() => () => {
    if (frame) URL.revokeObjectURL(frame);
  }, [frame]);

  useEffect(() => {
    if (paused || offline) return;
    let timer: number;
    let timeout: number;
    let pending: AbortController | undefined;
    async function read() {
      if (document.visibilityState !== "visible" || pending) return;
      const request = new AbortController();
      pending = request;
      timeout = window.setTimeout(() => request.abort(), 8000);
      let image: ImageBitmap | undefined;
      let delay = 200;
      try {
        const blob = await displayFrame(name, request.signal);
        if (pending !== request) return;
        image = await createImageBitmap(blob);
        if (pending !== request || request.signal.aborted || !canvas.current) return;
        const context = canvas.current.getContext("2d");
        if (!context) throw new Error("Canvas unavailable.");
        canvas.current.width = image.width;
        canvas.current.height = image.height;
        context.drawImage(image, 0, 0);
        setFrame(URL.createObjectURL(blob));
        report("Live");
      } catch (error) {
        if (pending === request) report((error as Error).message);
        delay = 2000;
      } finally {
        image?.close();
        if (pending === request) {
          window.clearTimeout(timeout);
          if (request.signal.aborted) {
            report("Frame request timed out.");
            delay = 2000;
          }
          pending = undefined;
          timer = window.setTimeout(read, delay);
        }
      }
    }
    function stop() {
      window.clearTimeout(timer);
      window.clearTimeout(timeout);
      pending?.abort();
      pending = undefined;
    }
    function visibility() {
      stop();
      if (document.visibilityState === "visible") {
        report("Connecting…");
        void read();
      }
    }
    document.addEventListener("visibilitychange", visibility);
    visibility();
    return () => {
      document.removeEventListener("visibilitychange", visibility);
      stop();
    };
  }, [name, paused, offline]);

  const status = offline ? "Worker offline" : paused ? "Viewing paused" : message;
  return (
    <section className="pane vx-monitor">
      <div className="vx-actions">
        <button className="vx-btn" onClick={() => pause(!paused)}>
          {paused ? <Play /> : <Pause />} {paused ? "Resume view" : "Pause view"}
        </button>
        {frame && (
          <a className="vx-btn" href={frame} download={`${name}.png`}>
            <Download /> Save PNG
          </a>
        )}
      </div>
      <p className="hint" role="status">
        {frame && status !== "Live" && "Last frame · "}{status}
      </p>
      <canvas hidden={!frame} ref={canvas} role="img" aria-label={`Virtual display of ${name}`} />
    </section>
  );
}
