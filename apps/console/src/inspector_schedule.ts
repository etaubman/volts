import type { WireMessage } from "@volts/client";

export type InspectorRenderer = (msg: WireMessage) => void;

/**
 * Coalesce automatic inspector paints to one render per animation frame while
 * explicit selections render immediately and cancel pending auto work.
 */
export class InspectorAutoRender {
  private pending: WireMessage | null = null;
  private generation = 0;
  private scheduled = false;

  constructor(
    private readonly render: InspectorRenderer,
    private readonly isPanelVisible: () => boolean,
  ) {}

  clear(): void {
    this.pending = null;
  }

  noteAuto(msg: WireMessage): void {
    this.pending = msg;
    if (this.scheduled) {
      return;
    }
    this.scheduled = true;
    requestAnimationFrame(() => {
      this.scheduled = false;
      const msg = this.pending;
      this.pending = null;
      if (!msg || !this.isPanelVisible()) {
        return;
      }
      this.render(msg);
    });
  }

  renderExplicit(msg: WireMessage): void {
    this.generation += 1;
    this.pending = null;
    this.scheduled = false;
    this.render(msg);
  }

  /** Re-render after theme or visibility changes when a frame is already selected. */
  renderIfVisible(msg: WireMessage): void {
    if (!this.isPanelVisible()) {
      return;
    }
    this.render(msg);
  }
}