interface KeyWrites {
  calls: number;
  written: number;
  readonly undecided: Set<WriteCall>;
  readonly sentTo: Map<string, number>;
}

export type Admission = () => boolean;

export interface BatchLeg {
  overtaken(key: Uint8Array): boolean;
  admits(keys: readonly Uint8Array[]): Admission;
}

export interface SortedFollowUp {
  readonly ready: number[];
  readonly blocked: number[];
  readonly settled: Promise<void> | undefined;
}

export class NotAdmittedError extends Error {
  constructor() {
    super("nanocached: a later write to the key came first");
    this.name = "NotAdmittedError";
  }
}

export class WriteCall {
  primary: string | undefined;
  mayHaveWritten = false;
  readonly began: number;
  settledAt: number | undefined;
  private holders = 1;
  private settledWait: Promise<void> | undefined;
  private resolveSettled: (() => void) | undefined;

  constructor(
    readonly order?: WriteOrder,
    private readonly ids: readonly string[] = [],
    readonly writes = false,
  ) {
    this.began = order?.enter(this, ids, writes) ?? 0;
  }

  get settled(): Promise<void> {
    if (this.settledAt !== undefined) return Promise.resolve();
    return (this.settledWait ??= new Promise((resolve) => {
      this.resolveSettled = resolve;
    }));
  }

  settle(wrote: boolean | ((index: number) => boolean)): void {
    if (this.order === undefined || this.settledAt !== undefined) return;
    this.settledAt = this.order.now;
    if (this.writes) this.order.decide(this, this.ids, typeof wrote === "boolean" ? () => wrote : wrote);
    this.resolveSettled?.();
  }

  reached(node: string): void {
    this.order?.markSent(this, node, this.ids);
  }

  legTo(node: string): Admission | undefined {
    const { order } = this;
    return order && (() => order.sending(this, node, this.ids));
  }

  batchLegTo(node: string, namespace: Uint8Array): BatchLeg | undefined {
    return this.order?.batchLeg(this, node, namespace);
  }

  retain(): void {
    this.holders++;
  }

  release(): void {
    this.holders--;
    if (this.holders === 0) this.order?.forget(this.ids);
  }
}

function latin1(bytes: Uint8Array): string {
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString("latin1");
}

function scopeOf(namespace: Uint8Array): string {
  return `${namespace.length}:${latin1(namespace)}`;
}

export class WriteOrder {
  private last = 0;
  private readonly keys = new Map<string, KeyWrites>();

  get size(): number {
    return this.keys.size;
  }

  get now(): number {
    return this.last;
  }

  begin(namespace: Uint8Array, keys: readonly Uint8Array[], writes: boolean): WriteCall {
    const scope = scopeOf(namespace);
    return new WriteCall(
      this,
      keys.map((key) => scope + latin1(key)),
      writes,
    );
  }

  beginClear(namespace: Uint8Array | undefined): WriteCall {
    const scope = namespace === undefined ? "" : scopeOf(namespace);
    return new WriteCall(
      this,
      [...this.keys.keys()].filter((id) => id.startsWith(scope)),
      true,
    );
  }

  enter(call: WriteCall, ids: readonly string[], writes: boolean): number {
    for (const id of ids) {
      let entry = this.keys.get(id);
      if (entry === undefined) {
        entry = { calls: 0, written: 0, undecided: new Set(), sentTo: new Map() };
        this.keys.set(id, entry);
      }
      entry.calls++;
      if (writes) entry.undecided.add(call);
    }
    return ++this.last;
  }

  decide(call: WriteCall, ids: readonly string[], wrote: (index: number) => boolean): void {
    ids.forEach((id, index) => {
      const entry = this.keys.get(id)!;
      entry.undecided.delete(call);
      if (wrote(index)) entry.written = Math.max(entry.written, call.began);
    });
  }

  batchLeg(call: WriteCall, node: string, namespace: Uint8Array): BatchLeg {
    const scope = scopeOf(namespace);
    return {
      overtaken: (key) => this.overtaken(call, node, scope + latin1(key)),
      admits: (keys) => {
        const ids = keys.map((key) => scope + latin1(key));
        return () => this.sending(call, node, ids);
      },
    };
  }

  sending(call: WriteCall, node: string, ids: readonly string[]): boolean {
    if (ids.some((id) => this.overtaken(call, node, id))) return false;
    this.markSent(call, node, ids);
    return true;
  }

  private overtaken(call: WriteCall, node: string, id: string): boolean {
    return call.settledAt !== undefined && (this.keys.get(id)!.sentTo.get(node) ?? 0) > call.settledAt;
  }

  markSent(call: WriteCall, node: string, ids: readonly string[]): void {
    if (!call.writes) return;
    for (const id of ids) {
      const { sentTo } = this.keys.get(id)!;
      sentTo.set(node, Math.max(sentTo.get(node) ?? 0, call.began));
    }
  }

  sortFollowUp(
    call: WriteCall,
    namespace: Uint8Array,
    keys: readonly Uint8Array[],
    remaining: readonly number[],
  ): SortedFollowUp {
    const scope = scopeOf(namespace);
    const ready: number[] = [];
    const blocked: number[] = [];
    let settled: Promise<void> | undefined;
    for (const index of remaining) {
      const later = this.later(call, scope + latin1(keys[index]));
      if (later === "written") continue;
      if (later === undefined) {
        ready.push(index);
      } else {
        blocked.push(index);
        settled ??= later.settled;
      }
    }
    return { ready, blocked, settled };
  }

  admits(call: WriteCall, node: string, namespace: Uint8Array, keys: readonly Uint8Array[]): Admission {
    const scope = scopeOf(namespace);
    const ids = keys.map((key) => scope + latin1(key));
    return () => {
      if (ids.some((id) => this.later(call, id) !== undefined)) return false;
      this.markSent(call, node, ids);
      return true;
    };
  }

  forget(ids: readonly string[]): void {
    for (const id of ids) {
      const entry = this.keys.get(id)!;
      if (--entry.calls === 0) this.keys.delete(id);
    }
  }

  private later(call: WriteCall, id: string): "written" | WriteCall | undefined {
    const entry = this.keys.get(id)!;
    const since = call.settledAt ?? this.last;
    if (entry.written > since) return "written";
    for (const other of entry.undecided) if (other.began > since) return other;
    return undefined;
  }
}
