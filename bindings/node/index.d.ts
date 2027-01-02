export interface Position {
  commit: number;
  prepare: number;
}

export type Value = string | number | boolean;
export type Operator = 'eq' | 'ne' | 'gt' | 'gte' | 'lt' | 'lte';

/** Matches events whose data meets every condition. */
export type Criterion = Record<string, Value | Partial<Record<Operator, Value>>>;

export interface NewEvent {
  type: string;
  data?: object;
  metadata?: object;
}

export interface Event {
  type: string;
  data: any;
  metadata: any;
  position: Position;
  writeId: string;
  createdAt: Date;
}

export interface Store {
  /** Creates the boundary if it is missing and waits until it is usable. */
  ensureBoundary(name: string, options?: { description?: string }): Promise<void>;
  /** Rejects with code `ALREADY_EXISTS` if an observation is stale. */
  append(request: {
    boundary: string;
    events: NewEvent[];
    consistency?: { criteria: Criterion[]; position: Position }[];
  }): Promise<Position>;
  /** `from` is inclusive. */
  read(request: {
    boundary: string;
    criteria?: Criterion[];
    from?: Position;
    count?: number;
    descending?: boolean;
  }): Promise<Event[]>;
  latest(request: { boundary: string; criteria: Criterion[] }): Promise<{ events: (Event | null)[]; position: Position }>;
  subscribe(request: {
    boundary: string;
    name: string;
    after?: Position;
    criteria?: Criterion[];
  }): AsyncGenerator<Event, void, void>;
  close(): Promise<void>;
}

export class OrisunError extends Error {
  code: string;
}

export function open(options: { dir: string; logLevel?: string }): Promise<Store>;

export const BEGINNING: Position;
export const NOT_EXISTS: Position;
