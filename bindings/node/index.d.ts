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

export type IndexType = 'text' | 'numeric' | 'boolean' | 'timestamptz';

export interface Index {
  name: string;
  fields: { key: string; type: IndexType }[];
  conditions: { key: string; operator: string; value: string }[];
  any: boolean;
  state: 'building' | 'ready';
}

export interface Store {
  /** Creates the boundary if it is missing and waits until it is usable. */
  ensureBoundary(
    name: string,
    options?: {
      description?: string;
      /** The PostgreSQL schema for a new boundary. Defaults to one named after the boundary. */
      schema?: string;
    },
  ): Promise<void>;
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
  /** Returns once the index is built. Repeating a definition does nothing. */
  createIndex(request: {
    boundary: string;
    name: string;
    fields: { key: string; type?: IndexType }[];
    /** Indexes only the events that match. `ne` is not supported. */
    where?: Criterion;
    /** Index events that meet any condition in `where`, not all of them. */
    any?: boolean;
  }): Promise<void>;
  dropIndex(request: { boundary: string; name: string }): Promise<void>;
  listIndexes(request: { boundary: string }): Promise<Index[]>;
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

export interface PostgresOptions {
  host?: string;
  port?: number;
  database?: string;
  user?: string;
  password?: string;
  adminSchema?: string;
  sslMode?: string;
}

export interface OpenOptions {
  /** Holds the SQLite files and the state of embedded NATS. Optional with both `postgres` and `natsUrl`. */
  dir?: string;
  /** Uses PostgreSQL. What is left out comes from the `ORISUN_PG_` environment variables. */
  postgres?: PostgresOptions;
  /** A NATS server with JetStream. Processes that share a database should share one. */
  natsUrl?: string;
  logLevel?: 'debug' | 'info' | 'warn' | 'error';
}

export function open(options: OpenOptions): Promise<Store>;

export const BEGINNING: Position;
export const NOT_EXISTS: Position;
