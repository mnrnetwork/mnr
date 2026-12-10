import type { WalletTransfer } from "./types.ts";

/**
 * View-only monero-wallet-rpc adapter (plan §5). The wallet holds only
 * view keys — the spend key is offline on the billing box — so it can only
 * ever see incoming transfers to its own subaddresses.
 */
export interface WalletAdapter {
  /** Create a fresh subaddress; returns its address and minor index. */
  createSubaddress(label: string): Promise<{ address: string; index: number }>;
  /** Incoming transfers (confirmed and pool) for one subaddress index. */
  getTransfers(subaddrIndex: number): Promise<WalletTransfer[]>;
  close(): Promise<void>;
}

/** JSON-RPC error shape from monero-wallet-rpc. */
export class WalletRpcError extends Error {
  readonly code?: number;
  constructor(message: string, code?: number) {
    super(message);
    this.name = "WalletRpcError";
    this.code = code;
  }
}

interface RpcEnvelope {
  jsonrpc?: string;
  id?: string;
  result?: unknown;
  error?: { code: number; message: string };
}

/** Real adapter over HTTP JSON-RPC (monero-wallet-rpc, --wallet-file of a
 *  view-only wallet). Transport is injectable so tests never need a wallet. */
export class HttpWalletRpc implements WalletAdapter {
  private nextId = 1;
  private readonly url: string;
  private readonly username: string;
  private readonly password: string;
  private readonly fetchImpl: typeof fetch;

  constructor(
    url: string,
    username: string,
    password: string,
    fetchImpl: typeof fetch = globalThis.fetch,
  ) {
    this.url = url;
    this.username = username;
    this.password = password;
    this.fetchImpl = fetchImpl;
  }

  private async call(method: string, params: Record<string, unknown>): Promise<unknown> {
    const body = {
      jsonrpc: "2.0",
      id: String(this.nextId++),
      method,
      params,
    };
    let res: Response;
    try {
      res = await this.fetchImpl(this.url, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Authorization: "Basic " + Buffer.from(`${this.username}:${this.password}`).toString("base64"),
        },
        body: JSON.stringify(body),
      });
    } catch (err) {
      throw new WalletRpcError(`wallet-rpc transport error: ${String(err)}`);
    }
    if (!res.ok) {
      throw new WalletRpcError(`wallet-rpc HTTP ${res.status}`);
    }
    const env = (await res.json()) as RpcEnvelope;
    if (env.error) {
      throw new WalletRpcError(env.error.message, env.error.code);
    }
    return env.result;
  }

  async createSubaddress(label: string): Promise<{ address: string; index: number }> {
    const result = (await this.call("create_address", {
      account_index: 0,
      label,
    })) as { address: string; address_index: number };
    if (!result || typeof result.address !== "string") {
      throw new WalletRpcError("create_address returned no address");
    }
    return { address: result.address, index: result.address_index };
  }

  async getTransfers(subaddrIndex: number): Promise<WalletTransfer[]> {
    const result = (await this.call("get_transfers", {
      in: true,
      pool: true,
      account_index: 0,
      subaddr_indices: [subaddrIndex],
      amount_threshold: 0,
    })) as Record<string, unknown>;
    const out: WalletTransfer[] = [];
    const push = (list: unknown, inPool: boolean) => {
      if (!Array.isArray(list)) return;
      for (const t of list) {
        const item = t as Record<string, unknown>;
        const minor =
          (item.subaddr_index as Record<string, unknown> | undefined)?.minor ??
          (item.subaddr_index as unknown);
        if (Number(minor) !== subaddrIndex) continue;
        const amount = item.amount;
        if (typeof amount !== "string" && typeof amount !== "number") continue;
        out.push({
          amountAtomic: BigInt(String(amount)),
          confirmations: Number(item.confirmations ?? 0),
          timestamp: Number(item.timestamp ?? 0),
          subaddrIndex,
          inPool,
          txid: typeof item.txid === "string" ? item.txid : undefined,
        });
      }
    };
    push(result["in"], false);
    push(result["pool"], true);
    return out;
  }

  async close(): Promise<void> {
    await this.call("close_wallet", {}).catch(() => undefined);
  }
}

/** In-memory adapter for tests and local fixtures: scripted subaddresses
 *  and transfers, with failure injection (never mark paid on error). */
export class MockWalletRpc implements WalletAdapter {
  private nextIndex = 0;
  private nextByte = 0;
  /** transfers keyed by subaddr index. */
  readonly transfers = new Map<number, WalletTransfer[]>();
  /** When set, every call throws this (wallet unreachable simulation). */
  failWith: Error | null = null;
  /** Call counters, for assertions. */
  createCalls = 0;
  transferCalls = 0;

  /** Schedule an incoming transfer to subaddress `index`. */
  addTransfer(
    index: number,
    amountAtomic: bigint,
    confirmations: number,
    opts: { timestamp?: number; inPool?: boolean; txid?: string } = {},
  ): void {
    const list = this.transfers.get(index) ?? [];
    list.push({
      amountAtomic,
      confirmations,
      timestamp: opts.timestamp ?? Math.floor(Date.now() / 1000),
      subaddrIndex: index,
      inPool: opts.inPool ?? confirmations === 0,
      txid: opts.txid,
    });
    this.transfers.set(index, list);
  }

  async createSubaddress(label: string): Promise<{ address: string; index: number }> {
    this.createCalls++;
    if (this.failWith) throw this.failWith;
    const index = this.nextIndex++;
    this.nextByte++;
    return {
      address: `mocksub${this.nextByte}addr_${label}_${index}`.slice(0, 105),
      index,
    };
  }

  async getTransfers(subaddrIndex: number): Promise<WalletTransfer[]> {
    this.transferCalls++;
    if (this.failWith) throw this.failWith;
    return this.transfers.get(subaddrIndex) ?? [];
  }

  async close(): Promise<void> {}
}