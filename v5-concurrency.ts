/**
 * v5-concurrency.ts
 *
 * Improvement: parallel step groups
 *
 * Problem with v4: every step runs sequentially even when steps are
 * independent. In a real system, "check inventory" and "validate coupon"
 * would both hit external services (warehouse API, promotions API).
 * Running them sequentially wastes latency.
 *
 * Solution: pipeline.group([step, step, …]) runs a set of steps
 * concurrently with Promise.allSettled. All steps in a group share the
 * same domain context (protected by the single-threaded JS event loop —
 * no actual race conditions on synchronous property writes). If any step
 * in a group returns Err, the group returns the first error and the
 * pipeline short-circuits as before.
 *
 * New processing shape:
 *   [seq]   validate
 *   [par]   inventory  ║  coupon-lookup   ← simulated external calls
 *   [seq]   pricing
 *   [seq]   discount
 *   [par]   invoice    ║  confirm         ← fire-and-forget confirm
 */

// ─── Result<T, E> ─────────────────────────────────────────────────────────────

type Result<T, E> =
  | { ok: true;  value: T }
  | { ok: false; error: E };

function Ok<T>(value: T): Result<T, never>  { return { ok: true,  value }; }
function Err<E>(error: E): Result<never, E> { return { ok: false, error }; }

// ─── Domain Types ─────────────────────────────────────────────────────────────

interface CartItem  { productId: string; quantity: number; }
interface Order     { id: string; customerId: string; items: CartItem[]; couponCode?: string; }
interface Product   { id: string; name: string; price: number; stock: number; }
interface LineItem  { productId: string; name: string; quantity: number; unitPrice: number; subtotal: number; }
interface Invoice   { orderId: string; customerId: string; lines: LineItem[]; subtotal: number; discountAmount: number; total: number; issuedAt: Date; }

type OrderError =
  | { kind: "VALIDATION";      field: string;     message: string }
  | { kind: "OUT_OF_STOCK";    productId: string; requested: number; available: number }
  | { kind: "INVALID_COUPON";  code: string }
  | { kind: "UNKNOWN_PRODUCT"; productId: string };

function formatError(e: OrderError): string {
  switch (e.kind) {
    case "VALIDATION":      return `Validation '${e.field}': ${e.message}`;
    case "OUT_OF_STOCK":    return `Out of stock: ${e.productId} (need ${e.requested}, have ${e.available})`;
    case "INVALID_COUPON":  return `Invalid coupon: ${e.code}`;
    case "UNKNOWN_PRODUCT": return `Unknown product: ${e.productId}`;
  }
}

interface OrderContext {
  order:              Order;
  couponRate?:        number;    // resolved by couponLookupStep (new)
  lines?:             LineItem[];
  subtotal?:          number;
  discountAmount?:    number;
  total?:             number;
  invoice?:           Invoice;
}

// ─── RunContext + Middleware (unchanged) ──────────────────────────────────────

interface Logger {
  info(msg: string): void;
  warn(msg: string): void;
}

interface RunContext {
  traceId:  string;
  stepName: string;
  log:      Logger;
}

type StepFn<D, E>      = (domain: D, run: RunContext) => Promise<Result<void, E>>;
type Middleware<D, E>  = (next: StepFn<D, E>, step: { name: string }) => StepFn<D, E>;

function timingMiddleware<D, E>(): Middleware<D, E> {
  return (next, step) => async (domain, run) => {
    const start = Date.now();
    run.log.info(`→ ${step.name}`);
    const result = await next(domain, run);
    const ms = Date.now() - start;
    run.log.info(result.ok ? `✓ ${step.name} (${ms}ms)` : `✗ ${step.name} FAILED (${ms}ms)`);
    return result;
  };
}

// ─── Step interface ───────────────────────────────────────────────────────────

interface Step<D, E> {
  name: string;
  execute(domain: D, run: RunContext): Result<void, E> | Promise<Result<void, E>>;
}

// ─── NEW: Pipeline with sequential steps and parallel groups ─────────────────
//
// A "stage" is either a single Step (sequential) or a Step[] (parallel group).
// Pipeline.group() pushes a Step[], Pipeline.pipe() pushes a single Step.
// Pipeline.run() resolves each stage in order; groups use Promise.all.

type Stage<D, E> = Step<D, E> | Step<D, E>[];

class Pipeline<D, E> {
  private stages:      Stage<D, E>[]     = [];
  private middlewares: Middleware<D, E>[] = [];

  pipe(step: Step<D, E>): this {
    this.stages.push(step);
    return this;
  }

  // Run these steps concurrently; fail fast on the first Err.
  group(...steps: Step<D, E>[]): this {
    this.stages.push(steps);
    return this;
  }

  use(mw: Middleware<D, E>): this {
    this.middlewares.push(mw);
    return this;
  }

  private wrap(step: Step<D, E>): StepFn<D, E> {
    const base: StepFn<D, E> = (d, r) => Promise.resolve(step.execute(d, r));
    return this.middlewares.reduceRight((fn, mw) => mw(fn, step), base);
  }

  async run(domain: D, run: RunContext): Promise<Result<void, E>> {
    for (const stage of this.stages) {
      if (Array.isArray(stage)) {
        // parallel group
        const results = await Promise.all(
          stage.map((step) => this.wrap(step)(domain, { ...run, stepName: step.name }))
        );
        const failed = results.find((r) => !r.ok);
        if (failed) return failed as Result<void, E>;
      } else {
        // sequential step
        const result = await this.wrap(stage)(domain, { ...run, stepName: stage.name });
        if (!result.ok) return result;
      }
    }
    return Ok(undefined);
  }
}

// ─── Fake Database ────────────────────────────────────────────────────────────

const PRODUCTS: Record<string, Product> = {
  "prod-1": { id: "prod-1", name: "Widget A", price: 1999, stock: 10 },
  "prod-2": { id: "prod-2", name: "Widget B", price: 4999, stock: 3  },
  "prod-3": { id: "prod-3", name: "Gadget X", price: 9999, stock: 0  },
};
const COUPONS: Record<string, number> = { "SAVE10": 0.10, "SAVE25": 0.25 };
const PROCESSED_ORDERS: Invoice[] = [];

// Simulated async external service calls
function delay(ms: number) { return new Promise<void>((r) => setTimeout(r, ms)); }

// ─── Steps ────────────────────────────────────────────────────────────────────

const validateStep: Step<OrderContext, OrderError> = {
  name: "validate",
  execute({ order }, { log }) {
    if (!order.id)           return Err({ kind: "VALIDATION", field: "id",         message: "required" });
    if (!order.customerId)   return Err({ kind: "VALIDATION", field: "customerId", message: "required" });
    if (!order.items.length) return Err({ kind: "VALIDATION", field: "items",      message: "must have at least one item" });
    for (const item of order.items) {
      if (item.quantity <= 0)        return Err({ kind: "VALIDATION",      field: "quantity", message: `${item.productId}: must be > 0` });
      if (!PRODUCTS[item.productId]) return Err({ kind: "UNKNOWN_PRODUCT", productId: item.productId });
    }
    log.info(`order ${order.id} ok`);
    return Ok(undefined);
  },
};

// Simulates hitting a warehouse API (20ms latency)
const inventoryStep: Step<OrderContext, OrderError> = {
  name: "inventory",
  async execute({ order }, { log }) {
    await delay(20);
    for (const item of order.items) {
      const p = PRODUCTS[item.productId];
      if (p.stock < item.quantity)
        return Err({ kind: "OUT_OF_STOCK", productId: item.productId, requested: item.quantity, available: p.stock });
    }
    log.info("stock confirmed");
    return Ok(undefined);
  },
};

// NEW: simulates hitting a promotions API (15ms latency)
// Runs in parallel with inventoryStep to save the longer latency.
const couponLookupStep: Step<OrderContext, OrderError> = {
  name: "coupon-lookup",
  async execute(ctx, { log }) {
    await delay(15);
    if (!ctx.order.couponCode) {
      ctx.couponRate = 0;
      return Ok(undefined);
    }
    const rate = COUPONS[ctx.order.couponCode];
    if (rate === undefined) return Err({ kind: "INVALID_COUPON", code: ctx.order.couponCode });
    ctx.couponRate = rate;
    log.info(`coupon ${ctx.order.couponCode} → ${rate * 100}% off`);
    return Ok(undefined);
  },
};

const pricingStep: Step<OrderContext, OrderError> = {
  name: "pricing",
  execute(ctx, { log }) {
    ctx.lines    = ctx.order.items.map((item) => {
      const p = PRODUCTS[item.productId];
      return { productId: item.productId, name: p.name, quantity: item.quantity, unitPrice: p.price, subtotal: p.price * item.quantity };
    });
    ctx.subtotal = ctx.lines.reduce((s, l) => s + l.subtotal, 0);
    log.info(`subtotal $${(ctx.subtotal / 100).toFixed(2)}`);
    return Ok(undefined);
  },
};

const discountStep: Step<OrderContext, OrderError> = {
  name: "discount",
  execute(ctx, { log }) {
    const subtotal = ctx.subtotal ?? 0;
    const rate     = ctx.couponRate ?? 0;   // already resolved by couponLookupStep
    ctx.discountAmount = Math.round(subtotal * rate);
    ctx.total          = subtotal - ctx.discountAmount;
    if (rate > 0) log.info(`-$${(ctx.discountAmount / 100).toFixed(2)} (${rate * 100}% off)`);
    return Ok(undefined);
  },
};

// Simulates writing to a DB (10ms)
const invoiceStep: Step<OrderContext, OrderError> = {
  name: "invoice",
  async execute(ctx, { log }) {
    await delay(10);
    const { order, lines = [], subtotal = 0, discountAmount = 0, total = 0 } = ctx;
    ctx.invoice = { orderId: order.id, customerId: order.customerId, lines, subtotal, discountAmount, total, issuedAt: new Date() };
    PROCESSED_ORDERS.push(ctx.invoice);
    log.info(`saved — total $${(total / 100).toFixed(2)}`);
    return Ok(undefined);
  },
};

// Simulates sending email/push (12ms) — runs in parallel with invoiceStep
const confirmStep: Step<OrderContext, OrderError> = {
  name: "confirm",
  async execute({ order }, { log }) {
    await delay(12);
    log.info(`dispatched → customer ${order.customerId}`);
    return Ok(undefined);
  },
};

// ─── Pipeline ─────────────────────────────────────────────────────────────────
//
// Shape:
//   seq: validate
//   par: inventory ║ coupon-lookup
//   seq: pricing
//   seq: discount
//   par: invoice   ║ confirm

const orderPipeline = new Pipeline<OrderContext, OrderError>()
  .use(timingMiddleware())
  .pipe(validateStep)
  .group(inventoryStep, couponLookupStep)   // ← parallel: ~20ms instead of 35ms
  .pipe(pricingStep)
  .pipe(discountStep)
  .group(invoiceStep, confirmStep);         // ← parallel: ~12ms instead of 22ms

// ─── Orchestrator ─────────────────────────────────────────────────────────────

let traceCounter = 2000;

function makeLogger(prefix: string): Logger {
  return {
    info: (msg) => console.log(`  [${prefix}] ${msg}`),
    warn: (msg) => console.warn(`  [${prefix}] WARN ${msg}`),
  };
}

async function processOrder(order: Order): Promise<Result<Invoice, OrderError>> {
  const traceId = `trace-${++traceCounter}`;
  const run: RunContext = { traceId, stepName: "", log: makeLogger(traceId) };

  console.log(`\n=== Order ${order.id}  [${traceId}] ===`);
  const start  = Date.now();
  const ctx: OrderContext = { order };
  const result = await orderPipeline.run(ctx, run);
  console.log(`--- total wall time: ${Date.now() - start}ms ---`);
  if (!result.ok) return result;
  console.log(`=== complete ===\n`);
  return Ok(ctx.invoice!);
}

// ─── Run ───────────────────────────────────────────────────────────────────────

const orders: Order[] = [
  { id: "ord-001", customerId: "cust-42", items: [{ productId: "prod-1", quantity: 2 }, { productId: "prod-2", quantity: 1 }], couponCode: "SAVE10" },
  { id: "ord-002", customerId: "cust-99", items: [{ productId: "prod-3", quantity: 1 }] },
  { id: "ord-003", customerId: "cust-7",  items: [{ productId: "prod-1", quantity: 1 }], couponCode: "SAVE25" },
];

(async () => {
  for (const order of orders) {
    const result = await processOrder(order);
    if (!result.ok) {
      console.error(`[FAILED] Order ${order.id}: ${formatError(result.error)}\n`);
    }
  }
  console.log(`Processed ${PROCESSED_ORDERS.length} invoices total.`);
})();
