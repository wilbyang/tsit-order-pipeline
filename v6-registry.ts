/**
 * v6-registry.ts
 *
 * Improvement: step registry + declarative pipeline config
 *
 * Problem with v5: the pipeline is assembled with hardcoded .pipe()/.group()
 * calls in the orchestrator module. To add a new step (e.g. fraud-check)
 * or toggle one via a feature flag you edit the wiring code. The step
 * definition and the pipeline wiring are coupled.
 *
 * Solution: a StepRegistry where steps self-register by name.
 * A PipelineConfig (plain data: array of stage descriptors) declares
 * what runs and in what order. PipelineBuilder reads the config,
 * resolves names from the registry, and assembles the Pipeline.
 *
 * This means:
 *   - Adding a step = write the step + register it. Zero changes elsewhere.
 *   - Toggling a step = flip a flag in config. Zero changes to step code.
 *   - The config can come from a file, env var, or feature-flag service.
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
  | { kind: "UNKNOWN_PRODUCT"; productId: string }
  | { kind: "FRAUD_SUSPECTED"; orderId: string; reason: string };    // new in v6

function formatError(e: OrderError): string {
  switch (e.kind) {
    case "VALIDATION":      return `Validation '${e.field}': ${e.message}`;
    case "OUT_OF_STOCK":    return `Out of stock: ${e.productId} (need ${e.requested}, have ${e.available})`;
    case "INVALID_COUPON":  return `Invalid coupon: ${e.code}`;
    case "UNKNOWN_PRODUCT": return `Unknown product: ${e.productId}`;
    case "FRAUD_SUSPECTED": return `Fraud suspected on ${e.orderId}: ${e.reason}`;
  }
}

interface OrderContext {
  order:              Order;
  couponRate?:        number;
  lines?:             LineItem[];
  subtotal?:          number;
  discountAmount?:    number;
  total?:             number;
  invoice?:           Invoice;
}

// ─── RunContext + Middleware (unchanged) ──────────────────────────────────────

interface Logger { info(msg: string): void; warn(msg: string): void; }

interface RunContext { traceId: string; stepName: string; log: Logger; }

type StepFn<D, E>     = (domain: D, run: RunContext) => Promise<Result<void, E>>;
type Middleware<D, E> = (next: StepFn<D, E>, step: { name: string }) => StepFn<D, E>;

function timingMiddleware<D, E>(): Middleware<D, E> {
  return (next, step) => async (domain, run) => {
    const start = Date.now();
    run.log.info(`→ ${step.name}`);
    const result = await next(domain, run);
    run.log.info(result.ok ? `✓ ${step.name} (${Date.now() - start}ms)` : `✗ ${step.name} FAILED`);
    return result;
  };
}

// ─── Step interface ───────────────────────────────────────────────────────────

interface Step<D, E> {
  name: string;
  execute(domain: D, run: RunContext): Result<void, E> | Promise<Result<void, E>>;
}

// ─── Pipeline (unchanged from v5) ────────────────────────────────────────────

type Stage<D, E> = Step<D, E> | Step<D, E>[];

class Pipeline<D, E> {
  private stages:      Stage<D, E>[]     = [];
  private middlewares: Middleware<D, E>[] = [];

  pipe(step: Step<D, E>): this    { this.stages.push(step);  return this; }
  group(...steps: Step<D, E>[]): this { this.stages.push(steps); return this; }
  use(mw: Middleware<D, E>): this { this.middlewares.push(mw); return this; }

  private wrap(step: Step<D, E>): StepFn<D, E> {
    const base: StepFn<D, E> = (d, r) => Promise.resolve(step.execute(d, r));
    return this.middlewares.reduceRight((fn, mw) => mw(fn, step), base);
  }

  async run(domain: D, run: RunContext): Promise<Result<void, E>> {
    for (const stage of this.stages) {
      if (Array.isArray(stage)) {
        const results = await Promise.all(stage.map((s) => this.wrap(s)(domain, { ...run, stepName: s.name })));
        const failed  = results.find((r) => !r.ok);
        if (failed) return failed as Result<void, E>;
      } else {
        const result = await this.wrap(stage)(domain, { ...run, stepName: stage.name });
        if (!result.ok) return result;
      }
    }
    return Ok(undefined);
  }
}

// ─── NEW: StepRegistry ────────────────────────────────────────────────────────
//
// A central map from step name → Step instance.
// Each step module calls registry.register(step) at module load time.

class StepRegistry<D, E> {
  private map = new Map<string, Step<D, E>>();

  register(step: Step<D, E>): void {
    if (this.map.has(step.name))
      throw new Error(`Step already registered: ${step.name}`);
    this.map.set(step.name, step);
  }

  resolve(name: string): Step<D, E> {
    const step = this.map.get(name);
    if (!step) throw new Error(`Unknown step: ${name}. Registered: [${[...this.map.keys()].join(", ")}]`);
    return step;
  }
}

// ─── NEW: PipelineConfig ──────────────────────────────────────────────────────
//
// A stage descriptor is:
//   { step: "name" }                       — sequential
//   { parallel: ["name-a", "name-b"] }     — concurrent group
//   { step: "name", enabled: false }       — disabled (skipped at build time)

type StageDescriptor =
  | { step:     string; enabled?: boolean }
  | { parallel: string[]; enabled?: boolean };

type PipelineConfig = StageDescriptor[];

// ─── NEW: PipelineBuilder ─────────────────────────────────────────────────────

function buildPipeline<D, E>(
  config:     PipelineConfig,
  registry:   StepRegistry<D, E>,
  middleware: Middleware<D, E>[],
): Pipeline<D, E> {
  const pipeline = new Pipeline<D, E>();
  for (const mw of middleware) pipeline.use(mw);

  for (const descriptor of config) {
    if (descriptor.enabled === false) continue;   // feature-flag off → skip

    if ("parallel" in descriptor) {
      pipeline.group(...descriptor.parallel.map((name) => registry.resolve(name)));
    } else {
      pipeline.pipe(registry.resolve(descriptor.step));
    }
  }

  return pipeline;
}

// ─── Fake Database ────────────────────────────────────────────────────────────

const PRODUCTS: Record<string, Product> = {
  "prod-1": { id: "prod-1", name: "Widget A", price: 1999, stock: 10 },
  "prod-2": { id: "prod-2", name: "Widget B", price: 4999, stock: 3  },
  "prod-3": { id: "prod-3", name: "Gadget X", price: 9999, stock: 0  },
};
const COUPONS: Record<string, number> = { "SAVE10": 0.10, "SAVE25": 0.25 };
const PROCESSED_ORDERS: Invoice[] = [];

function delay(ms: number) { return new Promise<void>((r) => setTimeout(r, ms)); }

// ─── Step definitions ─────────────────────────────────────────────────────────

const orderRegistry = new StepRegistry<OrderContext, OrderError>();

orderRegistry.register({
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
});

orderRegistry.register({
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
});

orderRegistry.register({
  name: "coupon-lookup",
  async execute(ctx, { log }) {
    await delay(15);
    if (!ctx.order.couponCode) { ctx.couponRate = 0; return Ok(undefined); }
    const rate = COUPONS[ctx.order.couponCode];
    if (rate === undefined) return Err({ kind: "INVALID_COUPON", code: ctx.order.couponCode });
    ctx.couponRate = rate;
    log.info(`${ctx.order.couponCode} → ${rate * 100}% off`);
    return Ok(undefined);
  },
});

// NEW: fraud check step — registered here, wired in via config
orderRegistry.register({
  name: "fraud-check",
  async execute({ order }, { log }) {
    await delay(18);
    // Toy rule: flag orders with >5 of the same item as suspicious
    const suspicious = order.items.find((i) => i.quantity > 5);
    if (suspicious)
      return Err({ kind: "FRAUD_SUSPECTED", orderId: order.id, reason: `bulk quantity on ${suspicious.productId}` });
    log.info("no fraud signals");
    return Ok(undefined);
  },
});

orderRegistry.register({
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
});

orderRegistry.register({
  name: "discount",
  execute(ctx, { log }) {
    const subtotal = ctx.subtotal ?? 0;
    const rate     = ctx.couponRate ?? 0;
    ctx.discountAmount = Math.round(subtotal * rate);
    ctx.total          = subtotal - ctx.discountAmount;
    if (rate > 0) log.info(`-$${(ctx.discountAmount / 100).toFixed(2)}`);
    return Ok(undefined);
  },
});

orderRegistry.register({
  name: "invoice",
  async execute(ctx, { log }) {
    await delay(10);
    const { order, lines = [], subtotal = 0, discountAmount = 0, total = 0 } = ctx;
    ctx.invoice = { orderId: order.id, customerId: order.customerId, lines, subtotal, discountAmount, total, issuedAt: new Date() };
    PROCESSED_ORDERS.push(ctx.invoice);
    log.info(`saved — total $${(total / 100).toFixed(2)}`);
    return Ok(undefined);
  },
});

orderRegistry.register({
  name: "confirm",
  async execute({ order }, { log }) {
    await delay(12);
    log.info(`dispatched → ${order.customerId}`);
    return Ok(undefined);
  },
});

// ─── Pipeline config (pure data — could come from JSON/env/feature flags) ─────

const PIPELINE_CONFIG: PipelineConfig = [
  { step:     "validate"                              },
  { parallel: ["inventory", "coupon-lookup", "fraud-check"] },  // three-way parallel
  { step:     "pricing"                               },
  { step:     "discount"                              },
  { parallel: ["invoice", "confirm"]                  },
  // Example: toggle this on by setting enabled: true
  // { step: "loyalty-points", enabled: false },
];

// ─── Build the pipeline from config ──────────────────────────────────────────

const orderPipeline = buildPipeline(
  PIPELINE_CONFIG,
  orderRegistry,
  [timingMiddleware()],
);

// ─── Orchestrator ─────────────────────────────────────────────────────────────

let traceCounter = 3000;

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
  console.log(`--- ${Date.now() - start}ms ---`);
  if (!result.ok) return result;
  console.log(`=== complete ===\n`);
  return Ok(ctx.invoice!);
}

// ─── Run ───────────────────────────────────────────────────────────────────────

const orders: Order[] = [
  { id: "ord-001", customerId: "cust-42", items: [{ productId: "prod-1", quantity: 2 }, { productId: "prod-2", quantity: 1 }], couponCode: "SAVE10" },
  { id: "ord-002", customerId: "cust-99", items: [{ productId: "prod-3", quantity: 1 }] },
  { id: "ord-003", customerId: "cust-7",  items: [{ productId: "prod-1", quantity: 1 }], couponCode: "SAVE25" },
  // New: bulk order that triggers fraud check
  { id: "ord-004", customerId: "cust-1",  items: [{ productId: "prod-1", quantity: 8 }] },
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
