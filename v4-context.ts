/**
 * v4-context.ts
 *
 * Improvement: execution context + middleware
 *
 * Problem with v3: logging, timing, and tracing are scattered inside each
 * step's business logic. To add a trace ID to every log line you'd edit
 * all six steps. Infrastructure concerns are tangled with domain concerns.
 *
 * Solution: separate two kinds of context:
 *   - OrderContext   — domain state (order, lines, invoice, …)
 *   - RunContext     — infrastructure (logger, traceId, step timing)
 *
 * Middleware wraps each step execution — it runs before and after
 * execute(), injects RunContext, and can observe or enrich every call
 * without touching a single step's business logic.
 *
 * This is the same pattern used by Express middleware, gRPC interceptors,
 * and Apollo Server plugins — applied to our in-process pipeline.
 */

// ─── Result<T, E> (unchanged) ─────────────────────────────────────────────────

type Result<T, E> =
  | { ok: true;  value: T }
  | { ok: false; error: E };

function Ok<T>(value: T): Result<T, never>  { return { ok: true,  value }; }
function Err<E>(error: E): Result<never, E> { return { ok: false, error }; }

// ─── Domain Types (unchanged) ─────────────────────────────────────────────────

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

// ─── Domain Context (unchanged shape) ────────────────────────────────────────

interface OrderContext {
  order:           Order;
  lines?:          LineItem[];
  subtotal?:       number;
  discountAmount?: number;
  total?:          number;
  invoice?:        Invoice;
}

// ─── NEW: RunContext — infrastructure injected by the pipeline ────────────────
//
// Steps receive this alongside their domain context. They use log() instead
// of console.log directly, so trace IDs, timestamps, and step names appear
// automatically without any step knowing about them.

interface Logger {
  info(msg: string): void;
  warn(msg: string): void;
}

interface RunContext {
  traceId:  string;
  stepName: string;
  log:      Logger;
}

// ─── NEW: Middleware ──────────────────────────────────────────────────────────
//
// A middleware wraps a step invocation. `next` calls the inner step.
// Middleware can run code before, after, or around the step — and can
// read/modify the result.

type StepFn<D, E> = (domain: D, run: RunContext) => Promise<Result<void, E>>;
type Middleware<D, E> = (next: StepFn<D, E>, step: { name: string }) => StepFn<D, E>;

// Built-in middleware: logs entry/exit and measures elapsed time.
function timingMiddleware<D, E>(): Middleware<D, E> {
  return (next, step) => async (domain, run) => {
    const start = Date.now();
    run.log.info(`→ ${step.name}`);
    const result = await next(domain, run);
    const ms = Date.now() - start;
    if (result.ok) {
      run.log.info(`✓ ${step.name} (${ms}ms)`);
    } else {
      run.log.warn(`✗ ${step.name} FAILED (${ms}ms)`);
    }
    return result;
  };
}

// ─── Step interface ───────────────────────────────────────────────────────────
//
// Steps now receive both domain context AND run context.
// They call run.log.info() instead of console.log() — no direct I/O.

interface Step<D, E> {
  name: string;
  execute(domain: D, run: RunContext): Result<void, E> | Promise<Result<void, E>>;
}

// ─── Pipeline ─────────────────────────────────────────────────────────────────

class Pipeline<D, E> {
  private steps:       Step<D, E>[]       = [];
  private middlewares: Middleware<D, E>[] = [];

  pipe(step: Step<D, E>): this {
    this.steps.push(step);
    return this;
  }

  use(mw: Middleware<D, E>): this {
    this.middlewares.push(mw);
    return this;
  }

  private wrap(step: Step<D, E>): StepFn<D, E> {
    const base: StepFn<D, E> = (d, r) => Promise.resolve(step.execute(d, r));
    // apply middlewares right-to-left so the first .use() is outermost
    return this.middlewares.reduceRight((fn, mw) => mw(fn, step), base);
  }

  async run(domain: D, run: RunContext): Promise<Result<void, E>> {
    for (const step of this.steps) {
      const wrapped = this.wrap(step);
      const result  = await wrapped(domain, { ...run, stepName: step.name });
      if (!result.ok) return result;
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

// ─── Steps (business logic only — no console.log, no timing, no trace IDs) ───

const validateStep: Step<OrderContext, OrderError> = {
  name: "validate",
  execute({ order }, { log }) {
    if (!order.id)           return Err({ kind: "VALIDATION", field: "id",         message: "required" });
    if (!order.customerId)   return Err({ kind: "VALIDATION", field: "customerId", message: "required" });
    if (!order.items.length) return Err({ kind: "VALIDATION", field: "items",      message: "must have at least one item" });
    for (const item of order.items) {
      if (item.quantity <= 0)       return Err({ kind: "VALIDATION",      field: "quantity", message: `${item.productId}: must be > 0` });
      if (!PRODUCTS[item.productId]) return Err({ kind: "UNKNOWN_PRODUCT", productId: item.productId });
    }
    log.info(`order ${order.id} passed validation`);
    return Ok(undefined);
  },
};

const inventoryStep: Step<OrderContext, OrderError> = {
  name: "inventory",
  execute({ order }, { log }) {
    for (const item of order.items) {
      const p = PRODUCTS[item.productId];
      if (p.stock < item.quantity)
        return Err({ kind: "OUT_OF_STOCK", productId: item.productId, requested: item.quantity, available: p.stock });
    }
    log.info("all items in stock");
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
    if (!ctx.order.couponCode) { ctx.discountAmount = 0; ctx.total = subtotal; return Ok(undefined); }
    const rate = COUPONS[ctx.order.couponCode];
    if (rate === undefined) return Err({ kind: "INVALID_COUPON", code: ctx.order.couponCode });
    ctx.discountAmount = Math.round(subtotal * rate);
    ctx.total          = subtotal - ctx.discountAmount;
    log.info(`coupon ${ctx.order.couponCode}: -$${(ctx.discountAmount / 100).toFixed(2)}`);
    return Ok(undefined);
  },
};

const invoiceStep: Step<OrderContext, OrderError> = {
  name: "invoice",
  execute(ctx, { log }) {
    const { order, lines = [], subtotal = 0, discountAmount = 0, total = 0 } = ctx;
    ctx.invoice = { orderId: order.id, customerId: order.customerId, lines, subtotal, discountAmount, total, issuedAt: new Date() };
    PROCESSED_ORDERS.push(ctx.invoice);
    log.info(`total $${(total / 100).toFixed(2)}`);
    return Ok(undefined);
  },
};

const confirmStep: Step<OrderContext, OrderError> = {
  name: "confirm",
  execute({ order }, { log }) {
    log.info(`confirmation dispatched → customer ${order.customerId}`);
    return Ok(undefined);
  },
};

// ─── Pipeline wired with middleware ───────────────────────────────────────────

const orderPipeline = new Pipeline<OrderContext, OrderError>()
  .use(timingMiddleware())      // ← cross-cutting, added once, applies to all steps
  .pipe(validateStep)
  .pipe(inventoryStep)
  .pipe(pricingStep)
  .pipe(discountStep)
  .pipe(invoiceStep)
  .pipe(confirmStep);

// ─── Logger factory (injectable — swap for structured JSON logger in prod) ────

function makeLogger(prefix: string): Logger {
  return {
    info: (msg) => console.log(`  [${prefix}] ${msg}`),
    warn: (msg) => console.warn(`  [${prefix}] WARN ${msg}`),
  };
}

// ─── Orchestrator ─────────────────────────────────────────────────────────────

let traceCounter = 1000;

async function processOrder(order: Order): Promise<Result<Invoice, OrderError>> {
  const traceId  = `trace-${++traceCounter}`;
  const run: RunContext = {
    traceId,
    stepName: "",                        // overwritten per step by Pipeline.run
    log: makeLogger(traceId),
  };

  console.log(`\n=== Order ${order.id}  [${traceId}] ===`);
  const ctx: OrderContext = { order };
  const result = await orderPipeline.run(ctx, run);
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
