/**
 * v7-observable.ts
 *
 * Improvement: observable pipeline via typed lifecycle events
 *
 * Problem with v6: the timingMiddleware writes directly to a Logger.
 * If you want to also emit Prometheus metrics, write a structured log to
 * stdout as JSON, AND send a failure alert to a webhook — you'd either
 * stack more middleware or fork the logging calls. Observers are tangled
 * into the execution path.
 *
 * Solution: the pipeline emits typed events at key lifecycle points.
 * Reporters subscribe to the event bus and react independently.
 * The pipeline core emits; it does not decide what to do with events.
 * Adding a new reporter = zero changes to pipeline or steps.
 *
 * Events:
 *   pipeline:start   — a run has begun
 *   step:start       — a step is about to execute
 *   step:ok          — a step succeeded (with elapsed ms)
 *   step:fail        — a step returned Err (with the error)
 *   pipeline:ok      — the full run completed successfully
 *   pipeline:fail    — the run was aborted by a step error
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
  | { kind: "FRAUD_SUSPECTED"; orderId: string;   reason: string };

function formatError(e: OrderError): string {
  switch (e.kind) {
    case "VALIDATION":      return `Validation '${e.field}': ${e.message}`;
    case "OUT_OF_STOCK":    return `Out of stock: ${e.productId} (need ${e.requested}, have ${e.available})`;
    case "INVALID_COUPON":  return `Invalid coupon: ${e.code}`;
    case "UNKNOWN_PRODUCT": return `Unknown product: ${e.productId}`;
    case "FRAUD_SUSPECTED": return `Fraud on ${e.orderId}: ${e.reason}`;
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

// ─── RunContext (logger removed — reporters handle output now) ────────────────

interface RunContext {
  traceId:  string;
  stepName: string;
}

// ─── NEW: Typed Event Bus ─────────────────────────────────────────────────────

interface PipelineEvents<E> {
  "pipeline:start": { traceId: string };
  "step:start":     { traceId: string; step: string };
  "step:ok":        { traceId: string; step: string; elapsedMs: number };
  "step:fail":      { traceId: string; step: string; error: E };
  "pipeline:ok":    { traceId: string; totalMs: number };
  "pipeline:fail":  { traceId: string; step: string; error: E; totalMs: number };
}

type EventName<E>    = keyof PipelineEvents<E>;
type EventPayload<E, K extends EventName<E>> = PipelineEvents<E>[K];

class EventBus<E> {
  private handlers = new Map<EventName<E>, Array<(payload: any) => void>>();

  on<K extends EventName<E>>(event: K, handler: (payload: EventPayload<E, K>) => void): this {
    if (!this.handlers.has(event)) this.handlers.set(event, []);
    this.handlers.get(event)!.push(handler);
    return this;
  }

  emit<K extends EventName<E>>(event: K, payload: EventPayload<E, K>): void {
    this.handlers.get(event)?.forEach((h) => h(payload));
  }
}

// ─── Step interface ───────────────────────────────────────────────────────────

interface Step<D, E> {
  name: string;
  execute(domain: D, run: RunContext): Result<void, E> | Promise<Result<void, E>>;
}

// ─── Pipeline (emits events instead of logging directly) ─────────────────────
//
// timingMiddleware is gone — the pipeline itself emits step:start / step:ok /
// step:fail and reporters react to those events.

type Stage<D, E> = Step<D, E> | Step<D, E>[];

class Pipeline<D, E> {
  private stages:  Stage<D, E>[] = [];
  readonly bus:    EventBus<E>   = new EventBus();

  pipe(step: Step<D, E>): this    { this.stages.push(step);  return this; }
  group(...steps: Step<D, E>[]): this { this.stages.push(steps); return this; }

  private async runStep(step: Step<D, E>, domain: D, run: RunContext): Promise<Result<void, E>> {
    const stepRun = { ...run, stepName: step.name };
    this.bus.emit("step:start", { traceId: run.traceId, step: step.name });
    const start  = Date.now();
    const result = await Promise.resolve(step.execute(domain, stepRun));
    const elapsed = Date.now() - start;
    if (result.ok) {
      this.bus.emit("step:ok", { traceId: run.traceId, step: step.name, elapsedMs: elapsed });
    } else {
      this.bus.emit("step:fail", { traceId: run.traceId, step: step.name, error: result.error });
    }
    return result;
  }

  async run(domain: D, run: RunContext): Promise<Result<void, E>> {
    const start = Date.now();
    this.bus.emit("pipeline:start", { traceId: run.traceId });

    for (const stage of this.stages) {
      if (Array.isArray(stage)) {
        const results = await Promise.all(stage.map((s) => this.runStep(s, domain, run)));
        const failed  = results.find((r) => !r.ok) as Result<void, E> | undefined;
        if (failed) {
          // find which step failed for the event payload
          const failedStep = stage[results.indexOf(failed)];
          this.bus.emit("pipeline:fail", {
            traceId: run.traceId,
            step:    failedStep.name,
            error:   (failed as { ok: false; error: E }).error,
            totalMs: Date.now() - start,
          });
          return failed;
        }
      } else {
        const result = await this.runStep(stage, domain, run);
        if (!result.ok) {
          this.bus.emit("pipeline:fail", {
            traceId: run.traceId,
            step:    stage.name,
            error:   (result as { ok: false; error: E }).error,
            totalMs: Date.now() - start,
          });
          return result;
        }
      }
    }

    this.bus.emit("pipeline:ok", { traceId: run.traceId, totalMs: Date.now() - start });
    return Ok(undefined);
  }
}

// ─── Step Registry & Builder (unchanged from v6) ─────────────────────────────

class StepRegistry<D, E> {
  private map = new Map<string, Step<D, E>>();
  register(step: Step<D, E>) { this.map.set(step.name, step); }
  resolve(name: string): Step<D, E> {
    const s = this.map.get(name);
    if (!s) throw new Error(`Unknown step: ${name}`);
    return s;
  }
}

type StageDescriptor =
  | { step: string;     enabled?: boolean }
  | { parallel: string[]; enabled?: boolean };

function buildPipeline<D, E>(
  config:   StageDescriptor[],
  registry: StepRegistry<D, E>,
): Pipeline<D, E> {
  const p = new Pipeline<D, E>();
  for (const d of config) {
    if (d.enabled === false) continue;
    if ("parallel" in d) p.group(...d.parallel.map((n) => registry.resolve(n)));
    else                  p.pipe(registry.resolve(d.step));
  }
  return p;
}

// ─── Fake Database & helpers ──────────────────────────────────────────────────

const PRODUCTS: Record<string, Product> = {
  "prod-1": { id: "prod-1", name: "Widget A", price: 1999, stock: 10 },
  "prod-2": { id: "prod-2", name: "Widget B", price: 4999, stock: 3  },
  "prod-3": { id: "prod-3", name: "Gadget X", price: 9999, stock: 0  },
};
const COUPONS: Record<string, number> = { "SAVE10": 0.10, "SAVE25": 0.25 };
const PROCESSED_ORDERS: Invoice[] = [];
function delay(ms: number) { return new Promise<void>((r) => setTimeout(r, ms)); }

// ─── Steps (no logging — pure business logic) ─────────────────────────────────

const orderRegistry = new StepRegistry<OrderContext, OrderError>();

orderRegistry.register({
  name: "validate",
  execute({ order }) {
    if (!order.id)           return Err({ kind: "VALIDATION", field: "id",         message: "required" });
    if (!order.customerId)   return Err({ kind: "VALIDATION", field: "customerId", message: "required" });
    if (!order.items.length) return Err({ kind: "VALIDATION", field: "items",      message: "must have at least one item" });
    for (const item of order.items) {
      if (item.quantity <= 0)        return Err({ kind: "VALIDATION",      field: "quantity", message: `${item.productId}: must be > 0` });
      if (!PRODUCTS[item.productId]) return Err({ kind: "UNKNOWN_PRODUCT", productId: item.productId });
    }
    return Ok(undefined);
  },
});

orderRegistry.register({
  name: "inventory",
  async execute({ order }) {
    await delay(20);
    for (const item of order.items) {
      const p = PRODUCTS[item.productId];
      if (p.stock < item.quantity)
        return Err({ kind: "OUT_OF_STOCK", productId: item.productId, requested: item.quantity, available: p.stock });
    }
    return Ok(undefined);
  },
});

orderRegistry.register({
  name: "coupon-lookup",
  async execute(ctx) {
    await delay(15);
    if (!ctx.order.couponCode) { ctx.couponRate = 0; return Ok(undefined); }
    const rate = COUPONS[ctx.order.couponCode];
    if (rate === undefined) return Err({ kind: "INVALID_COUPON", code: ctx.order.couponCode });
    ctx.couponRate = rate;
    return Ok(undefined);
  },
});

orderRegistry.register({
  name: "fraud-check",
  async execute({ order }) {
    await delay(18);
    const suspicious = order.items.find((i) => i.quantity > 5);
    if (suspicious)
      return Err({ kind: "FRAUD_SUSPECTED", orderId: order.id, reason: `bulk quantity on ${suspicious.productId}` });
    return Ok(undefined);
  },
});

orderRegistry.register({
  name: "pricing",
  execute(ctx) {
    ctx.lines    = ctx.order.items.map((item) => {
      const p = PRODUCTS[item.productId];
      return { productId: item.productId, name: p.name, quantity: item.quantity, unitPrice: p.price, subtotal: p.price * item.quantity };
    });
    ctx.subtotal = ctx.lines.reduce((s, l) => s + l.subtotal, 0);
    return Ok(undefined);
  },
});

orderRegistry.register({
  name: "discount",
  execute(ctx) {
    const subtotal         = ctx.subtotal ?? 0;
    ctx.discountAmount     = Math.round(subtotal * (ctx.couponRate ?? 0));
    ctx.total              = subtotal - ctx.discountAmount;
    return Ok(undefined);
  },
});

orderRegistry.register({
  name: "invoice",
  async execute(ctx) {
    await delay(10);
    const { order, lines = [], subtotal = 0, discountAmount = 0, total = 0 } = ctx;
    ctx.invoice = { orderId: order.id, customerId: order.customerId, lines, subtotal, discountAmount, total, issuedAt: new Date() };
    PROCESSED_ORDERS.push(ctx.invoice);
    return Ok(undefined);
  },
});

orderRegistry.register({
  name: "confirm",
  async execute() {
    await delay(12);
    return Ok(undefined);
  },
});

// ─── Pipeline config ──────────────────────────────────────────────────────────

const PIPELINE_CONFIG: StageDescriptor[] = [
  { step:     "validate"                                    },
  { parallel: ["inventory", "coupon-lookup", "fraud-check"] },
  { step:     "pricing"                                     },
  { step:     "discount"                                    },
  { parallel: ["invoice", "confirm"]                        },
];

const orderPipeline = buildPipeline(PIPELINE_CONFIG, orderRegistry);

// ─── NEW: Reporters — subscribe to events, decide what to do ─────────────────
//
// Each reporter is a self-contained block. Add/remove reporters here;
// pipeline and steps are untouched.

// Reporter 1: human-readable console log
orderPipeline.bus
  .on("pipeline:start", ({ traceId }) =>
    console.log(`\n[${traceId}] pipeline started`))
  .on("step:start",     ({ traceId, step }) =>
    console.log(`  [${traceId}] → ${step}`))
  .on("step:ok",        ({ traceId, step, elapsedMs }) =>
    console.log(`  [${traceId}] ✓ ${step} (${elapsedMs}ms)`))
  .on("step:fail",      ({ traceId, step }) =>
    console.log(`  [${traceId}] ✗ ${step} FAILED`))
  .on("pipeline:ok",    ({ traceId, totalMs }) =>
    console.log(`[${traceId}] pipeline ok — ${totalMs}ms total\n`))
  .on("pipeline:fail",  ({ traceId, totalMs }) =>
    console.log(`[${traceId}] pipeline failed — ${totalMs}ms total\n`));

// Reporter 2: structured metrics (simulates Prometheus / StatsD counters)
const metrics = { stepOk: 0, stepFail: 0, pipelineOk: 0, pipelineFail: 0, totalMs: 0 };

orderPipeline.bus
  .on("step:ok",       () => metrics.stepOk++)
  .on("step:fail",     () => metrics.stepFail++)
  .on("pipeline:ok",   ({ totalMs }) => { metrics.pipelineOk++;   metrics.totalMs += totalMs; })
  .on("pipeline:fail", ({ totalMs }) => { metrics.pipelineFail++; metrics.totalMs += totalMs; });

// Reporter 3: alert on fraud (simulates PagerDuty / Slack webhook)
orderPipeline.bus.on("step:fail", ({ traceId, step, error }) => {
  if (error.kind === "FRAUD_SUSPECTED") {
    console.warn(`  *** ALERT [${traceId}] Fraud alert: ${formatError(error)} → notifying risk team ***`);
  }
});

// ─── Orchestrator ─────────────────────────────────────────────────────────────

let traceCounter = 4000;

async function processOrder(order: Order): Promise<Result<Invoice, OrderError>> {
  const run: RunContext = { traceId: `trace-${++traceCounter}`, stepName: "" };
  const ctx: OrderContext = { order };
  const result = await orderPipeline.run(ctx, run);
  if (!result.ok) return result;
  return Ok(ctx.invoice!);
}

// ─── Run ───────────────────────────────────────────────────────────────────────

const orders: Order[] = [
  { id: "ord-001", customerId: "cust-42", items: [{ productId: "prod-1", quantity: 2 }, { productId: "prod-2", quantity: 1 }], couponCode: "SAVE10" },
  { id: "ord-002", customerId: "cust-99", items: [{ productId: "prod-3", quantity: 1 }] },
  { id: "ord-003", customerId: "cust-7",  items: [{ productId: "prod-1", quantity: 1 }], couponCode: "SAVE25" },
  { id: "ord-004", customerId: "cust-1",  items: [{ productId: "prod-1", quantity: 8 }] },
];

(async () => {
  for (const order of orders) {
    const result = await processOrder(order);
    if (!result.ok) {
      console.error(`[FAILED] Order ${order.id}: ${formatError(result.error)}`);
    }
  }

  console.log("\n─── Metrics ───────────────────────────────");
  console.log(`  steps ok/fail:     ${metrics.stepOk} / ${metrics.stepFail}`);
  console.log(`  pipelines ok/fail: ${metrics.pipelineOk} / ${metrics.pipelineFail}`);
  console.log(`  total wall time:   ${metrics.totalMs}ms`);
  console.log(`  processed orders:  ${PROCESSED_ORDERS.length}`);
})();
