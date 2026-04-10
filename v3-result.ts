/**
 * v3-result.ts
 *
 * Improvement: Result<T, E> for explicit, type-safe error handling
 *
 * Problem with v2: Step.execute() returns void | Promise<void>.
 * Nothing in the type system tells you it can fail, what the error
 * looks like, or that the caller must handle it. Failures are invisible
 * until a throw bubbles up — a runtime surprise, not a compile-time fact.
 *
 * Solution: replace throw/catch with Result<T, E>.
 *   Ok(value)  — success path
 *   Err(error) — failure path
 *
 * Every step now returns Result<void, OrderError> (or its async equivalent).
 * Pipeline.run() short-circuits on the first Err and returns it.
 * The orchestrator gets a typed Result back — no try/catch needed,
 * and TypeScript enforces that you check the outcome before using it.
 */

// ─── Result<T, E> ─────────────────────────────────────────────────────────────

type Result<T, E> =
  | { ok: true;  value: T }
  | { ok: false; error: E };

function Ok<T>(value: T): Result<T, never> {
  return { ok: true, value };
}

function Err<E>(error: E): Result<never, E> {
  return { ok: false, error };
}

// Unwrap a Result or throw — useful at the top-most call site.
function unwrap<T, E>(result: Result<T, E>): T {
  if (result.ok) return result.value;
  throw result.error;
}

// ─── Domain Types (unchanged) ─────────────────────────────────────────────────

interface CartItem   { productId: string; quantity: number; }
interface Order      { id: string; customerId: string; items: CartItem[]; couponCode?: string; }
interface Product    { id: string; name: string; price: number; stock: number; }
interface LineItem   { productId: string; name: string; quantity: number; unitPrice: number; subtotal: number; }
interface Invoice    { orderId: string; customerId: string; lines: LineItem[]; subtotal: number; discountAmount: number; total: number; issuedAt: Date; }

// ─── NEW: Typed domain errors ─────────────────────────────────────────────────
//
// Rather than string messages, errors are discriminated unions.
// Callers can switch on .kind without parsing strings.

type OrderError =
  | { kind: "VALIDATION";     field: string; message: string }
  | { kind: "OUT_OF_STOCK";   productId: string; requested: number; available: number }
  | { kind: "INVALID_COUPON"; code: string }
  | { kind: "UNKNOWN_PRODUCT"; productId: string };

function formatError(e: OrderError): string {
  switch (e.kind) {
    case "VALIDATION":      return `Validation failed on '${e.field}': ${e.message}`;
    case "OUT_OF_STOCK":    return `Out of stock: ${e.productId} (need ${e.requested}, have ${e.available})`;
    case "INVALID_COUPON":  return `Invalid coupon: ${e.code}`;
    case "UNKNOWN_PRODUCT": return `Unknown product: ${e.productId}`;
  }
}

// ─── Context ──────────────────────────────────────────────────────────────────

interface OrderContext {
  order: Order;
  lines?:          LineItem[];
  subtotal?:       number;
  discountAmount?: number;
  total?:          number;
  invoice?:        Invoice;
}

// ─── Step interface & Pipeline ────────────────────────────────────────────────
//
// Steps now return Result<void, OrderError> instead of throwing.
// Pipeline.run() short-circuits on the first Err.

interface Step<Ctx, E> {
  name: string;
  execute(ctx: Ctx): Result<void, E> | Promise<Result<void, E>>;
}

class Pipeline<Ctx, E> {
  private steps: Step<Ctx, E>[] = [];

  pipe(step: Step<Ctx, E>): this {
    this.steps.push(step);
    return this;
  }

  async run(ctx: Ctx): Promise<Result<void, E>> {
    for (const step of this.steps) {
      const result = await step.execute(ctx);
      if (!result.ok) {
        return result;           // short-circuit: stop on first failure
      }
      console.log(`  [${(step as Step<Ctx,E>).name}] ok`);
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

// ─── Steps ────────────────────────────────────────────────────────────────────

const validateStep: Step<OrderContext, OrderError> = {
  name: "validate",
  execute({ order }) {
    if (!order.id)
      return Err({ kind: "VALIDATION", field: "id", message: "required" });
    if (!order.customerId)
      return Err({ kind: "VALIDATION", field: "customerId", message: "required" });
    if (!order.items.length)
      return Err({ kind: "VALIDATION", field: "items", message: "must have at least one item" });

    for (const item of order.items) {
      if (item.quantity <= 0)
        return Err({ kind: "VALIDATION", field: "quantity", message: `${item.productId}: must be > 0` });
      if (!PRODUCTS[item.productId])
        return Err({ kind: "UNKNOWN_PRODUCT", productId: item.productId });
    }

    return Ok(undefined);
  },
};

const inventoryStep: Step<OrderContext, OrderError> = {
  name: "inventory",
  execute({ order }) {
    for (const item of order.items) {
      const product = PRODUCTS[item.productId];
      if (product.stock < item.quantity)
        return Err({ kind: "OUT_OF_STOCK", productId: item.productId, requested: item.quantity, available: product.stock });
    }
    return Ok(undefined);
  },
};

const pricingStep: Step<OrderContext, OrderError> = {
  name: "pricing",
  execute(ctx) {
    ctx.lines = ctx.order.items.map((item) => {
      const p = PRODUCTS[item.productId];
      return { productId: item.productId, name: p.name, quantity: item.quantity, unitPrice: p.price, subtotal: p.price * item.quantity };
    });
    ctx.subtotal = ctx.lines.reduce((s, l) => s + l.subtotal, 0);
    console.log(`    subtotal: $${(ctx.subtotal / 100).toFixed(2)}`);
    return Ok(undefined);
  },
};

const discountStep: Step<OrderContext, OrderError> = {
  name: "discount",
  execute(ctx) {
    const subtotal = ctx.subtotal ?? 0;
    if (!ctx.order.couponCode) {
      ctx.discountAmount = 0;
      ctx.total          = subtotal;
      return Ok(undefined);
    }
    const rate = COUPONS[ctx.order.couponCode];
    if (rate === undefined)
      return Err({ kind: "INVALID_COUPON", code: ctx.order.couponCode });

    ctx.discountAmount = Math.round(subtotal * rate);
    ctx.total          = subtotal - ctx.discountAmount;
    console.log(`    discount: ${ctx.order.couponCode} -$${(ctx.discountAmount / 100).toFixed(2)}`);
    return Ok(undefined);
  },
};

const invoiceStep: Step<OrderContext, OrderError> = {
  name: "invoice",
  execute(ctx) {
    const { order, lines = [], subtotal = 0, discountAmount = 0, total = 0 } = ctx;
    ctx.invoice = { orderId: order.id, customerId: order.customerId, lines, subtotal, discountAmount, total, issuedAt: new Date() };
    PROCESSED_ORDERS.push(ctx.invoice);
    console.log(`    total: $${(total / 100).toFixed(2)}`);
    return Ok(undefined);
  },
};

const confirmStep: Step<OrderContext, OrderError> = {
  name: "confirm",
  execute({ order }) {
    console.log(`    confirmation → customer ${order.customerId}`);
    return Ok(undefined);
  },
};

// ─── Pipeline ─────────────────────────────────────────────────────────────────

const orderPipeline = new Pipeline<OrderContext, OrderError>()
  .pipe(validateStep)
  .pipe(inventoryStep)
  .pipe(pricingStep)
  .pipe(discountStep)
  .pipe(invoiceStep)
  .pipe(confirmStep);

// ─── Orchestrator ─────────────────────────────────────────────────────────────
//
// No more try/catch — processOrder returns Result<Invoice, OrderError>.
// The type system forces the caller to check .ok before using the invoice.

async function processOrder(order: Order): Promise<Result<Invoice, OrderError>> {
  console.log(`\n=== Processing order ${order.id} ===`);
  const ctx: OrderContext = { order };
  const result = await orderPipeline.run(ctx);
  if (!result.ok) return result;
  console.log(`=== Order ${order.id} complete ===\n`);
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
