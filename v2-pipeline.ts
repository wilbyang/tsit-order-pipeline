/**
 * v2-pipeline.ts
 *
 * Improvement: typed pipeline
 *
 * Problem with v1: processOrder manually threads every intermediate value
 * between steps (lines, subtotal, discountAmount, total). Adding or reordering
 * a step means touching both the step signature AND the orchestrator.
 *
 * Solution: define a single shared "order context" that accumulates state,
 * and a Step<Ctx> interface that each processor implements. Pipeline.run()
 * iterates the chain — the orchestrator never needs to change again when
 * steps are added or reordered.
 */

// ─── Domain Types (unchanged) ─────────────────────────────────────────────────

interface CartItem {
  productId: string;
  quantity: number;
}

interface Order {
  id: string;
  customerId: string;
  items: CartItem[];
  couponCode?: string;
}

interface Product {
  id: string;
  name: string;
  price: number;   // cents
  stock: number;
}

interface LineItem {
  productId: string;
  name: string;
  quantity: number;
  unitPrice: number;
  subtotal: number;
}

interface Invoice {
  orderId: string;
  customerId: string;
  lines: LineItem[];
  subtotal: number;
  discountAmount: number;
  total: number;
  issuedAt: Date;
}

// ─── NEW: Shared Context ──────────────────────────────────────────────────────
//
// Instead of threading N return values between steps, every step reads from
// and writes to a single OrderContext. Steps declare what they need (read)
// and what they produce (write) implicitly through the shape of the object.

interface OrderContext {
  order: Order;
  // populated by calculatePricing:
  lines?: LineItem[];
  subtotal?: number;
  // populated by applyDiscount:
  discountAmount?: number;
  total?: number;
  // populated by generateInvoice:
  invoice?: Invoice;
}

// ─── NEW: Step interface & Pipeline ───────────────────────────────────────────

interface Step<Ctx> {
  name: string;
  execute(ctx: Ctx): void | Promise<void>;
}

class Pipeline<Ctx> {
  private steps: Step<Ctx>[] = [];

  pipe(step: Step<Ctx>): this {
    this.steps.push(step);
    return this;
  }

  async run(ctx: Ctx): Promise<void> {
    for (const step of this.steps) {
      await step.execute(ctx);
    }
  }
}

// ─── Fake Database (unchanged) ────────────────────────────────────────────────

const PRODUCTS: Record<string, Product> = {
  "prod-1": { id: "prod-1", name: "Widget A", price: 1999, stock: 10 },
  "prod-2": { id: "prod-2", name: "Widget B", price: 4999, stock: 3  },
  "prod-3": { id: "prod-3", name: "Gadget X", price: 9999, stock: 0  },
};

const COUPONS: Record<string, number> = {
  "SAVE10": 0.10,
  "SAVE25": 0.25,
};

const PROCESSED_ORDERS: Invoice[] = [];

// ─── Steps (now implement Step<OrderContext>) ─────────────────────────────────

const validateStep: Step<OrderContext> = {
  name: "validate",
  execute({ order }) {
    if (!order.id)           throw new Error("Order must have an ID");
    if (!order.customerId)   throw new Error("Order must have a customer");
    if (!order.items.length) throw new Error("Order must have at least one item");

    for (const item of order.items) {
      if (item.quantity <= 0)
        throw new Error(`Item ${item.productId} has invalid quantity: ${item.quantity}`);
      if (!PRODUCTS[item.productId])
        throw new Error(`Unknown product: ${item.productId}`);
    }

    console.log(`[${validateStep.name}] Order ${order.id} passed`);
  },
};

const inventoryStep: Step<OrderContext> = {
  name: "inventory",
  execute({ order }) {
    for (const item of order.items) {
      const product = PRODUCTS[item.productId];
      if (product.stock < item.quantity) {
        throw new Error(
          `Insufficient stock for ${product.name}: need ${item.quantity}, have ${product.stock}`
        );
      }
    }
    console.log(`[${inventoryStep.name}] All items in stock for order ${order.id}`);
  },
};

const pricingStep: Step<OrderContext> = {
  name: "pricing",
  execute(ctx) {
    const lines: LineItem[] = ctx.order.items.map((item) => {
      const product = PRODUCTS[item.productId];
      const subtotal = product.price * item.quantity;
      return { productId: item.productId, name: product.name, quantity: item.quantity, unitPrice: product.price, subtotal };
    });

    ctx.lines    = lines;
    ctx.subtotal = lines.reduce((sum, l) => sum + l.subtotal, 0);
    console.log(`[${pricingStep.name}] Subtotal: $${(ctx.subtotal / 100).toFixed(2)}`);
  },
};

const discountStep: Step<OrderContext> = {
  name: "discount",
  execute(ctx) {
    const { order, subtotal = 0 } = ctx;

    if (!order.couponCode) {
      ctx.discountAmount = 0;
      ctx.total          = subtotal;
      return;
    }

    const rate = COUPONS[order.couponCode];
    if (rate === undefined) throw new Error(`Invalid coupon: ${order.couponCode}`);

    ctx.discountAmount = Math.round(subtotal * rate);
    ctx.total          = subtotal - ctx.discountAmount;
    console.log(`[${discountStep.name}] Applied ${order.couponCode} (-$${(ctx.discountAmount / 100).toFixed(2)})`);
  },
};

const invoiceStep: Step<OrderContext> = {
  name: "invoice",
  execute(ctx) {
    const { order, lines = [], subtotal = 0, discountAmount = 0, total = 0 } = ctx;
    ctx.invoice = { orderId: order.id, customerId: order.customerId, lines, subtotal, discountAmount, total, issuedAt: new Date() };
    PROCESSED_ORDERS.push(ctx.invoice);
    console.log(`[${invoiceStep.name}] Invoice generated, total: $${(total / 100).toFixed(2)}`);
  },
};

const confirmStep: Step<OrderContext> = {
  name: "confirm",
  execute({ order, invoice }) {
    console.log(`[${confirmStep.name}] Confirmation dispatched for order ${order.id} to customer ${order.customerId}`);
  },
};

// ─── Build the pipeline once, reuse for every order ──────────────────────────

const orderPipeline = new Pipeline<OrderContext>()
  .pipe(validateStep)
  .pipe(inventoryStep)
  .pipe(pricingStep)
  .pipe(discountStep)
  .pipe(invoiceStep)
  .pipe(confirmStep);

// ─── Orchestrator (now trivially small) ──────────────────────────────────────

async function processOrder(order: Order): Promise<Invoice> {
  console.log(`\n=== Processing order ${order.id} ===`);
  const ctx: OrderContext = { order };
  await orderPipeline.run(ctx);
  console.log(`=== Order ${order.id} complete ===\n`);
  return ctx.invoice!;
}

// ─── Run ───────────────────────────────────────────────────────────────────────

const orders: Order[] = [
  { id: "ord-001", customerId: "cust-42", items: [{ productId: "prod-1", quantity: 2 }, { productId: "prod-2", quantity: 1 }], couponCode: "SAVE10" },
  { id: "ord-002", customerId: "cust-99", items: [{ productId: "prod-3", quantity: 1 }] },
  { id: "ord-003", customerId: "cust-7",  items: [{ productId: "prod-1", quantity: 1 }], couponCode: "SAVE25" },
];

(async () => {
  for (const order of orders) {
    try {
      await processOrder(order);
    } catch (err) {
      console.error(`[ERROR] Order ${order.id} failed: ${(err as Error).message}\n`);
    }
  }
  console.log(`Processed ${PROCESSED_ORDERS.length} invoices total.`);
})();
