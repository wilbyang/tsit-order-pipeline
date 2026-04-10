/**
 * v1-naive.ts
 *
 * A realistic but naive order processing system.
 * Everything is flat, direct, and hardcoded — no abstractions.
 */

// ─── Domain Types ─────────────────────────────────────────────────────────────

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

// ─── Fake Database ─────────────────────────────────────────────────────────────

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

// ─── Step 1: Validate ──────────────────────────────────────────────────────────

function validateOrder(order: Order): void {
  if (!order.id)         throw new Error("Order must have an ID");
  if (!order.customerId) throw new Error("Order must have a customer");
  if (!order.items.length) throw new Error("Order must have at least one item");

  for (const item of order.items) {
    if (item.quantity <= 0) {
      throw new Error(`Item ${item.productId} has invalid quantity: ${item.quantity}`);
    }
    if (!PRODUCTS[item.productId]) {
      throw new Error(`Unknown product: ${item.productId}`);
    }
  }

  console.log(`[validate] Order ${order.id} passed validation`);
}

// ─── Step 2: Check Inventory ───────────────────────────────────────────────────

function checkInventory(order: Order): void {
  for (const item of order.items) {
    const product = PRODUCTS[item.productId];
    if (product.stock < item.quantity) {
      throw new Error(
        `Insufficient stock for ${product.name}: need ${item.quantity}, have ${product.stock}`
      );
    }
  }
  console.log(`[inventory] All items in stock for order ${order.id}`);
}

// ─── Step 3: Calculate Pricing ─────────────────────────────────────────────────

interface PricingResult {
  lines: LineItem[];
  subtotal: number;
}

function calculatePricing(order: Order): PricingResult {
  const lines: LineItem[] = order.items.map((item) => {
    const product = PRODUCTS[item.productId];
    const subtotal = product.price * item.quantity;
    return {
      productId: item.productId,
      name: product.name,
      quantity: item.quantity,
      unitPrice: product.price,
      subtotal,
    };
  });

  const subtotal = lines.reduce((sum, l) => sum + l.subtotal, 0);
  console.log(`[pricing] Subtotal for order ${order.id}: $${(subtotal / 100).toFixed(2)}`);
  return { lines, subtotal };
}

// ─── Step 4: Apply Discount ────────────────────────────────────────────────────

interface DiscountResult {
  discountAmount: number;
  total: number;
}

function applyDiscount(order: Order, subtotal: number): DiscountResult {
  if (!order.couponCode) {
    return { discountAmount: 0, total: subtotal };
  }

  const rate = COUPONS[order.couponCode];
  if (rate === undefined) {
    throw new Error(`Invalid coupon code: ${order.couponCode}`);
  }

  const discountAmount = Math.round(subtotal * rate);
  const total = subtotal - discountAmount;
  console.log(`[discount] Applied ${order.couponCode} (-$${(discountAmount / 100).toFixed(2)}) to order ${order.id}`);
  return { discountAmount, total };
}

// ─── Step 5: Generate Invoice ──────────────────────────────────────────────────

function generateInvoice(
  order: Order,
  lines: LineItem[],
  subtotal: number,
  discountAmount: number,
  total: number,
): Invoice {
  const invoice: Invoice = {
    orderId: order.id,
    customerId: order.customerId,
    lines,
    subtotal,
    discountAmount,
    total,
    issuedAt: new Date(),
  };
  PROCESSED_ORDERS.push(invoice);
  console.log(`[invoice] Generated invoice for order ${order.id}, total: $${(total / 100).toFixed(2)}`);
  return invoice;
}

// ─── Step 6: Dispatch Confirmation ────────────────────────────────────────────

function dispatchConfirmation(invoice: Invoice): void {
  // In reality: send email, push notification, etc.
  console.log(`[confirm] Confirmation dispatched for order ${invoice.orderId} to customer ${invoice.customerId}`);
}

// ─── Orchestrator ─────────────────────────────────────────────────────────────

function processOrder(order: Order): Invoice {
  console.log(`\n=== Processing order ${order.id} ===`);

  validateOrder(order);
  checkInventory(order);

  const { lines, subtotal } = calculatePricing(order);
  const { discountAmount, total } = applyDiscount(order, subtotal);

  const invoice = generateInvoice(order, lines, subtotal, discountAmount, total);
  dispatchConfirmation(invoice);

  console.log(`=== Order ${order.id} complete ===\n`);
  return invoice;
}

// ─── Run ───────────────────────────────────────────────────────────────────────

const orders: Order[] = [
  {
    id: "ord-001",
    customerId: "cust-42",
    items: [
      { productId: "prod-1", quantity: 2 },
      { productId: "prod-2", quantity: 1 },
    ],
    couponCode: "SAVE10",
  },
  {
    id: "ord-002",
    customerId: "cust-99",
    items: [
      { productId: "prod-3", quantity: 1 }, // out of stock — should fail
    ],
  },
  {
    id: "ord-003",
    customerId: "cust-7",
    items: [
      { productId: "prod-1", quantity: 1 },
    ],
    couponCode: "SAVE25",
  },
];

for (const order of orders) {
  try {
    processOrder(order);
  } catch (err) {
    console.error(`[ERROR] Order ${order.id} failed: ${(err as Error).message}\n`);
  }
}

console.log(`\nProcessed ${PROCESSED_ORDERS.length} invoices total.`);
