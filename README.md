# Order Processing Pipeline

A TypeScript case study in iterative abstraction — starting from naive procedural
code and strengthening it one layer at a time into a highly composable, extensible
system. Each version solves exactly one concrete problem; nothing is introduced
speculatively.

---

## The domain

An e-commerce order processor that takes an `Order` through six stages:
validate → check inventory → look up coupon → calculate pricing → apply discount → generate invoice + dispatch confirmation.

Simple enough to fit in one file; rich enough to expose every abstraction
pressure you would face in production.

---

## Version walkthrough

### v1 — Naive baseline (`v1-naive.ts`)

Six standalone functions wired together by a procedural `processOrder` orchestrator.
Each function returns a value; the orchestrator threads every intermediate result
(`lines`, `subtotal`, `discountAmount`, `total`) manually to the next call.
Errors are thrown and caught at the call site.

```ts
function processOrder(order: Order): Invoice {
  validateOrder(order);
  checkInventory(order);
  const { lines, subtotal } = calculatePricing(order);
  const { discountAmount, total } = applyDiscount(order, subtotal);
  const invoice = generateInvoice(order, lines, subtotal, discountAmount, total);
  dispatchConfirmation(invoice);
  return invoice;
}
```

**Pain points this exposes:**
- Adding a new step (e.g. fraud check) requires editing `processOrder` to thread its outputs.
- Every step signature is coupled to the ones before it.
- Failures are invisible at the type level — nothing tells you `checkInventory` can throw.

---

### v2 — Typed pipeline (`v2-pipeline.ts`)

**Problem:** adding or reordering a step requires touching both the step signature
and the orchestrator — two edit sites for one logical change.

**Solution:** introduce a single `OrderContext` accumulator that flows through all
steps, and a `Step<Ctx>` interface that every processor implements. A `Pipeline`
chains steps and calls them in order; the orchestrator shrinks to three lines.

```ts
interface Step<Ctx> {
  name: string;
  execute(ctx: Ctx): void | Promise<void>;
}

const orderPipeline = new Pipeline<OrderContext>()
  .pipe(validateStep)
  .pipe(inventoryStep)
  // ...
```

**What improved:**
- Adding a step = define the step + one `.pipe()` call. No orchestrator changes.
- Steps read what they need from `ctx` and write their outputs back. No parameter threading.

---

### v3 — Result type (`v3-result.ts`)

**Problem:** `Step.execute()` returns `void`. Nothing in the type system signals
that a step can fail, what the error shape is, or that the caller must handle it.
A missed catch means a runtime surprise.

**Solution:** replace `throw`/`catch` with a `Result<T, E>` discriminated union.

```ts
type Result<T, E> =
  | { ok: true;  value: T }
  | { ok: false; error: E };
```

Steps return `Result<void, OrderError>`. `Pipeline.run()` short-circuits on the
first `Err`. The orchestrator receives `Result<Invoice, OrderError>` — the
compiler enforces that callers check `.ok` before accessing `.value`.

Errors become a typed discriminated union rather than string messages:

```ts
type OrderError =
  | { kind: "VALIDATION";      field: string;     message: string }
  | { kind: "OUT_OF_STOCK";    productId: string; requested: number; available: number }
  | { kind: "INVALID_COUPON";  code: string }
  | { kind: "UNKNOWN_PRODUCT"; productId: string };
```

**What improved:**
- Failure is a first-class value, not a side channel.
- Callers `switch` on `error.kind` — no string parsing, exhaustiveness checked by the compiler.
- No `try`/`catch` anywhere in the orchestrator.

---

### v4 — RunContext + middleware (`v4-context.ts`)

**Problem:** steps call `console.log` directly. Adding a trace ID to every log
line requires editing all six steps. Infrastructure is tangled into business logic.

**Solution:** separate two kinds of context:

- `OrderContext` — domain state (the order, its computed values, the invoice).
- `RunContext` — infrastructure (a `Logger` interface, `traceId`, `stepName`).

Steps receive both. A `Middleware<D, E>` type wraps step execution and can
run code before and after `execute()` without the step knowing.

```ts
type Middleware<D, E> = (next: StepFn<D, E>, step: { name: string }) => StepFn<D, E>;

// Registered once — applies to all steps automatically
const orderPipeline = new Pipeline<OrderContext, OrderError>()
  .use(timingMiddleware())
  .pipe(validateStep)
  // ...
```

**What improved:**
- Steps contain zero I/O. They call `run.log.info()` — injectable, testable, swappable.
- Trace ID, timing, and step name appear in every log line with no changes to step code.
- Middleware mirrors the pattern used by Express, gRPC interceptors, and Apollo plugins.

---

### v5 — Parallel step groups (`v5-concurrency.ts`)

**Problem:** steps that are independent of each other run sequentially. In a real
system, checking inventory (warehouse API, ~20ms) and validating a coupon
(promotions API, ~15ms) have no dependency — running them back-to-back wastes
the latency of the faster one.

**Solution:** add `pipeline.group(...steps)` alongside the existing `.pipe(step)`.
A group runs all its steps concurrently with `Promise.all` and waits for all
to settle before advancing. Fail-fast semantics are preserved: if any step
in a group returns `Err`, the pipeline stops.

```ts
const orderPipeline = new Pipeline<OrderContext, OrderError>()
  .use(timingMiddleware())
  .pipe(validateStep)
  .group(inventoryStep, couponLookupStep)  // max(20ms, 15ms) = 20ms instead of 35ms
  .pipe(pricingStep)
  .pipe(discountStep)
  .group(invoiceStep, confirmStep)         // max(10ms, 12ms) = 12ms instead of 22ms
```

**What improved:**
- Wall time for a successful order: ~32ms vs ~57ms — ~44% faster with simulated I/O.
- The improvement required zero changes to any step or the error-handling logic.
- `Stage<D,E> = Step<D,E> | Step<D,E>[]` is the only new internal concept.

---

### v6 — Step registry + declarative config (`v6-registry.ts`)

**Problem:** the pipeline is assembled with hardcoded `.pipe()` / `.group()` calls.
Adding a step requires editing the wiring code. Toggling a step behind a feature
flag requires an `if`-statement in the orchestrator.

**Solution:** steps self-register into a `StepRegistry` by name. A `PipelineConfig`
(plain data — an array of stage descriptors) declares what runs and in what order.
`buildPipeline()` resolves names from the registry and assembles the pipeline.

```ts
const PIPELINE_CONFIG: PipelineConfig = [
  { step:     "validate"                                     },
  { parallel: ["inventory", "coupon-lookup", "fraud-check"]  },
  { step:     "pricing"                                      },
  { step:     "discount"                                     },
  { parallel: ["invoice", "confirm"]                         },
  { step:     "loyalty-points", enabled: false },  // toggled off
];
```

Adding `fraud-check` required writing the step and adding one line to the config.
The orchestrator and all other steps were untouched.

**What improved:**
- Steps and wiring are fully decoupled. A step module can be added or removed
  without opening the orchestrator file.
- The config is serializable — it can come from a JSON file, environment variable,
  or a feature-flag service (LaunchDarkly, Unleash, etc.).
- `enabled: false` is the entire feature-flag implementation.

---

### v7 — Observable pipeline (`v7-observable.ts`)

**Problem:** `timingMiddleware` and log calls are the only way to observe pipeline
behavior. Adding a Prometheus counter, a structured JSON logger, AND a fraud
alert webhook would require stacking more middleware or editing step code —
observers are coupled to the execution path.

**Solution:** the pipeline emits typed lifecycle events. Reporters subscribe via
an `EventBus<E>` and react independently. The pipeline decides *when* to emit;
reporters decide *what to do*.

```ts
interface PipelineEvents<E> {
  "pipeline:start": { traceId: string };
  "step:start":     { traceId: string; step: string };
  "step:ok":        { traceId: string; step: string; elapsedMs: number };
  "step:fail":      { traceId: string; step: string; error: E };
  "pipeline:ok":    { traceId: string; totalMs: number };
  "pipeline:fail":  { traceId: string; step: string; error: E; totalMs: number };
}
```

Three independent reporters are wired at startup — none touches a step or the pipeline:

```ts
// Reporter 1: human-readable console log
orderPipeline.bus.on("step:ok", ({ traceId, step, elapsedMs }) => ...);

// Reporter 2: metrics counters (Prometheus / StatsD)
orderPipeline.bus.on("pipeline:ok", ({ totalMs }) => { metrics.pipelineOk++; ... });

// Reporter 3: fraud alert (PagerDuty / Slack webhook)
orderPipeline.bus.on("step:fail", ({ error }) => {
  if (error.kind === "FRAUD_SUSPECTED") notifyRiskTeam(error);
});
```

**What improved:**
- `Logger` is removed from `RunContext`. Steps are now pure: `execute()` reads
  domain state, writes domain state, returns `Result`. No I/O whatsoever.
- `timingMiddleware` is gone. Timing is an intrinsic pipeline concern now.
- Adding an observer is one `.on()` call. Removing one is one deletion.
  Neither action touches any step, the pipeline, or the config.

---

## Abstraction progression at a glance

| Version | Problem solved | Technique |
|---------|----------------|-----------|
| v1 | Baseline | Flat functions, manual result threading |
| v2 | Step additions require two edit sites | `Step<Ctx>` interface + `Pipeline` chain |
| v3 | Failures are invisible to the type system | `Result<T, E>` + typed `OrderError` union |
| v4 | Infrastructure tangled into business logic | `RunContext`, `Logger`, `Middleware` |
| v5 | Sequential I/O wastes latency | `pipeline.group()` for parallel stages |
| v6 | Wiring is hardcoded, no feature flags | `StepRegistry` + declarative `PipelineConfig` |
| v7 | Observers coupled to the execution path | `EventBus<E>` with typed lifecycle events |

Each version introduced exactly one abstraction to solve exactly one problem.
No version introduced anything that wasn't already hurting.

---

## Running

```bash
npm install
npx tsx v1-naive.ts   # or v2 through v7
```
