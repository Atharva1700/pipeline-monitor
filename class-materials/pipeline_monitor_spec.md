# 🚀 Pipeline Monitor — Full-Stack SaaS Spec
### AI-Powered Data Pipeline Failure Intelligence Platform

**Objective:**
Transition from a simple vibe-coded frontend to a full-stack, production-grade SaaS application.
In this project, we will build a fully automated, AI-powered pipeline monitoring platform where
data engineers register their pipelines, receive webhook failure events, and get LLM-generated
root-cause analysis delivered directly to their inbox — replacing raw stack traces with
plain-English incident intelligence.

---

## 🏗 1. Architecture Design

The architecture follows a modern, decoupled "Webhook-as-Trigger" pattern where pipeline
failures drive the entire system — from ingestion to LLM analysis to email delivery.

- **Frontend (Next.js 14 + Tailwind):** Statically generates the dashboard, pipeline
  registration pages, and the core Incident Detail Page. Server components handle
  authenticated data fetching directly from Supabase for blazing-fast performance and SEO.

- **Backend (Next.js API Routes):** Lightweight API layer responsible for receiving
  webhook events from external pipeline tools (Airflow, dbt, Spark, Kafka), validating
  webhook signatures, writing pipeline run records to the database, triggering the LLM
  analysis pipeline, and dispatching alert emails via Resend.

- **LLM Analysis Engine (OpenAI API):** The core differentiator. When a failure webhook
  arrives, the backend calls OpenAI GPT-4o with a structured prompt containing the raw
  error log and pipeline metadata. The model returns a strict JSON response containing
  four fields: what_happened, root_cause, suggested_fix, and downstream_impact. This
  structured response is stored as JSONB in Postgres and rendered on the Incident Detail Page.

- **Database (PostgreSQL + Prisma via Supabase):** Stores all users, registered pipelines,
  pipeline run history, structured LLM analysis results, and sent alert records. Prisma
  handles schema migrations and provides type-safe database access throughout the codebase.

- **Authentication (Supabase GitHub OAuth):** Engineers authenticate via GitHub OAuth.
  On first login, a user record is created automatically via upsert. All dashboard routes,
  pipeline registration, and API endpoints are protected and scoped to the authenticated user.

- **Email Delivery (Resend API):** When a pipeline failure is detected and LLM analysis
  is complete, a branded HTML alert email is dispatched to the pipeline owner. The email
  mirrors the structure of the Incident Detail Page — showing What Happened, Root Cause,
  Suggested Fix, and Downstream Impact — so engineers get actionable intelligence in
  their inbox without needing to open the dashboard.

- **Payments (Stripe):** Users on the Free tier can register up to 3 pipelines and receive
  email alerts. Pro tier ($15/month) unlocks unlimited pipeline registrations, Slack
  webhook alerts, priority LLM processing, and 90-day incident history retention.
  Stripe Checkout handles subscription creation and the Stripe Customer Portal handles
  cancellations, upgrades, and billing management.

- **Deployment (Vercel):** The Next.js application is deployed on Vercel with automatic
  preview deployments on every pull request. Environment variables are managed via the
  Vercel dashboard and injected at build time. Vercel's edge network ensures low-latency
  webhook ingestion from pipeline tools worldwide.

---

## ✨ 2. Feature Design

### Core Features to Build:

1. **Frontend Dashboard (Next.js 14 + Tailwind):**
   - Build a clean, dark-themed operations dashboard inspired by modern DataOps tooling.
   - Create a homepage listing all registered pipelines with their current health status
     (green = healthy, red = failing, yellow = degraded), last run time, and success rate
     over the last 7 days shown as a sparkline chart using Recharts.
   - Create dynamic individual Incident Detail Pages at route `/incidents/[incident_id]`
     for each pipeline failure — this is the core product differentiator (see Section 2.3).
   - **Pipeline Registration Component:** A form where engineers register a new pipeline
     by providing a name, type (Airflow / dbt / Spark / Kafka / Other), and description.
     On submission, the system generates a unique webhook URL and a signing secret that
     the engineer pastes into their pipeline tool.
   - **Newsletter Subscribe Component:** On the public homepage, allow visitors to subscribe
     to product update emails via Resend mailing list.
   - **Unsubscribe Component:** Allow subscribers to unsubscribe from product emails at any time
     via a secure tokenized unsubscribe link appended to every outgoing email.
   - **Manage Subscription Component:** Allow Pro users to manage, upgrade, downgrade, or
     cancel their Stripe subscription through the Stripe Customer Portal. Show current plan
     status and next billing date on the account settings page.

2. **Webhook Ingestion Pipeline:**
   - A POST API endpoint at `/api/webhook/[pipeline_id]` that receives pipeline run events
     from external tools including Airflow, dbt Cloud, Spark, and Kafka Connect.
   - Validate the incoming request using HMAC-SHA256 signature verification against the
     pipeline's stored webhook secret to prevent spoofed events.
   - Accept a standardized JSON payload containing: status (success / failed / running),
     error_log (raw stack trace or error message), run_id (optional external identifier),
     started_at and finished_at timestamps.
   - On receipt of a `failed` status event, immediately write a pipeline_run record to the
     database with status PROCESSING, then enqueue the LLM analysis and email dispatch.
   - On receipt of a `success` status event, write a pipeline_run record with status SUCCESS
     and update the pipeline's last_run_at and consecutive_failures counter.

3. **Incident Detail Page (Core Product Differentiator):**
   - The most important page in the entire application. Route: `/incidents/[incident_id]`.
   - Replaces raw stack traces with structured, human-readable incident intelligence.
   - **Header Section:** Pipeline name, type badge (Airflow / dbt / Spark / Kafka),
     incident timestamp, severity badge (CRITICAL / HIGH / MEDIUM / LOW in color),
     and a "Mark as Resolved" action button that updates the incident status.
   - **Section 1 — What Happened (Red):** One to two sentence plain-English summary of
     the failure event. Example: "The customer_orders DAG failed at the join step between
     the orders and customers tables at 2:34am on Feb 28."
   - **Section 2 — Root Cause (Purple, AI Generated badge):** Specific technical explanation
     of why the failure occurred, generated by GPT-4o from the raw error log. Example:
     "The upstream orders table underwent a schema migration at 2:20am — the column
     order_status was renamed to status. The DAG's SELECT statement still references
     the old column name, causing a KeyError at runtime."
   - **Section 3 — Suggested Fix (Blue):** Numbered, actionable remediation steps with
     syntax-highlighted code snippets where relevant. Example: "1. Open
     dags/customer_orders.py. 2. On line 47, change order_status to status.
     3. Trigger a manual DAG run to verify the fix. 4. Deploy updated DAG to production."
   - **Section 4 — Downstream Impact (Orange, AI Estimated badge):** LLM-estimated list
     of downstream systems, dashboards, or reports that may be affected by this failure.
     Example: "The billing dashboard may show incomplete revenue data for today.
     The customer churn report depends on this pipeline — flag for the data team review."
   - **Section 5 — Raw Error Log (Collapsed accordion):** The original stack trace in
     monospace font on a dark background, scrollable, collapsed by default to keep the
     page clean but available for engineers who need the full details.
   - **Section 6 — Incident Timeline:** Chronological event log showing: pipeline started,
     task failed, LLM analysis completed, alert email sent, incident viewed, incident resolved.

4. **LLM Analysis Engine:**
   - Called automatically on every incoming failure webhook event.
   - Uses OpenAI GPT-4o model with a strict system prompt instructing the model to return
     only valid JSON with no preamble, markdown fences, or additional commentary.
   - Structured prompt includes: pipeline type, pipeline name, raw error log, and last 3
     run statuses for context.
   - Parses and validates the JSON response before storing. If parsing fails, stores the
     raw LLM response as a fallback and flags the analysis as unstructured.
   - Stores the full structured analysis as JSONB in the pipeline_runs.llm_analysis column
     so individual fields (root_cause, severity) can be queried independently.
   - LLM calls are wrapped in a try/catch with exponential backoff retry (max 3 attempts)
     to handle OpenAI API rate limits and transient errors gracefully.

5. **Idempotency and Safety Guards:**
   - Each webhook event is deduplicated using the incoming run_id field. If a run_id has
     already been processed, the system returns 200 OK without reprocessing — preventing
     duplicate incidents from retry storms in upstream pipeline tools.
   - Alert emails include a check against the alerts table before sending — a pipeline_run
     will never trigger more than one alert email regardless of retry attempts.
   - Rate limiting on the webhook endpoint: maximum 10 events per pipeline per hour using
     an in-memory rate limiter backed by Redis (or Upstash for serverless compatibility).
   - Consecutive failure counter: if a pipeline fails 3 times in a row, escalate the
     severity to CRITICAL and send an additional escalation email.

6. **Subscriber and Alert Management:**
   - API endpoints to collect pipeline owner emails at registration time.
   - Alert emails sent via Resend with a branded HTML template that mirrors the Incident
     Detail Page structure — showing all four LLM sections inline in the email body.
   - Secure unsubscribe links appended to every outgoing alert email using a signed token
     that allows one-click unsubscription without requiring login.
   - Alert preferences page where users can configure: email alerts on/off per pipeline,
     severity threshold for alerts (e.g., only alert on HIGH and CRITICAL), and daily
     digest mode vs immediate alerts.

7. **Local Testing CLI Script:**
   - A developer script at `scripts/send-test-webhook.ts` that fires a mock failure
     webhook payload to a local pipeline endpoint with a `[TEST]` prefix on the incident
     title, allowing developers to test the full LLM analysis and email pipeline locally
     without needing a real Airflow or dbt environment.

8. **Authentication Feature:**
   - Use Supabase OAuth to authenticate all engineer users — no username/password
     signup flow. GitHub OAuth is the only supported login method, keeping the
     authentication surface minimal and secure.
   - **Sign In Page (`/`):** Public landing page with a single "Sign in with GitHub"
     button. No email/password fields. No separate registration form. GitHub OAuth
     handles identity entirely.
   - **OAuth Callback Handler (`/api/auth/callback`):** On successful GitHub OAuth
     redirect, exchange the authorization code for a Supabase session using the
     `@supabase/ssr` package. Upsert the user record into the `users` table using
     their verified GitHub email as the unique identifier. Redirect authenticated
     users to `/dashboard` on first login.
   - **Session Management:** Store the Supabase session in a secure HTTP-only cookie
     using `@supabase/ssr`. The session is validated server-side on every protected
     route using Next.js middleware — never trust client-side session state alone.
   - **Route Protection (Next.js Middleware):** All routes under `/dashboard`,
     `/pipelines`, `/incidents`, and `/account` are protected. Unauthenticated
     requests are redirected to `/` with a `?redirectTo` query parameter so the
     user is returned to their intended destination after signing in.
   - **User Profile Component:** A small dropdown in the top-right navigation showing
     the authenticated user's GitHub avatar, name, and email. Includes a "Sign Out"
     button that calls `supabase.auth.signOut()` and redirects to `/`.
   - **First-Time User Experience:** On first login, after the user record is created,
     redirect the user to a brief onboarding page (`/onboarding`) that explains how
     to register their first pipeline and generate a webhook URL. This page only
     shows once — track completion with a `onboarding_completed` boolean on the
     users table.
   - **Account Settings Page (`/account`):** Shows the authenticated user's GitHub
     username, email, current plan (Free / Pro), and Stripe billing portal link.
     Allows the user to update their alert email preferences and delete their account.
     Account deletion must cascade-delete all pipelines, pipeline runs, and alerts
     belonging to that user via Prisma cascading deletes.

---

## 🗄 3. Database Design

The database schema is managed via Prisma and intentionally focused on pipeline
operational data — not content storage. All pipeline run data, LLM analysis results,
and alert history live here.

### `users` Table
Stores authenticated engineer accounts created via Supabase GitHub OAuth.
- `id` (UUID, Primary Key)
- `email` (String, Unique)
- `github_username` (String, Nullable)
- `plan` (Enum: `FREE`, `PRO`) — default FREE
- `stripe_customer_id` (String, Nullable) — set on first Stripe checkout
- `stripe_subscription_id` (String, Nullable) — set on active subscription
- `created_at` (DateTime)
- `updated_at` (DateTime)

### `pipelines` Table
Stores pipeline registrations. Each pipeline belongs to one user and has a unique
webhook endpoint and signing secret.
- `id` (UUID, Primary Key)
- `user_id` (UUID, Foreign Key → users.id)
- `name` (String) — human-readable name e.g. "customer_orders_dag"
- `type` (Enum: `AIRFLOW`, `DBT`, `SPARK`, `KAFKA`, `OTHER`)
- `description` (String, Nullable) — optional context about what this pipeline does
- `webhook_secret` (String) — HMAC signing secret, generated on registration
- `status` (Enum: `ACTIVE`, `PAUSED`) — default ACTIVE
- `consecutive_failures` (Integer) — default 0, reset on success
- `last_run_at` (DateTime, Nullable)
- `created_at` (DateTime)
- `updated_at` (DateTime)

### `pipeline_runs` Table
Tracks every pipeline execution event received via webhook. The core operational table.
Does NOT store the pipeline code or configuration — only run metadata and LLM analysis.
- `id` (UUID, Primary Key)
- `pipeline_id` (UUID, Foreign Key → pipelines.id)
- `external_run_id` (String, Nullable, Unique) — idempotency key from upstream tool
- `status` (Enum: `SUCCESS`, `FAILED`, `RUNNING`, `PROCESSING`) — PROCESSING while LLM runs
- `error_log` (Text, Nullable) — raw stack trace or error message from the webhook payload
- `llm_analysis` (JSONB, Nullable) — structured JSON: {what_happened, root_cause,
  suggested_fix, downstream_impact, severity}
- `llm_analysis_status` (Enum: `PENDING`, `COMPLETED`, `FAILED`) — tracks LLM call state
- `severity` (Enum: `CRITICAL`, `HIGH`, `MEDIUM`, `LOW`, Nullable) — extracted from LLM response
- `resolved` (Boolean) — default false, set true when engineer marks as resolved
- `resolved_at` (DateTime, Nullable)
- `started_at` (DateTime, Nullable) — from webhook payload
- `finished_at` (DateTime, Nullable) — from webhook payload
- `created_at` (DateTime) — when the webhook was received

### `alerts` Table
Tracks every alert email sent. Used for idempotency (never email the same incident twice)
and for audit history visible on the Incident Detail Page timeline.
- `id` (UUID, Primary Key)
- `pipeline_run_id` (UUID, Foreign Key → pipeline_runs.id)
- `user_id` (UUID, Foreign Key → users.id)
- `email_to` (String) — recipient email address
- `email_subject` (String)
- `email_body` (Text) — HTML content of the sent email
- `resend_message_id` (String, Nullable) — Resend API message ID for delivery tracking
- `sent_at` (DateTime)

---

## 🔒 4. Security Specification

- All secret keys (OpenAI, Stripe, Resend, Supabase, webhook signing secrets) must be
  stored in environment files and **never** exposed on the frontend or committed to Git.
- Webhook endpoints validate HMAC-SHA256 signatures on every incoming request. Reject
  any request with an invalid or missing signature with HTTP 401.
- All API routes that read or write user data must validate the authenticated Supabase
  session server-side. Never trust client-provided user IDs.
- Rate limit the webhook ingestion endpoint: maximum 10 events per pipeline per hour.
  Return HTTP 429 with a Retry-After header when the limit is exceeded.
- Sanitize all user-provided input (pipeline names, descriptions) and all webhook payload
  fields using DOMPurify before storing or rendering to prevent XSS attacks.
- Passwords and OAuth tokens are managed entirely by Supabase — never store raw credentials.
- The OpenAI API key must only be accessed server-side in API routes. It must never
  appear in any client-side component or be included in the Next.js public runtime config.
- Stripe webhook events must be validated using the Stripe webhook signing secret before
  processing any subscription state changes.

---

## 🎯 5. Authentication Specification

- Use Supabase GitHub OAuth to authenticate all users.
- On successful OAuth callback, upsert the user record in the users table using their
  GitHub email as the unique identifier.
- Protect all dashboard routes (`/dashboard`, `/pipelines`, `/incidents`) using Supabase
  server-side session validation in Next.js middleware.
- Redirect unauthenticated users to the public landing page at `/`.
- Store the Supabase session in a secure HTTP-only cookie managed by the
  `@supabase/ssr` package for server-side rendering compatibility.

---

## 📚 6. Learning Outcomes

By the end of this project, you will have demonstrated:
1. How to design and consume a webhook-driven event pipeline in a production Next.js app.
2. How to call OpenAI's API with structured JSON prompts and parse type-safe responses.
3. How to implement idempotency in distributed systems to prevent duplicate processing.
4. Relational database modeling with Prisma, PostgreSQL, and JSONB columns for
   semi-structured LLM output.
5. How to send transactional HTML emails with dynamic LLM-generated content via Resend.
6. Full-stack SaaS patterns: authentication, subscription billing, webhook security,
   rate limiting, and production deployment on Vercel.
