CREATE TABLE "run_disposition_outbox" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"company_id" uuid NOT NULL,
	"run_id" uuid NOT NULL,
	"issue_id" uuid NOT NULL,
	"target_status" text NOT NULL,
	"state" text DEFAULT 'open' NOT NULL,
	"completed_at" timestamp with time zone NOT NULL,
	"attempt_count" integer DEFAULT 0 NOT NULL,
	"next_attempt_at" timestamp with time zone DEFAULT now() NOT NULL,
	"last_error" text,
	"last_error_status" integer,
	"resolution" text,
	"resolved_at" timestamp with time zone,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
ALTER TABLE "run_disposition_outbox" ADD CONSTRAINT "run_disposition_outbox_company_id_companies_id_fk" FOREIGN KEY ("company_id") REFERENCES "public"."companies"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "run_disposition_outbox" ADD CONSTRAINT "run_disposition_outbox_run_id_heartbeat_runs_id_fk" FOREIGN KEY ("run_id") REFERENCES "public"."heartbeat_runs"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "run_disposition_outbox" ADD CONSTRAINT "run_disposition_outbox_issue_id_issues_id_fk" FOREIGN KEY ("issue_id") REFERENCES "public"."issues"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE UNIQUE INDEX "run_disposition_outbox_run_uq" ON "run_disposition_outbox" USING btree ("run_id");--> statement-breakpoint
CREATE INDEX "run_disposition_outbox_open_due_idx" ON "run_disposition_outbox" USING btree ("next_attempt_at","id") WHERE "run_disposition_outbox"."state" = 'open';--> statement-breakpoint
CREATE INDEX "run_disposition_outbox_company_issue_idx" ON "run_disposition_outbox" USING btree ("company_id","issue_id");