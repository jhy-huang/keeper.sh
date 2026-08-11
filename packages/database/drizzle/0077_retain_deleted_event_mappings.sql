-- Preserve remote delete identity when a source event is explicitly removed.
-- Backfill the stable materialized identity before allowing the event-state FK to
-- become nullable; otherwise legacy mappings would lose their correlation.
UPDATE "event_mappings"
SET "syncEventId" = CAST("eventStateId" AS text)
WHERE "syncEventId" IS NULL;
--> statement-breakpoint
ALTER TABLE "event_mappings" DROP CONSTRAINT "event_mappings_eventStateId_event_states_id_fk";
--> statement-breakpoint
ALTER TABLE "event_mappings" ALTER COLUMN "eventStateId" DROP NOT NULL;
--> statement-breakpoint
ALTER TABLE "event_mappings" ADD CONSTRAINT "event_mappings_eventStateId_event_states_id_fk" FOREIGN KEY ("eventStateId") REFERENCES "public"."event_states"("id") ON DELETE set null ON UPDATE no action;
