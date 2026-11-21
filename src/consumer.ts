import type { ResearchEvent } from "./kafka.js";

type CollectionHandler = (event: ResearchEvent) => Promise<void>;
type ErrorLogger = (message: string, error: unknown) => void;

export async function processCollectionMessage(
  value: Buffer | null | undefined,
  handler: CollectionHandler,
  logError: ErrorLogger = console.error
): Promise<void> {
  if (!value) return;
  try {
    const event = JSON.parse(value.toString("utf8")) as ResearchEvent;
    await handler(event);
  } catch (error) {
    // A failed source is recorded by handleCollection. Resolve this Kafka
    // message so one external fetch cannot stop the entire consumer.
    logError("[research-collection-service] collection message failed", error);
  }
}
