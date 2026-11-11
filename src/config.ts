import { z } from "zod";

const schema = z.object({
  PORT: z.coerce.number().int().positive().default(8080),
  DB_HOST: z.string().min(1),
  DB_PORT: z.coerce.number().int().positive().default(5433),
  DB_NAME: z.string().default("research"),
  DB_SSLMODE: z.enum(["disable", "require"]).default("disable"),
  DB_USER: z.string().min(1),
  DB_PASSWORD: z.string(),
  KAFKA_BROKERS: z.string().min(1),
  KAFKA_SECURITY_PROTOCOL: z.enum(["PLAINTEXT", "SASL_PLAINTEXT", "SASL_SSL"]).default("SASL_PLAINTEXT"),
  KAFKA_SASL_MECHANISM: z.enum(["plain", "scram-sha-256", "scram-sha-512"]).default("scram-sha-256"),
  KAFKA_SASL_USERNAME: z.string().default(""),
  KAFKA_SASL_PASSWORD: z.string().default(""),
  SCHEDULER_POLL_MS: z.coerce.number().int().min(5000).default(30000),
  HTTP_TIMEOUT_MS: z.coerce.number().int().min(1000).default(30000),
  ARTIFACT_STAGING_PATH: z.string().min(1).default("/var/lib/research-artifacts"),
  INLINE_MAX_BYTES: z.coerce.number().int().positive().default(262144)
});

const parsed = schema.parse(process.env);
export const config = {
  ...parsed,
  kafkaBrokers: parsed.KAFKA_BROKERS.split(",").map((value) => value.trim()).filter(Boolean)
};
